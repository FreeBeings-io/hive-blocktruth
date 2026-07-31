"""Account handling (DESIGN.md step 6).

Names: a complete, valid list of all Hive accounts.
- Bulk sync paginates condenser_api.lookup_accounts over the ENTIRE current
  account set (~2.6M names, ~2.6k calls) — equivalent to the scan-from-
  block-1 plan but hours cheaper, and it includes genesis/PoW-mined accounts
  for free. Resumable: the pagination lowerbound is checkpointed.
- Freshness: creation ops (account_create, account_create_with_delegation,
  create_claimed_account) are in the always-keep set, so refresh_from_ops()
  folds newly created accounts in from block truth; run it after backfill
  batches / on follower promotion. (pow/pow2 mining creation is extinct on
  modern Hive; historical mined accounts are covered by the bulk sync.)

Properties: NOT bulk-synced. get_account() serves from the cache and fetches
from a node (condenser_api.get_accounts) when missing or stale.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import psycopg
from psycopg.types.json import Jsonb

from . import db
from .nodepool import NodePool
from .rpc import RpcError

logger = logging.getLogger(__name__)

NAMES_CHECKPOINT = "account_names"      # last_block_id column holds lowerbound
OPS_CHECKPOINT = "account_names_ops"    # last_block column holds an op_id cursor
PAGE = 1000

CREATION_OPS = {
    "account_create_operation": "new_account_name",
    "account_create_with_delegation_operation": "new_account_name",
    "create_claimed_account_operation": "new_account_name",
}


async def _insert_names(
    conn: psycopg.AsyncConnection, names: list[tuple[str, int | None]]
) -> None:
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO accounts (name, first_seen_block) VALUES (%s, %s) "
            "ON CONFLICT (name) DO NOTHING",
            names,
        )


async def sync_account_names(
    pool: NodePool,
    conn: psycopg.AsyncConnection,
    *,
    max_pages: int | None = None,
) -> int:
    """Bulk-sync the full account-name list. Resumable; idempotent.

    Returns names inserted this run. Full run is ~2.6k paginated calls.
    """
    checkpoint = await db.load_checkpoint(conn, NAMES_CHECKPOINT)
    lowerbound = (checkpoint["last_block_id"] or "") if checkpoint else ""
    if checkpoint and checkpoint["last_block"] == 1:  # 1 = finished marker
        logger.info("account-name sync already complete")
        return 0
    inserted = 0
    pages = 0
    while True:
        names = await pool.call(
            "condenser_api.lookup_accounts", [lowerbound, PAGE]
        )
        # first entry equals the lowerbound on subsequent pages; dedup via
        # ON CONFLICT. Insert all, advance to the last name.
        await _insert_names(conn, [(n, None) for n in names])
        inserted += len(names)
        pages += 1
        done = len(names) < PAGE
        lowerbound = names[-1]
        await db.save_checkpoint(
            conn, NAMES_CHECKPOINT,
            1 if done else 0,  # last_block doubles as a finished flag
            lowerbound, 0,
        )
        await conn.commit()
        if pages % 100 == 0:
            logger.info("account-name sync: %d pages, at %r", pages, lowerbound)
        if done:
            logger.info("account-name sync complete (%d pages)", pages)
            return inserted
        if max_pages is not None and pages >= max_pages:
            logger.info("account-name sync paused at %r (resumable)", lowerbound)
            return inserted


async def refresh_from_ops(conn: psycopg.AsyncConnection) -> int:
    """Fold accounts created since the last run from stored creation ops."""
    checkpoint = await db.load_checkpoint(conn, OPS_CHECKPOINT)
    after = checkpoint["last_block"] if checkpoint else 0
    cur = await conn.execute(
        "SELECT o.op_id, o.block_num, t.name AS op_type, o.body "
        "FROM operations o JOIN op_types t ON t.type_id = o.op_type_id "
        "WHERE t.name = ANY(%s) AND o.op_id > %s ORDER BY o.op_id",
        (list(CREATION_OPS), after),
    )
    rows = await cur.fetchall()
    if not rows:
        return 0
    names = [
        (r["body"][CREATION_OPS[r["op_type"]]], r["block_num"]) for r in rows
    ]
    await _insert_names(conn, names)
    await db.save_checkpoint(conn, OPS_CHECKPOINT, rows[-1]["op_id"], None, 0)
    await conn.commit()
    logger.info("refresh_from_ops: %d creation ops folded in", len(rows))
    return len(rows)


async def get_account(
    pool: NodePool,
    conn: psycopg.AsyncConnection,
    name: str,
    *,
    max_age: timedelta = timedelta(hours=1),
) -> dict | None:
    """Account properties, cached on demand. None if no such account.

    Serves from the accounts cache when fresh enough; otherwise fetches from
    a node and updates the cache. Unknown names are checked against the
    chain too (cheap), so a not-yet-synced account still resolves.
    """
    cur = await conn.execute(
        "SELECT properties, properties_fetched_at FROM accounts WHERE name = %s",
        (name,),
    )
    row = await cur.fetchone()
    if (
        row
        and row["properties"] is not None
        and row["properties_fetched_at"] is not None
        and datetime.now(timezone.utc) - row["properties_fetched_at"] < max_age
    ):
        return row["properties"]

    try:
        result = await pool.call("condenser_api.get_accounts", [[name]])
    except RpcError:
        # malformed name (e.g. >16 chars) — nodes reject it; treat as absent
        return None
    if not result:
        return None
    properties = result[0]
    await conn.execute(
        "INSERT INTO accounts (name, properties, properties_fetched_at) "
        "VALUES (%s, %s, now()) ON CONFLICT (name) DO UPDATE SET "
        "properties = EXCLUDED.properties, properties_fetched_at = now()",
        (name, Jsonb(properties)),
    )
    await conn.commit()
    return properties
