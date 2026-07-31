"""App registry: registration, dynamic matcher loading, per-app backfill.

Registration writes rows and fires NOTIFY registry_changed; long-running
processes (the follower) watch that channel and hot-reload their MatcherSet.

Per-app backfill is two-phase (DESIGN.md):
  1. re-match locally against ops already stored (always-keep + other apps'
     matches) — updates app_ids in place, costs no network;
  2. refetch from public nodes only if the app needs op types we may have
     dropped, inserting with this app's matchers only (idempotent).
"""

from __future__ import annotations

import logging

import psycopg
from psycopg.types.json import Jsonb

from . import db
from .backfill import run_backfill
from .matchers import ALWAYS_KEEP_OP_TYPES, Matcher, MatcherSet
from .nodepool import NodePool

logger = logging.getLogger(__name__)

CHANNEL = "registry_changed"
REMATCH_CHUNK = 20_000


# -- registration -------------------------------------------------------------

async def register_app(
    conn: psycopg.AsyncConnection, name: str, start_block: int
) -> int:
    cur = await conn.execute(
        "SELECT coalesce(max(app_id), 0) + 1 AS next FROM apps"
    )
    app_id = (await cur.fetchone())["next"]
    await conn.execute(
        "INSERT INTO apps (app_id, name, start_block) VALUES (%s, %s, %s)",
        (app_id, name, start_block),
    )
    await conn.execute(f"SELECT pg_notify('{CHANNEL}', %s)", (name,))
    await conn.commit()
    logger.info("registered app %d %s from block %d", app_id, name, start_block)
    return app_id


async def add_matcher(
    conn: psycopg.AsyncConnection,
    app_id: int,
    op_type: str,
    *,
    json_path: str | None = None,
    match_value: str | None = None,
    match_regex: str | None = None,
    effective_from_block: int | None = None,
    follow: bool = False,
    conditions: list[dict] | None = None,
) -> int:
    """Register one matcher. The legacy single condition (json_path/match_value/
    match_regex) and each entry of `conditions` (a list of
    {"path","value"?,"regex"?}) are ANDed — all must hold for the op to match."""
    if effective_from_block is None:
        # default: the app's own start_block — a new matcher is expected to
        # apply to the app's whole declared range, and backfill_app is the
        # mechanism that applies it retroactively. (An explicit value still
        # wins, e.g. for matchers added later that must not rewrite history.)
        cur = await conn.execute(
            "SELECT start_block FROM apps WHERE app_id = %s", (app_id,)
        )
        row = await cur.fetchone()
        if row is None:
            raise ValueError(f"unknown app_id {app_id}")
        effective_from_block = row["start_block"]
    cur = await conn.execute(
        "INSERT INTO app_matchers (app_id, op_type, json_path, match_value, "
        "match_regex, effective_from_block, follow, conditions) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING matcher_id",
        (app_id, op_type, json_path, match_value, match_regex,
         effective_from_block, follow,
         Jsonb(conditions) if conditions is not None else None),
    )
    matcher_id = (await cur.fetchone())["matcher_id"]
    await conn.execute(f"SELECT pg_notify('{CHANNEL}', %s)", (str(app_id),))
    await conn.commit()
    return matcher_id


async def retire_matcher(
    conn: psycopg.AsyncConnection, matcher_id: int, at_block: int
) -> None:
    await conn.execute(
        "UPDATE app_matchers SET retired_at_block = %s WHERE matcher_id = %s",
        (at_block, matcher_id),
    )
    await conn.execute(f"SELECT pg_notify('{CHANNEL}', %s)", (str(matcher_id),))
    await conn.commit()


# -- loading ------------------------------------------------------------------

def _row_to_matcher(row: dict) -> Matcher:
    conds = row.get("conditions")
    return Matcher(
        app_id=row["app_id"],
        op_type=row["op_type"],
        json_path=row["json_path"],
        match_value=row["match_value"],
        match_regex=row["match_regex"],
        effective_from_block=row["effective_from_block"],
        retired_at_block=row["retired_at_block"],
        follow=row["follow"],
        conditions=tuple(conds) if conds else None,
    )


async def load_matcher_set(
    conn: psycopg.AsyncConnection, app_id: int | None = None
) -> MatcherSet:
    """All matchers (or one app's), as an evaluable MatcherSet.

    Enforces the DESIGN.md floor: a matcher never applies before its app's
    declared start_block, whatever its effective_from_block says.
    """
    query = (
        "SELECT m.matcher_id, m.app_id, m.op_type, m.json_path, "
        "m.match_value, m.match_regex, m.retired_at_block, m.follow, m.conditions, "
        "GREATEST(m.effective_from_block, a.start_block) AS effective_from_block "
        "FROM app_matchers m JOIN apps a USING (app_id)"
    )
    params: tuple = ()
    if app_id is not None:
        query += " WHERE m.app_id = %s"
        params = (app_id,)
    cur = await conn.execute(query, params)
    return MatcherSet([_row_to_matcher(r) async for r in cur])


async def watch_registry(dsn: str, on_change) -> None:
    """Background task: await NOTIFYs on the registry channel, call back.

    Uses its own autocommit connection (LISTEN requires session mode)."""
    conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    try:
        await conn.execute(f"LISTEN {CHANNEL}")
        async for _ in conn.notifies():
            await on_change()
    finally:
        await conn.close()


# -- per-app backfill ---------------------------------------------------------

async def backfill_app(
    pool: NodePool,
    conn: psycopg.AsyncConnection,
    app_id: int,
    end_block: int,
    *,
    fetch_virtual_ops: bool = True,
) -> dict:
    """Two-phase historical backfill for one registered app.

    Note for follow matchers: phase 1 (local re-match) is stateless and does
    not evaluate watch sets — comment trees for a late-registered follow app
    are recovered by phase 2's chain-ordered refetch, which runs the full
    watch logic. Since comment ops are not in the always-keep set, phase 2
    triggers automatically whenever an app has follow matchers.
    """
    cur = await conn.execute("SELECT * FROM apps WHERE app_id = %s", (app_id,))
    app = await cur.fetchone()
    if app is None:
        raise ValueError(f"unknown app_id {app_id}")
    matchers = await load_matcher_set(conn, app_id)
    start_block = app["start_block"]

    rematched = await _rematch_local(conn, app_id, matchers, start_block, end_block)

    # phase 2 only if some matcher targets an op type we may have dropped
    cur = await conn.execute(
        "SELECT DISTINCT op_type FROM app_matchers WHERE app_id = %s", (app_id,)
    )
    op_types = {r["op_type"] async for r in cur}
    needs_refetch = bool(op_types - ALWAYS_KEEP_OP_TYPES)
    fetched = 0
    if needs_refetch:
        logger.info("app %d: refetching %d..%d for %s",
                    app_id, start_block, end_block,
                    sorted(op_types - ALWAYS_KEEP_OP_TYPES))
        await run_backfill(
            pool, conn, matchers, start_block, end_block,
            fetch_virtual_ops=fetch_virtual_ops,
            checkpoint_name=f"app_backfill:{app_id}",
        )
        cur = await conn.execute(
            "SELECT count(*) AS n FROM operations "
            "WHERE app_ids @> %s::smallint[] AND block_num BETWEEN %s AND %s",
            ([app_id], start_block, end_block),
        )
        fetched = (await cur.fetchone())["n"] - rematched
    return {"rematched": rematched, "after_refetch": fetched}


async def _rematch_local(
    conn: psycopg.AsyncConnection,
    app_id: int,
    matchers: MatcherSet,
    start_block: int,
    end_block: int,
) -> int:
    """Phase 1: evaluate the app's matchers against ops already stored."""
    cur = await conn.execute("SELECT type_id, name FROM op_types")
    type_names = {r["type_id"]: r["name"] async for r in cur}
    total = 0
    cursor_op_id = 0
    while True:
        cur = await conn.execute(
            "SELECT op_id, block_num, op_type_id, body FROM operations "
            "WHERE op_id > %s AND block_num BETWEEN %s AND %s "
            "AND NOT app_ids @> %s::smallint[] "
            "ORDER BY op_id LIMIT %s",
            (cursor_op_id, start_block, end_block, [app_id], REMATCH_CHUNK),
        )
        rows = await cur.fetchall()
        if not rows:
            break
        cursor_op_id = rows[-1]["op_id"]
        hits = [
            r["op_id"] for r in rows
            if app_id in matchers.match(
                type_names.get(r["op_type_id"], ""), r["body"], r["block_num"]
            )
        ]
        if hits:
            await conn.execute(
                "UPDATE operations SET app_ids = app_ids || %s::smallint "
                "WHERE op_id = ANY(%s) AND NOT app_ids @> %s::smallint[]",
                (app_id, hits, [app_id]),
            )
            total += len(hits)
    await conn.commit()
    logger.info("app %d: re-matched %d stored ops", app_id, total)
    return total
