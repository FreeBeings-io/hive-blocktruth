"""Consumer library: what a dApp imports to drink from block truth.

Protocol (DESIGN.md):
- The app's cursor lives in the APP's own database, so processing and
  cursor-advance commit atomically in one local transaction.
- Ops are delivered in op_id order (total chain order, single bigint cursor).
- The truth connection is read-only; LISTEN block_applied is used as a wake-up
  hint only — every (re)connect reconciles from the cursor, so missed
  notifications never lose data.
- Default mode delivers only irreversible ops. Reversible mode (opt-in)
  delivers everything and requires an on_fork callback that must undo derived
  data above the fork base; the library rewinds the cursor itself.

KNOWN LIMITATION (reversible mode + virtual ops): virtual ops are ingested
at promotion time with op_ids inside their block. A reversible consumer that
has already advanced past that block (only possible when LIB lags the head,
i.e. rare non-OBI windows) will not see those vops — its cursor is above
their op_ids. Apps that depend on virtual ops should use irreversible mode
(vops are always present below the promotion boundary). A vop-specific
second cursor could lift this; deferred until an app actually needs it.

Usage:
    consumer = Consumer(TRUTH_DSN, APP_DSN, "my-dapp")
    await consumer.connect()
    await consumer.catch_up(handler)          # one-shot: drain to current end
    await consumer.run(handler)               # follow forever (LISTEN-driven)

`handler(ops, app_conn)` receives a batch of op dicts and the app DB
connection; whatever it writes commits atomically with the cursor advance.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Awaitable, Callable

import psycopg
from psycopg.rows import dict_row

from .opid import block_cursor

logger = logging.getLogger(__name__)

Handler = Callable[[list[dict], psycopg.AsyncConnection], Awaitable[None]]
ForkHandler = Callable[[int, psycopg.AsyncConnection], Awaitable[None]]

CURSOR_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS blocktruth_cursor (
    app_name      text PRIMARY KEY,
    last_op_id    bigint NOT NULL DEFAULT 0,
    -- block identity at the cursor, for offline fork detection
    last_block_num bigint,
    last_block_id  text,
    updated_at    timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE blocktruth_cursor ADD COLUMN IF NOT EXISTS last_block_num bigint;
ALTER TABLE blocktruth_cursor ADD COLUMN IF NOT EXISTS last_block_id text;
"""


class Consumer:
    def __init__(
        self,
        truth_dsn: str,
        app_dsn: str,
        app_name: str,
        *,
        batch_size: int = 1000,
        reversible: bool = False,
        on_fork: ForkHandler | None = None,
    ):
        if reversible and on_fork is None:
            raise ValueError("reversible mode requires an on_fork handler")
        self.truth_dsn = truth_dsn
        self.app_dsn = app_dsn
        self.app_name = app_name
        self.batch_size = batch_size
        self.reversible = reversible
        self.on_fork = on_fork
        self.truth: psycopg.AsyncConnection | None = None
        self.app: psycopg.AsyncConnection | None = None
        self.app_id: int | None = None

    async def connect(self) -> None:
        self.truth = await psycopg.AsyncConnection.connect(
            self.truth_dsn, row_factory=dict_row
        )
        # the truth DB is never written by consumers, enforce it client-side
        # too (server-side a read-only role should back this up)
        await self.truth.execute("SET default_transaction_read_only = on")
        await self.truth.commit()
        self.app = await psycopg.AsyncConnection.connect(
            self.app_dsn, row_factory=dict_row
        )
        await self.app.execute(CURSOR_TABLE_SQL)
        await self.app.execute(
            "INSERT INTO blocktruth_cursor (app_name) VALUES (%s) "
            "ON CONFLICT (app_name) DO NOTHING",
            (self.app_name,),
        )
        await self.app.commit()
        cur = await self.truth.execute(
            "SELECT app_id FROM apps WHERE name = %s", (self.app_name,)
        )
        row = await cur.fetchone()
        if row is None:
            raise ValueError(f"app {self.app_name!r} is not registered")
        self.app_id = row["app_id"]
        if self.reversible:
            await self._verify_continuity()

    async def close(self) -> None:
        for conn in (self.truth, self.app):
            if conn:
                await conn.close()

    # -- cursor ---------------------------------------------------------------

    async def cursor(self) -> int:
        cur = await self.app.execute(
            "SELECT last_op_id FROM blocktruth_cursor WHERE app_name = %s",
            (self.app_name,),
        )
        return (await cur.fetchone())["last_op_id"]

    async def _advance(
        self, op_id: int, block_num: int | None = None,
        block_id: str | None = None,
    ) -> None:
        await self.app.execute(
            "UPDATE blocktruth_cursor SET last_op_id = %s, "
            "last_block_num = coalesce(%s, last_block_num), "
            "last_block_id = coalesce(%s, last_block_id), "
            "updated_at = now() WHERE app_name = %s",
            (op_id, block_num, block_id, self.app_name),
        )

    async def _verify_continuity(self) -> None:
        """Reversible mode, on connect: detect forks that happened while we
        were offline (a missed fork_detected NOTIFY would otherwise leave
        orphan-derived data in place forever)."""
        cur = await self.app.execute(
            "SELECT last_block_num, last_block_id FROM blocktruth_cursor "
            "WHERE app_name = %s",
            (self.app_name,),
        )
        row = await cur.fetchone()
        if not row or row["last_block_id"] is None:
            return
        cur = await self.truth.execute(
            "SELECT block_id FROM blocks WHERE num = %s",
            (row["last_block_num"],),
        )
        truth_row = await cur.fetchone()
        await self.truth.commit()
        if truth_row and truth_row["block_id"] == row["last_block_id"]:
            return
        # our cursor block was orphaned (or rolled back) while offline.
        # rewind conservatively to the highest irreversible block at/below it.
        cur = await self.truth.execute(
            "SELECT max(num) AS m FROM blocks WHERE num <= %s AND irreversible",
            (row["last_block_num"],),
        )
        base = (await cur.fetchone())["m"] or 0
        await self.truth.commit()
        logger.warning(
            "%s: offline fork detected at block %d, rewinding to %d",
            self.app_name, row["last_block_num"], base,
        )
        await self._rewind(base)

    # -- reading --------------------------------------------------------------

    async def _fetch_batch(self, after: int) -> list[dict]:
        irr = "" if self.reversible else "AND b.irreversible"
        cur = await self.truth.execute(
            f"""
            SELECT o.op_id, o.block_num, o.trx_in_block, o.op_in_trx,
                   t.name AS op_type, o.body, o.ts, b.block_id,
                   tx.trx_id
            FROM operations o
            JOIN blocks b ON b.num = o.block_num
            JOIN op_types t ON t.type_id = o.op_type_id
            LEFT JOIN transactions tx
                   ON tx.block_num = o.block_num
                  AND tx.trx_in_block = o.trx_in_block
            WHERE o.app_ids @> %s::smallint[] AND o.op_id > %s {irr}
            ORDER BY o.op_id
            LIMIT %s
            """,
            ([self.app_id], after, self.batch_size),
        )
        rows = await cur.fetchall()
        await self.truth.commit()  # release the read snapshot
        return rows

    async def catch_up(self, handler: Handler) -> int:
        """Drain everything past the cursor; returns ops processed."""
        total = 0
        while True:
            after = await self.cursor()
            ops = await self._fetch_batch(after)
            if not ops:
                await self.app.commit()
                return total
            await handler(ops, self.app)
            last = ops[-1]
            await self._advance(
                last["op_id"], last["block_num"], last["block_id"]
            )
            await self.app.commit()  # handler writes + cursor, atomically
            total += len(ops)

    # -- following ------------------------------------------------------------

    async def run(self, handler: Handler) -> None:
        """Follow forever: catch up, then wake on block_applied NOTIFYs.

        A separate session-mode connection carries the LISTEN; the
        notification payload is ignored — it is only a wake-up.
        """
        listener = await psycopg.AsyncConnection.connect(
            self.truth_dsn, autocommit=True
        )
        try:
            await listener.execute("LISTEN block_applied")
            if self.reversible:
                await listener.execute("LISTEN fork_detected")
            await self.catch_up(handler)
            gen = listener.notifies()
            async for note in gen:
                if note.channel == "fork_detected":
                    await self._rewind(int(note.payload))
                await self.catch_up(handler)
        finally:
            await listener.close()

    async def _rewind(self, fork_base: int) -> None:
        """Reversible mode: undo derived data above the base, rewind cursor."""
        boundary = block_cursor(fork_base + 1)
        if await self.cursor() < boundary:
            return  # we never processed past the base
        logger.warning("%s: fork to %d, rewinding", self.app_name, fork_base)
        await self.on_fork(fork_base, self.app)
        await self.app.execute(
            "UPDATE blocktruth_cursor SET last_op_id = least(last_op_id, %s), "
            "last_block_num = NULL, last_block_id = NULL, "
            "updated_at = now() WHERE app_name = %s",
            (boundary - 1, self.app_name),
        )
        await self.app.commit()
