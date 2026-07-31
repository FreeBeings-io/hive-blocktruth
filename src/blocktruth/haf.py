"""HAF block source: read blocks and virtual ops from a local HAF node's
Postgres instead of over JSON-RPC.

HAF (Hive Application Framework) is hived's `sql_serializer` plugin pushing the
chain into Postgres. When the operator already runs a HAF node, reading blocks
straight from its SQL is faster and cheaper than RPC — no HTTP, no pagination
round-trips, no politeness throttle.

`HafSource` implements the same duck-typed BlockSource surface as
`PublicNodePool`/`LocalHived` (see sources.py): it answers the exact JSON-RPC
methods the fetcher calls (`block_api.get_block_range`, `block_api.get_block`,
`account_history_api.enum_virtual_ops`, `condenser_api.get_dynamic_global_
properties`) by building RPC-shaped results from HAF's views. So it is a pure
drop-in: the fetcher, matcher engine, op-id encoding, and truth schema are all
unchanged, and the acceptance test (byte-identical truth from any source) is the
correctness gate.

HAF SCHEMA ASSUMPTIONS — verify against your HAF version.
All the HAF-specific SQL is the small set of named constants below; they target
the modern HAF layout (`hive.*_view` API views + the `hafd` data schema). The
one query most likely to need adjustment per HAF version is `SQL_IRREVERSIBLE`
(the irreversible-block boundary) — if startup errors with a missing relation,
that's the constant to fix. A mistuned SQL fails loudly at startup (missing
relation / column), never silently: capture stays correct-by-construction
because the parser and verification are the RPC path's, unchanged.
"""

from __future__ import annotations

import asyncio
import logging
import re
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import psycopg
from psycopg.rows import dict_row

from . import config
from .rpc import NodeError

logger = logging.getLogger(__name__)

HAF_PROBE_INTERVAL_SECONDS = 60

# -- HAF SQL (verify against your HAF version; see module docstring) ----------

# head = highest imported block (may be reversible); irreversible = highest
# permanent block. Modern HAF keeps irreversible blocks in `hafd.blocks` and the
# reversible fork in `hafd.blocks_reversible`, unioned by `hive.blocks_view`.
SQL_HEAD = "SELECT COALESCE(MAX(num), 0) AS head FROM hive.blocks_view"
SQL_IRREVERSIBLE = "SELECT COALESCE(MAX(num), 0) AS lib FROM hafd.blocks"

# Block headers for [begin, end). block_id/previous are the 40-hex block ids the
# fetcher chains on; witness resolves the producer account id to its name.
SQL_BLOCKS = """
SELECT b.num,
       encode(b.hash, 'hex') AS block_id,
       encode(b.prev, 'hex') AS previous,
       b.created_at,
       a.name AS witness
FROM hive.blocks_view b
JOIN hive.accounts_view a ON a.id = b.producer_account_id
WHERE b.num >= %s AND b.num < %s
ORDER BY b.num
"""

# One row per transaction in the range (all of them — matchers filter later).
SQL_TXS = """
SELECT block_num, trx_in_block,
       encode(trx_hash, 'hex') AS trx_id,
       expiration
FROM hive.transactions_view
WHERE block_num >= %s AND block_num < %s
ORDER BY block_num, trx_in_block
"""

# Signed (non-virtual) ops in the range, in block/trx/op order. `body` is the
# jsonb operation in legacy {"type","value"} form — exactly what the parser
# reads. All signed ops are returned; the matcher engine decides what to keep.
SQL_SIGNED_OPS = """
SELECT o.block_num, o.trx_in_block, o.op_pos, o.body
FROM hive.operations_view o
JOIN hive.operation_types t ON t.id = o.op_type_id
WHERE o.block_num >= %s AND o.block_num < %s AND NOT t.is_virtual
ORDER BY o.block_num, o.trx_in_block, o.op_pos
"""

# Virtual ops in the range, paginated by the HAF op id cursor (`o.id`), which
# sorts in canonical chain order — mirroring account_history_api.enum_virtual_ops.
SQL_VOPS = """
SELECT o.id, o.block_num, o.op_pos, o.body
FROM hive.operations_view o
JOIN hive.operation_types t ON t.id = o.op_type_id
WHERE o.block_num >= %s AND o.block_num < %s AND t.is_virtual AND o.id >= %s
ORDER BY o.id
LIMIT %s
"""


def _redact(dsn: str) -> str:
    return re.sub(r"password=\S+", "password=***", dsn)


def _iso(dt: Any) -> str:
    """HAF timestamps come back as datetimes; the parser expects the block_api
    ISO string form (`fromisoformat`-parseable)."""
    return dt.isoformat() if hasattr(dt, "isoformat") else str(dt)


class HafSource:
    """A local HAF node's Postgres, presented as a BlockSource.

    Uses a small fixed pool of connections (one per tolerated parallel fetch) so
    concurrent backfill workers don't serialize on a single connection. Errors
    surface as `NodeError` for parity with the RPC sources.
    """

    DEFAULT_PARALLEL_FETCHES = 8  # local DB; the ceiling is its own capacity

    def __init__(self, dsn: str, parallel_fetches: int | None = None):
        self.dsn = dsn
        self.parallel_fetches = parallel_fetches or self.DEFAULT_PARALLEL_FETCHES
        self.head_block = 0
        self._pool: asyncio.Queue[psycopg.AsyncConnection] | None = None
        self._conns: list[psycopg.AsyncConnection] = []

    async def __aenter__(self) -> "HafSource":
        self._pool = asyncio.Queue()
        for _ in range(self.parallel_fetches):
            conn = await psycopg.AsyncConnection.connect(
                self.dsn, row_factory=dict_row, autocommit=True
            )
            self._conns.append(conn)
            self._pool.put_nowait(conn)
        head, _ = await self._head_info()
        logger.info("HAF source %s at head %d", _redact(self.dsn), head)
        return self

    async def __aexit__(self, *exc: object) -> None:
        for conn in self._conns:
            await conn.close()

    @asynccontextmanager
    async def _conn(self) -> AsyncIterator[psycopg.AsyncConnection]:
        assert self._pool is not None
        conn = await self._pool.get()
        try:
            yield conn
        finally:
            self._pool.put_nowait(conn)

    async def _query(self, sql: str, params: tuple) -> list[dict]:
        try:
            async with self._conn() as conn:
                cur = await conn.execute(sql, params)
                return await cur.fetchall()
        except psycopg.Error as exc:
            raise NodeError(_redact(self.dsn), "haf-query", str(exc)) from exc

    async def _head_info(self) -> tuple[int, int]:
        head = (await self._query(SQL_HEAD, ()))[0]["head"]
        lib = (await self._query(SQL_IRREVERSIBLE, ()))[0]["lib"]
        self.head_block = head
        return head, lib

    async def _block_range(self, start: int, count: int) -> list[dict]:
        end = start + count  # exclusive
        brows = await self._query(SQL_BLOCKS, (start, end))
        if not brows:
            return []
        trows = await self._query(SQL_TXS, (start, end))
        orows = await self._query(SQL_SIGNED_OPS, (start, end))

        # index txs and ops by block for assembly
        txs_by_block: dict[int, list[dict]] = {}
        for t in trows:
            txs_by_block.setdefault(t["block_num"], []).append(t)  # already ordered
        ops_by_key: dict[tuple[int, int], list[dict]] = {}
        for o in orows:
            ops_by_key.setdefault((o["block_num"], o["trx_in_block"]), []).append(o["body"])

        blocks = []
        for b in brows:
            num = b["num"]
            txs = txs_by_block.get(num, [])
            transactions = [
                {
                    "operations": ops_by_key.get((num, t["trx_in_block"]), []),
                    "expiration": _iso(t["expiration"]),
                }
                for t in txs
            ]
            blocks.append({
                "block_id": b["block_id"],
                "previous": b["previous"],
                "timestamp": _iso(b["created_at"]),
                "witness": b["witness"],
                "transactions": transactions,
                "transaction_ids": [t["trx_id"] for t in txs],
            })
        return blocks

    async def _enum_virtual_ops(self, params: dict) -> dict:
        begin = params["block_range_begin"]
        end = params["block_range_end"]  # exclusive
        op_begin = params.get("operation_begin", 0)
        limit = params.get("limit", 1000)
        rows = await self._query(SQL_VOPS, (begin, end, op_begin, limit))
        ops = [
            {"block": r["block_num"], "op_in_trx": r["op_pos"], "op": r["body"]}
            for r in rows
        ]
        if len(rows) == limit:  # a full page — more may remain; advance the cursor
            last = rows[-1]
            return {
                "ops": ops,
                "next_block_range_begin": last["block_num"],
                "next_operation_begin": last["id"] + 1,
            }
        # short page => exhausted; signal done in the fetcher's cursor terms
        return {"ops": ops, "next_block_range_begin": end, "next_operation_begin": 0}

    # -- BlockSource surface --------------------------------------------------

    async def call(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        need_account_history: bool = False,
        timeout: float = config.REQUEST_TIMEOUT_SECONDS,
        max_rounds: int = config.POOL_RETRY_ROUNDS,
    ) -> Any:
        p = params or {}
        if method == "condenser_api.get_dynamic_global_properties":
            head, lib = await self._head_info()
            return {"head_block_number": head, "last_irreversible_block_num": lib}
        if method == "block_api.get_block_range":
            return {"blocks": await self._block_range(p["starting_block_num"], p["count"])}
        if method == "block_api.get_block":
            blocks = await self._block_range(p["block_num"], 1)
            return {"block": blocks[0] if blocks else None}
        if method == "account_history_api.enum_virtual_ops":
            return await self._enum_virtual_ops(p)
        raise NodeError(_redact(self.dsn), method, "method not served by HAF source")

    async def race(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        contenders: int = 1,
        timeout: float = config.TIP_RACE_TIMEOUT_SECONDS,
    ) -> Any:
        return await self.call(method, params, timeout=timeout, max_rounds=1)

    async def probe_loop(self) -> None:
        while True:
            await asyncio.sleep(HAF_PROBE_INTERVAL_SECONDS)
            try:
                await self._head_info()
            except NodeError as exc:
                logger.warning("HAF probe failed: %s", exc)

    def health_summary(self) -> str:
        return f"haf={_redact(self.dsn)} head={self.head_block}"
