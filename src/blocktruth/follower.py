"""Live-tip follower: ingest new blocks ~1s behind production, handle
micro-forks, promote on LIB advance, NOTIFY consumers.

Semantics (DESIGN.md):
- New blocks ingest immediately, flagged irreversible=false (unless already
  at/below LIB — the OBI common case).
- Fork detection: an incoming block whose `previous` doesn't match our stored
  head means a micro-fork. Walk back to the fork base, delete orphaned rows,
  re-ingest the canonical chain. NOTIFY fork_detected with the base.
- Promotion: when LIB advances, flip irreversible flags and ingest the
  promoted blocks' virtual ops (vops are only final at irreversibility; their
  op_id positions are based on blocks.ops_count, so ids stay stable). The vop
  fetch (account_history_api.enum_virtual_ops — the heaviest pool call) is
  skipped entirely when no registered matcher wants virtual ops; then we
  promote straight to LIB. Resumes on its own when a vop matcher registers.
- After every applied block: NOTIFY block_applied, payload = block_num.
"""

from __future__ import annotations

import asyncio
import logging

import psycopg

from . import db
from .backfill import _ingest_batch, _ts
from .fetcher import fetch_block, get_head_info, iter_virtual_ops
from .matchers import MatcherSet
from .nodepool import NodePool
from .opid import VIRTUAL_TRX_IN_BLOCK, encode_op_id
from .watch import WatchSet

logger = logging.getLogger(__name__)

CHECKPOINT = "follower"
IDLE_POLL_SECONDS = 0.3   # between attempts when the next block isn't out yet
MAX_FORK_DEPTH = 100      # sanity bound when walking back to a fork base


class ForkDepthExceeded(Exception):
    pass


class LiveFollower:
    def __init__(
        self,
        pool: NodePool,
        conn: psycopg.AsyncConnection,
        matchers: MatcherSet,
        watch: WatchSet | None = None,
    ):
        self.pool = pool
        self.conn = conn
        self.matchers = matchers
        self.watch = watch
        self.op_types = db.OpTypeRegistry()
        self.last_block = 0
        self.last_block_id: str | None = None
        self.last_promoted = 0

    async def start_from(self, block_num: int, block_id: str | None) -> None:
        """Initialize position (e.g. from the backfill checkpoint)."""
        checkpoint = await db.load_checkpoint(self.conn, CHECKPOINT)
        if checkpoint and checkpoint["last_block"] >= block_num:
            self.last_block = checkpoint["last_block"]
            self.last_block_id = checkpoint["last_block_id"]
            self.last_promoted = checkpoint["last_irreversible"]
            logger.info("follower resuming at %d", self.last_block)
        else:
            self.last_block = block_num
            self.last_block_id = block_id
            self.last_promoted = block_num
        # crash-recovery: blocks the previous run stored reversibly may sit
        # BELOW blocks a restart-backfill stored irreversibly. Trust the DB
        # over the checkpoint: promotion must restart at the lowest
        # unpromoted block, or its vops are never fetched and its flags
        # never flip (irreversible consumers would skip those ops forever).
        cur = await self.conn.execute(
            "SELECT min(num) AS m FROM blocks WHERE NOT irreversible"
        )
        row = await cur.fetchone()
        if row["m"] is not None:
            self.last_promoted = min(self.last_promoted, row["m"] - 1)
        await self.op_types.load(self.conn)
        await db.ensure_partitions(
            self.conn, self.last_block, self.last_block + db.PARTITION_SPAN
        )

    async def run(self, stop: asyncio.Event | None = None) -> None:
        """Follow the tip until `stop` is set (or forever)."""
        while stop is None or not stop.is_set():
            advanced = await self.step()
            if not advanced:
                await asyncio.sleep(IDLE_POLL_SECONDS)

    async def step(self) -> bool:
        """Apply at most one new block (and any due promotion).

        Returns True if a block was applied (caller should retry
        immediately), False if the tip is reached.
        """
        block = await fetch_block(self.pool, self.last_block + 1, race=True)
        if block is None:
            # nothing new; promotion can still be due (LIB catches up)
            _, lib = await get_head_info(self.pool)
            await self._promote_to(min(lib, self.last_block))
            return False

        if self.last_block_id and block["previous"] != self.last_block_id:
            await self._handle_fork(block)
            return True

        await self._apply_block(self.last_block + 1, block)
        _, lib = await get_head_info(self.pool)
        await self._promote_to(min(lib, self.last_block))
        return True

    async def _apply_block(self, block_num: int, block: dict) -> None:
        if block_num % db.PARTITION_SPAN == 0:
            # crossing into a new partition range (~every 35 days)
            await db.ensure_partitions(
                self.conn, block_num, block_num + db.PARTITION_SPAN
            )
        await _ingest_batch(
            self.conn, self.op_types, self.matchers,
            [block], block_num, virtual_ops=[],
            irreversible=False,  # flipped by promotion
            watch=self.watch,
        )
        self.last_block = block_num
        self.last_block_id = block["block_id"]
        await db.save_checkpoint(
            self.conn, CHECKPOINT, block_num, block["block_id"],
            self.last_promoted,
        )
        await self.conn.execute(
            "SELECT pg_notify('block_applied', %s)", (str(block_num),)
        )
        await self.conn.commit()

    async def _promote_to(self, lib: int) -> None:
        """Flip irreversible flags up to `lib`, ingesting promoted blocks' vops
        only when a registered matcher actually wants virtual ops.

        Virtual ops (rewards, fills, producer_reward, …) come ONLY from the
        account_history_api enum_virtual_ops call — the heaviest, plugin-gated,
        most rate-limited request in the pool. When no matcher targets a virtual
        op type, every fetched vop is dropped by keeps(), so the call is pure
        overhead: skip it and promote straight to LIB. The registry hot-reload
        (LISTEN registry_changed) reassigns self.matchers, so fetching resumes
        on its own the moment an app registers a virtual-op matcher.
        """
        if lib <= self.last_promoted:
            return
        first = self.last_promoted + 1

        if not self.matchers.wants_virtual_ops():
            await self._flip_irreversible(lib, vop_rows=[])
            return

        vops = [
            v async for v in iter_virtual_ops(self.pool, first, lib + 1)
        ]
        # `lib` was raced from the freshest node, but the node serving the
        # vops may have a lower LIB and silently omit the tail blocks. Every
        # Hive block has at least a producer_reward vop, so coverage is
        # checkable: only promote the contiguously covered prefix; the rest
        # promotes on a later pass.
        covered = {v["block"] for v in vops}
        effective = self.last_promoted
        while effective < lib and (effective + 1) in covered:
            effective += 1
        if effective < lib:
            logger.info(
                "vop stream covered %d..%d, deferring promotion of %d..%d",
                first, effective, effective + 1, lib,
            )
        if effective <= self.last_promoted:
            return
        lib = effective
        vops = [v for v in vops if v["block"] <= effective]
        cur = await self.conn.execute(
            "SELECT num, ops_count FROM blocks WHERE num BETWEEN %s AND %s",
            (first, lib),
        )
        ops_counts = {r["num"]: r["ops_count"] async for r in cur}
        vop_rows = []
        position: dict[int, int] = {}
        for vop in vops:
            block_num = vop["block"]
            op_type, body = vop["op"]["type"], vop["op"]["value"]
            pos = position.setdefault(block_num, ops_counts.get(block_num, 0))
            position[block_num] = pos + 1
            keep, app_ids = self.matchers.keeps(op_type, body, block_num)
            if not keep:
                continue
            type_id = await self.op_types.get(self.conn, op_type)
            vop_rows.append((
                encode_op_id(block_num, pos, type_id),
                block_num, VIRTUAL_TRX_IN_BLOCK, vop["op_in_trx"],
                type_id, body, _ts(vop["timestamp"]), app_ids,
            ))
        await self._flip_irreversible(lib, vop_rows)

    async def _flip_irreversible(self, lib: int, vop_rows: list) -> None:
        """Persist any kept vops, flip irreversible up to `lib`, checkpoint."""
        if vop_rows:
            await db.insert_operations(self.conn, vop_rows)
        await self.conn.execute(
            "UPDATE blocks SET irreversible = true "
            "WHERE num <= %s AND NOT irreversible", (lib,),
        )
        self.last_promoted = lib
        await db.save_checkpoint(
            self.conn, CHECKPOINT, self.last_block, self.last_block_id, lib,
        )
        await self.conn.commit()
        logger.debug("promoted to %d (%d vops kept)", lib, len(vop_rows))

    async def _handle_fork(self, mismatched_block: dict) -> None:
        """Walk back to the fork base, roll back orphans, resume from there."""
        logger.warning(
            "fork detected at %d: incoming previous=%s != stored %s",
            self.last_block + 1, mismatched_block["previous"], self.last_block_id,
        )
        # the promoted block itself is a valid fork base (a fork replaces only
        # blocks above it) — in the OBI norm last_promoted == last_block, so
        # the very first check is usually the match
        base = self.last_block
        found = False
        for _ in range(MAX_FORK_DEPTH):
            if base < self.last_promoted:
                raise ForkDepthExceeded(
                    f"fork reaches below promoted block {self.last_promoted}"
                )
            canonical = await fetch_block(self.pool, base, race=True)
            cur = await self.conn.execute(
                "SELECT block_id FROM blocks WHERE num = %s", (base,)
            )
            stored = await cur.fetchone()
            if canonical and stored and canonical["block_id"] == stored["block_id"]:
                found = True
                break
            base -= 1
        if not found:
            raise ForkDepthExceeded(f"no fork base within {MAX_FORK_DEPTH} blocks")

        # roll back everything above the base
        await self.conn.execute("DELETE FROM operations WHERE block_num > %s", (base,))
        await self.conn.execute("DELETE FROM transactions WHERE block_num > %s", (base,))
        await self.conn.execute("DELETE FROM blocks WHERE num > %s", (base,))
        cur = await self.conn.execute(
            "SELECT block_id FROM blocks WHERE num = %s", (base,)
        )
        row = await cur.fetchone()
        self.last_block = base
        self.last_block_id = row["block_id"] if row else None
        await db.save_checkpoint(
            self.conn, CHECKPOINT, base, self.last_block_id, self.last_promoted,
        )
        await self.conn.execute(
            "SELECT pg_notify('fork_detected', %s)", (str(base),)
        )
        await self.conn.commit()
        logger.warning("rolled back to fork base %d", base)
