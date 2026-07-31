"""Backfill worker: fetch block ranges in parallel, filter through matchers,
bulk-insert into block truth, checkpoint after every committed batch.

Pipeline shape: N ranges are fetched concurrently across the node pool, but
verification + insertion happen strictly in chain order so the previous-hash
chain check spans batch boundaries (DESIGN.md chain-integrity requirement).
Restart-safe: resumes from the sync_state checkpoint; inserts are idempotent.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import psycopg

from . import db
from .config import MAX_BLOCK_RANGE
from .fetcher import (
    ChainIntegrityError, fetch_block_range, iter_virtual_ops, verify_linkage,
)
from .matchers import MatcherSet
from .nodepool import NodePool
from .opid import VIRTUAL_TRX_IN_BLOCK, encode_op_id
from .watch import WatchSet

logger = logging.getLogger(__name__)

CHECKPOINT = "backfill"
# Concurrent ranges in flight when the source doesn't say (sources declare
# parallel_fetches: 4 for the polite public pool, higher for local hived).
PARALLEL_FETCHES = 4


def _ts(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


async def _ingest_batch(
    conn: psycopg.AsyncConnection,
    op_types: db.OpTypeRegistry,
    matchers: MatcherSet,
    blocks: list[dict],
    start_block: int,
    virtual_ops: list[dict],
    irreversible: bool,
    watch: WatchSet | None = None,
) -> tuple[int, int]:
    """Filter and insert one verified batch in a single transaction."""
    block_rows, tx_rows, op_rows = [], [], []
    vops_by_block: dict[int, list[dict]] = {}
    for vop in virtual_ops:
        vops_by_block.setdefault(vop["block"], []).append(vop)

    for offset, block in enumerate(blocks):
        block_num = start_block + offset
        ts = _ts(block["timestamp"])
        signed_ops = sum(len(t["operations"]) for t in block["transactions"])
        block_rows.append(
            (block_num, block["block_id"], block["previous"], ts,
             block["witness"], irreversible, signed_ops)
        )
        position = 0
        kept_txs = set()
        for trx_in_block, tx in enumerate(block["transactions"]):
            for op_in_trx, op in enumerate(tx["operations"]):
                op_type, body = op["type"], op["value"]
                keep, app_ids = matchers.keeps(op_type, body, block_num)
                if watch is not None and matchers.follow_app_ids:
                    seeds = matchers.follow_match(op_type, body, block_num)
                    extra = watch.process(op_type, body, seeds)
                    if extra:
                        app_ids = sorted(set(app_ids) | extra)
                        keep = True
                if keep:
                    type_id = await op_types.get(conn, op_type)
                    op_rows.append((
                        encode_op_id(block_num, position, type_id),
                        block_num, trx_in_block, op_in_trx, type_id,
                        body, ts, app_ids,
                    ))
                    kept_txs.add(trx_in_block)
                position += 1
        for vop in vops_by_block.get(block_num, ()):
            op_type, body = vop["op"]["type"], vop["op"]["value"]
            keep, app_ids = matchers.keeps(op_type, body, block_num)
            if keep:
                type_id = await op_types.get(conn, op_type)
                op_rows.append((
                    encode_op_id(block_num, position, type_id),
                    block_num, VIRTUAL_TRX_IN_BLOCK, vop["op_in_trx"],
                    type_id, body, ts, app_ids,
                ))
            position += 1
        for trx_in_block in sorted(kept_txs):
            tx = block["transactions"][trx_in_block]
            tx_rows.append((
                block_num, trx_in_block,
                block["transaction_ids"][trx_in_block],  # parallel to transactions
                _ts(tx["expiration"]),
            ))

    await db.insert_blocks(conn, block_rows)
    await db.insert_transactions(conn, tx_rows)
    await db.insert_operations(conn, op_rows)
    if watch is not None:
        await watch.flush(conn)  # same transaction as the ops they came from
    return len(block_rows), len(op_rows)


async def run_backfill(
    pool: NodePool,
    conn: psycopg.AsyncConnection,
    matchers: MatcherSet,
    start_block: int,
    end_block: int,  # inclusive; must be <= last irreversible block
    *,
    fetch_virtual_ops: bool = True,
    batch_size: int = MAX_BLOCK_RANGE,
    checkpoint_name: str = CHECKPOINT,
    stop: asyncio.Event | None = None,
    watch: WatchSet | None = None,
) -> None:
    """Sync [start_block, end_block] into block truth. Resumes automatically."""
    if watch is None and matchers.follow_app_ids:
        watch = WatchSet()
        await watch.load(conn)
    checkpoint = await db.load_checkpoint(conn, checkpoint_name)
    prev_block_id: str | None = None
    if checkpoint and checkpoint["last_block"] >= start_block:
        start_block = checkpoint["last_block"] + 1
        prev_block_id = checkpoint["last_block_id"]
        logger.info("resuming backfill at %d", start_block)
    if start_block > end_block:
        logger.info("backfill already complete")
        return

    await db.ensure_partitions(conn, start_block, end_block)
    op_types = db.OpTypeRegistry()
    await op_types.load(conn)

    async def fetch_one(range_start: int) -> tuple[list[dict], list[dict]]:
        count = min(batch_size, end_block - range_start + 1)
        batch = await fetch_block_range(pool, range_start, count)
        vops: list[dict] = []
        if fetch_virtual_ops:
            # every block has at least a producer_reward vop, so coverage is
            # verifiable. A node whose LIB trails our (raced) end block
            # silently omits tail vops — retry on another node, never accept
            # an incomplete stream.
            for attempt in range(3):
                vops = [
                    v async for v in
                    iter_virtual_ops(pool, range_start, range_start + count)
                ]
                covered = {v["block"] for v in vops}
                missing = [
                    n for n in range(range_start, range_start + count)
                    if n not in covered
                ]
                if not missing:
                    break
                logger.warning(
                    "vop stream missing %d block(s) (e.g. %d), retrying",
                    len(missing), missing[0],
                )
                await asyncio.sleep(1.5 * (attempt + 1))
            else:
                raise ChainIntegrityError(
                    f"virtual ops incomplete for range {range_start}+{count} "
                    f"after retries"
                )
        return batch.blocks, vops

    range_starts = list(range(start_block, end_block + 1, batch_size))
    done_blocks = 0
    window_start = 0
    while window_start < len(range_starts):
        if stop is not None and stop.is_set():
            logger.info("backfill interrupted by stop signal (resumable)")
            return
        # re-read each window: adaptive sources scale with pool health
        parallel = getattr(pool, "parallel_fetches", PARALLEL_FETCHES)
        window = range_starts[window_start:window_start + parallel]
        window_start += len(window)
        results = await asyncio.gather(*(fetch_one(rs) for rs in window))
        # insert strictly in chain order, re-verifying linkage across batches.
        # (no stop check here: the fetch cost is already paid, and committing
        # everything fetched keeps shutdown loss-free and resume cheap)
        for range_start, (blocks, vops) in zip(window, results):
            expected = min(batch_size, end_block - range_start + 1)
            if len(blocks) != expected:
                # backfill ranges end at/below LIB, so every block must
                # exist — a short/empty batch is a lagging or broken node.
                # Crash (resumable) rather than silently skip the tail.
                raise ChainIntegrityError(
                    f"range {range_start}+{expected} returned "
                    f"{len(blocks)} blocks; node served incomplete data"
                )
            verify_linkage(range_start, blocks, prev_block_id)
            n_blocks, n_ops = await _ingest_batch(
                conn, op_types, matchers, blocks, range_start, vops,
                irreversible=True, watch=watch,
            )
            prev_block_id = blocks[-1]["block_id"]
            await db.save_checkpoint(
                conn, checkpoint_name,
                range_start + len(blocks) - 1, prev_block_id, end_block,
            )
            await conn.commit()
            done_blocks += n_blocks
            logger.info(
                "backfill %d/%d blocks (+%d ops) at %d",
                done_blocks, end_block - start_block + 1, n_ops,
                range_start + n_blocks - 1,
            )
