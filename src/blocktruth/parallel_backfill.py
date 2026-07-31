"""Parallel backfill via a recycling chunk queue (work-stealing).

Backfill is single-threaded per process — JSON parse + matcher evaluation +
row building saturate one core (asyncio + the GIL). For deep backfills that
core is the bottleneck, not the network or DB. So run N worker processes.

Rather than N fixed shards (equal block count, but block density is wildly
uneven — 2020 blocks are near-empty, 2021-2023 dense — so fixed shards leave
fast workers idle in the tail), the range is split into many small chunks in
a claim table. Each worker loops: atomically claim the next pending chunk
(`FOR UPDATE SKIP LOCKED`), back it fill, mark it done, claim the next —
until the queue is empty. Every core stays busy to the end and density
balances itself (workers in heavy regions just finish fewer chunks).

Determinism is unaffected: op_ids are fixed by block position + the canonical
op-type catalog (opcatalog.py), so chunked/parallel output is byte-identical
to a single sequential worker (asserted by the acceptance test). Inserts are
idempotent; per-chunk checkpoints make it resumable — a dead worker loses at
most its one in-flight chunk, which returns to the queue.

Not used when any matcher is a follow-matcher: the watch set is global,
cross-chunk state that chunking would split; the caller falls back to one
worker.
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing as mp
from concurrent.futures import ProcessPoolExecutor

import psycopg

from . import db, registry
from .backfill import CHECKPOINT, run_backfill
from .sources import LocalHived, PublicNodePool, make_source

logger = logging.getLogger(__name__)

DEFAULT_CHUNK_SIZE = 1_000_000  # blocks per queue chunk

# Total in-flight-batch budget shared across all workers against one
# endpoint. Each in-flight batch holds up to batch_size full blocks in
# memory before insertion (backfill.py); N workers each fetching a source's
# full default concurrency multiplies that memory by N and can OOM the host
# (observed live: 3 workers x LocalHived's default 8 => 24 batches in
# flight, OOM-killed repeatedly in the dense 2022-2023 block range). Workers
# split this budget instead: each gets max(1, TOTAL // n_workers).
TOTAL_FETCH_BUDGET = 8


def per_worker_fetches(n_workers: int, total_budget: int = TOTAL_FETCH_BUDGET) -> int:
    """Each of n_workers gets an equal share of the total in-flight-batch
    budget, floored at 1 (never zero — a worker must be able to fetch)."""
    return max(1, total_budget // max(1, n_workers))


_CHUNK_TABLE = """
CREATE TABLE IF NOT EXISTS backfill_chunks (
    lo     bigint PRIMARY KEY,
    hi     bigint NOT NULL,
    status text NOT NULL DEFAULT 'pending'  -- pending | running | done
)
"""


def _chunk_bounds(start: int, end: int, chunk_size: int) -> list[tuple[int, int]]:
    return [(lo, min(lo + chunk_size - 1, end))
            for lo in range(start, end + 1, chunk_size)]


def _worker(cfg: dict) -> int:
    """Process entrypoint: claim-and-fill chunks until the queue drains.
    Returns the number of chunks this worker completed."""
    logging.basicConfig(
        level=cfg["log_level"],
        format=f"%(asctime)s %(levelname)s [w{cfg['index']}] %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return asyncio.run(_worker_async(cfg))


async def _claim_chunk(conn: psycopg.AsyncConnection) -> tuple[int, int] | None:
    """Atomically claim the lowest pending chunk; None if the queue is empty.
    SKIP LOCKED lets workers claim concurrently without blocking each other."""
    cur = await conn.execute(
        "UPDATE backfill_chunks SET status='running' WHERE lo = ("
        "  SELECT lo FROM backfill_chunks WHERE status='pending' "
        "  ORDER BY lo LIMIT 1 FOR UPDATE SKIP LOCKED"
        ") RETURNING lo, hi"
    )
    row = await cur.fetchone()
    await conn.commit()
    return (row["lo"], row["hi"]) if row else None


async def _worker_async(cfg: dict) -> int:
    conn = await db.connect(cfg["dsn"])
    completed = 0
    try:
        matchers = await registry.load_matcher_set(conn)
        source = make_source(
            cfg["source_kind"], local_endpoint=cfg["local_endpoint"],
            haf_dsn=cfg.get("haf_dsn"),
            parallel_fetches=cfg["parallel_fetches"],
        )
        async with source as src:
            while True:
                claim = await _claim_chunk(conn)
                if claim is None:
                    break
                lo, hi = claim
                await run_backfill(
                    src, conn, matchers, lo, hi,
                    fetch_virtual_ops=cfg["fetch_virtual_ops"],
                    batch_size=cfg["batch_size"],
                    checkpoint_name=f"chunk-{lo}",
                )
                await conn.execute(
                    "UPDATE backfill_chunks SET status='done' WHERE lo=%s", (lo,)
                )
                await conn.commit()
                completed += 1
        return completed
    finally:
        await conn.close()


async def run_parallel_backfill(
    conn: psycopg.AsyncConnection,
    *,
    dsn: str,
    source_kind: str,
    local_endpoint: str,
    haf_dsn: str | None = None,
    start_block: int,
    end_block: int,
    workers: int,
    fetch_virtual_ops: bool,
    batch_size: int,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    log_level: str = "INFO",
    checkpoint_name: str = CHECKPOINT,
) -> None:
    """Backfill [start_block, end_block] with `workers` processes recycling
    through a chunk queue, then write the main checkpoint at end_block so the
    follower resumes from there.

    `conn` is the caller's connection — used only for setup (partitions, queue
    seed) and the final checkpoint, never by workers.
    """
    # partitions once (concurrent CREATE ... IF NOT EXISTS can race)
    await db.ensure_partitions(conn, start_block, end_block)

    # seed / resume the chunk queue
    await conn.execute(_CHUNK_TABLE)
    bounds = _chunk_bounds(start_block, end_block, chunk_size)
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO backfill_chunks (lo, hi) VALUES (%s, %s) "
            "ON CONFLICT (lo) DO NOTHING",
            bounds,
        )
    # any chunk left 'running' from a prior crashed run goes back in the queue
    await conn.execute(
        "UPDATE backfill_chunks SET status='pending' WHERE status='running'"
    )
    await conn.commit()

    pending = await (await conn.execute(
        "SELECT count(*) AS n FROM backfill_chunks WHERE status <> 'done'"
    )).fetchone()
    # commit so this connection is NOT idle-in-transaction during the long
    # gather below — an open txn holds back the vacuum horizon while workers
    # write heavily, bloating the truth tables.
    await conn.commit()
    if pending["n"] == 0:
        logger.info("all chunks already done")
    else:
        n_workers = max(1, min(workers, pending["n"]))
        fetches = per_worker_fetches(n_workers)
        logger.info(
            "parallel backfill: %d workers over %d chunks (%d blocks each) "
            "in %d..%d, %d fetches/worker (budget %d)", n_workers, len(bounds),
            chunk_size, start_block, end_block, fetches, TOTAL_FETCH_BUDGET,
        )
        cfg_base = {
            "dsn": dsn, "source_kind": source_kind,
            "local_endpoint": local_endpoint, "haf_dsn": haf_dsn,
            "parallel_fetches": fetches,
            "fetch_virtual_ops": fetch_virtual_ops, "batch_size": batch_size,
            "log_level": log_level,
        }
        configs = [{**cfg_base, "index": i} for i in range(n_workers)]
        loop = asyncio.get_running_loop()
        ctx = mp.get_context("spawn")
        with ProcessPoolExecutor(max_workers=n_workers, mp_context=ctx) as pool:
            results = await asyncio.gather(
                *(loop.run_in_executor(pool, _worker, c) for c in configs)
            )  # re-raises any worker exception
        logger.info("workers completed chunks: %s", results)

    left = await (await conn.execute(
        "SELECT count(*) AS n FROM backfill_chunks WHERE status <> 'done'"
    )).fetchone()
    if left["n"]:
        raise RuntimeError(f"{left['n']} chunks did not complete")

    cur = await conn.execute(
        "SELECT block_id FROM blocks WHERE num = %s", (end_block,)
    )
    row = await cur.fetchone()
    await db.save_checkpoint(
        conn, checkpoint_name, end_block, row["block_id"] if row else None, end_block
    )
    await conn.commit()
    logger.info("parallel backfill complete through %d", end_block)
