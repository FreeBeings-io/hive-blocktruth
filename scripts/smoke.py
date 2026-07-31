"""Live smoke test: probe the pool, fetch batches, virtual ops, race the tip.

Run:  python scripts/smoke.py
Hits real public nodes; small ranges only — be polite.
"""

import asyncio
import logging
import time

from blocktruth.fetcher import (
    fetch_block, fetch_block_range, get_head_info, iter_virtual_ops,
    stream_batches,
)
from blocktruth.nodepool import NodePool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


async def main() -> None:
    async with NodePool() as pool:
        healthy = pool.healthy_nodes()
        print(f"\nhealthy nodes ({len(healthy)}):")
        for n in healthy:
            print(f"  {n.url:35s} {n.latency_ewma * 1000:7.0f}ms "
                  f"head={n.head_block} ah={n.has_account_history}")

        head, lib = await get_head_info(pool)
        print(f"\nhead={head} lib={lib} (reversible window: {head - lib} blocks)")

        # backfill ranges must end at or below LIB; stay well clear of the head
        start = lib - 5000
        t0 = time.monotonic()
        batch = await fetch_block_range(pool, start, 1000)
        print(f"\nfetched+verified blocks {start}..{batch.end_block} "
              f"in {time.monotonic() - t0:.2f}s")

        t0 = time.monotonic()
        chained = 0
        async for b in stream_batches(pool, start, start + 2999,
                                      batch_size=1000):
            chained += len(b.blocks)
        print(f"streamed {chained} chained blocks in {time.monotonic() - t0:.2f}s")

        t0 = time.monotonic()
        vops = [op async for op in iter_virtual_ops(pool, start, start + 100)]
        types = {}
        for op in vops:
            types[op["op"]["type"]] = types.get(op["op"]["type"], 0) + 1
        print(f"\nvirtual ops in {start}..{start + 99}: {len(vops)} "
              f"in {time.monotonic() - t0:.2f}s")
        print(f"  top types: {sorted(types.items(), key=lambda kv: -kv[1])[:5]}")

        t0 = time.monotonic()
        block = await fetch_block(pool, head, race=True)
        status = "got it" if block else "not yet available"
        print(f"\nraced head block {head}: {status} "
              f"in {(time.monotonic() - t0) * 1000:.0f}ms")


if __name__ == "__main__":
    asyncio.run(main())
