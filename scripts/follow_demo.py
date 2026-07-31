"""Live demo: catch up to LIB, then follow the chain tip for a while,
reporting per-block latency (local receive time vs block timestamp).

Run:  python scripts/follow_demo.py [seconds]
Requires the blocktruth database (run backfill_demo.py first or it starts fresh).
"""

import asyncio
import logging
import sys
import time
from datetime import datetime, timezone

import psycopg

from blocktruth import db
from blocktruth.fetcher import fetch_block, get_head_info
from blocktruth.follower import LiveFollower
from blocktruth.matchers import Matcher, MatcherSet
from blocktruth.nodepool import NodePool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)

DSN = "dbname=blocktruth"
MATCHERS = MatcherSet([
    Matcher(app_id=1, op_type="custom_json_operation",
            json_path="id", match_regex=r"^sm_"),
    Matcher(app_id=3, op_type="producer_reward_operation"),
])


async def main(duration: float) -> None:
    admin = await psycopg.AsyncConnection.connect("dbname=postgres", autocommit=True)
    exists = await (await admin.execute(
        "SELECT 1 FROM pg_database WHERE datname = 'blocktruth'")).fetchone()
    if not exists:
        await admin.execute("CREATE DATABASE blocktruth")
    await admin.close()

    conn = await db.connect(DSN)
    await db.apply_schema(conn)

    async with NodePool() as pool:
        head, lib = await get_head_info(pool)
        anchor_num = lib - 1
        anchor = await fetch_block(pool, anchor_num)
        follower = LiveFollower(pool, conn, MATCHERS)
        await follower.start_from(anchor_num, anchor["block_id"])
        print(f"following from {follower.last_block} (head={head}, lib={lib})\n")

        latencies = []
        deadline = time.monotonic() + duration
        while time.monotonic() < deadline:
            before = follower.last_block
            advanced = await follower.step()
            if advanced and follower.last_block > before:
                cur = await conn.execute(
                    "SELECT ts, irreversible FROM blocks WHERE num = %s",
                    (follower.last_block,))
                row = await cur.fetchone()
                lag = (datetime.now(timezone.utc) - row["ts"]).total_seconds()
                latencies.append(lag)
                cur = await conn.execute(
                    "SELECT count(*) AS n FROM operations WHERE block_num = %s",
                    (follower.last_block,))
                n_ops = (await cur.fetchone())["n"]
                print(f"  block {follower.last_block}  +{lag:5.2f}s after production"
                      f"  kept_ops={n_ops}  promoted_to={follower.last_promoted}")
            elif not advanced:
                await asyncio.sleep(0.3)

        cur = await conn.execute(
            "SELECT count(*) FILTER (WHERE irreversible) AS irr, "
            "count(*) FILTER (WHERE NOT irreversible) AS rev FROM blocks "
            "WHERE num > %s", (follower.last_promoted - 100,))
        row = await cur.fetchone()
        print(f"\nblocks followed: {len(latencies)}, "
              f"latency avg={sum(latencies)/len(latencies):.2f}s "
              f"min={min(latencies):.2f}s max={max(latencies):.2f}s")
        print(f"recent blocks: {row['irr']} irreversible, {row['rev']} reversible")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main(float(sys.argv[1]) if len(sys.argv) > 1 else 60))
