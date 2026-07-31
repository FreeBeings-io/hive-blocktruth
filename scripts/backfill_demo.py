"""Live end-to-end demo: backfill a small recent range into local Postgres
with hardcoded matchers (Splinterlands custom_json as a stand-in dApp).

Run:  python scripts/backfill_demo.py [n_blocks]
Creates database 'blocktruth' if missing.
"""

import asyncio
import logging
import sys
import time

import psycopg

from blocktruth import db
from blocktruth.backfill import run_backfill
from blocktruth.fetcher import get_head_info
from blocktruth.matchers import Matcher, MatcherSet
from blocktruth.nodepool import NodePool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)

DSN = "dbname=blocktruth"

DEMO_MATCHERS = MatcherSet([
    # stand-in dApp: Splinterlands traffic (high volume, good stress test)
    Matcher(app_id=1, op_type="custom_json_operation",
            json_path="id", match_regex=r"^sm_"),
    # stand-in dApp: peakd posts/comments
    Matcher(app_id=2, op_type="comment_operation",
            json_path="json_metadata.app", match_regex=r"^peakd/"),
    # virtual-op consumer: witness rewards
    Matcher(app_id=3, op_type="producer_reward_operation"),
])


async def main(n_blocks: int) -> None:
    # ensure database exists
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
        start, end = lib - n_blocks, lib - 1
        print(f"backfilling [{start}, {end}] ({n_blocks} blocks), lib={lib}")
        t0 = time.monotonic()
        await run_backfill(pool, conn, DEMO_MATCHERS, start, end)
        elapsed = time.monotonic() - t0

    # report
    for query, label in [
        ("SELECT count(*) AS n FROM blocks", "blocks"),
        ("SELECT count(*) AS n FROM transactions", "transactions"),
        ("SELECT count(*) AS n FROM operations", "operations"),
    ]:
        row = await (await conn.execute(query)).fetchone()
        print(f"  {label:14s} {row['n']}")
    cur = await conn.execute(
        "SELECT t.name, count(*) AS n FROM operations o "
        "JOIN op_types t ON t.type_id = o.op_type_id "
        "GROUP BY t.name ORDER BY n DESC LIMIT 8")
    print("  top op types:")
    async for row in cur:
        print(f"    {row['name']:45s} {row['n']}")
    cur = await conn.execute(
        "SELECT unnest(app_ids) AS app, count(*) AS n FROM operations "
        "GROUP BY 1 ORDER BY 1")
    async for row in cur:
        print(f"  app {row['app']}: {row['n']} matched ops")
    rate = n_blocks / elapsed
    print(f"done in {elapsed:.1f}s ({rate:.0f} blocks/s — "
          f"{rate * 86400 / 28800:.0f}x realtime)")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 3000))
