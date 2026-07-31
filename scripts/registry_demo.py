"""Live demo of the app registry (build step 4).

1. Fresh DB; register two apps via the registry; initial sync of 1000 blocks
   using registry-loaded matchers.
2. Register a third app AFTER the sync (podping custom_json — its ops were
   dropped) -> two-phase backfill: local re-match, then refetch.
3. Register a fourth app needing only transfers (always-keep) -> phase 1 only.

Run:  python scripts/registry_demo.py
"""

import asyncio
import logging
import time

import psycopg

from blocktruth import db, registry
from blocktruth.backfill import run_backfill
from blocktruth.fetcher import get_head_info
from blocktruth.nodepool import NodePool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
for noisy in ("httpx", "blocktruth.backfill"):
    logging.getLogger(noisy).setLevel(logging.WARNING)

DSN = "dbname=blocktruth"


async def app_op_counts(conn) -> dict[str, int]:
    cur = await conn.execute(
        "SELECT a.name, count(o.op_id) AS n FROM apps a "
        "LEFT JOIN operations o ON o.app_ids @> ARRAY[a.app_id]::smallint[] "
        "GROUP BY a.name ORDER BY a.name")
    return {r["name"]: r["n"] async for r in cur}


async def main() -> None:
    admin = await psycopg.AsyncConnection.connect("dbname=postgres", autocommit=True)
    await admin.execute("DROP DATABASE IF EXISTS blocktruth")
    await admin.execute("CREATE DATABASE blocktruth")
    await admin.close()

    conn = await db.connect(DSN)
    await db.apply_schema(conn)

    async with NodePool() as pool:
        head, lib = await get_head_info(pool)
        start, end = lib - 1000, lib - 1

        # -- 1. register two apps, then sync with registry-loaded matchers
        sl = await registry.register_app(conn, "splinterlands-mirror", start)
        await registry.add_matcher(
            conn, sl, "custom_json_operation",
            json_path="id", match_regex=r"^sm_", effective_from_block=start)
        rw = await registry.register_app(conn, "witness-rewards", start)
        await registry.add_matcher(
            conn, rw, "producer_reward_operation", effective_from_block=start)

        matchers = await registry.load_matcher_set(conn)
        print(f"\ninitial sync [{start}, {end}] with registry matchers...")
        t0 = time.monotonic()
        await run_backfill(pool, conn, matchers, start, end)
        print(f"  done in {time.monotonic() - t0:.1f}s")
        print(f"  per-app ops: {await app_op_counts(conn)}")

        # -- 2. late app whose ops were dropped -> needs phase 2 refetch
        pp = await registry.register_app(conn, "podping-feed", start)
        await registry.add_matcher(
            conn, pp, "custom_json_operation",
            json_path="id", match_regex=r"^pp_", effective_from_block=start)
        print("\nbackfilling late app 'podping-feed' (expects refetch)...")
        t0 = time.monotonic()
        stats = await registry.backfill_app(
            conn=conn, pool=pool, app_id=pp, end_block=end,
            fetch_virtual_ops=False)
        print(f"  {stats} in {time.monotonic() - t0:.1f}s")

        # -- 3. late app needing only always-keep ops -> phase 1 suffices
        tw = await registry.register_app(conn, "transfer-watch", start)
        await registry.add_matcher(
            conn, tw, "transfer_operation",
            json_path="memo", match_regex=r".", effective_from_block=start)
        print("\nbackfilling late app 'transfer-watch' (expects local only)...")
        t0 = time.monotonic()
        stats = await registry.backfill_app(
            conn=conn, pool=pool, app_id=tw, end_block=end)
        print(f"  {stats} in {time.monotonic() - t0:.1f}s")

        print(f"\nfinal per-app ops: {await app_op_counts(conn)}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
