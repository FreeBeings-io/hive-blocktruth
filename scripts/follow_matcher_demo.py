"""Live demo of follow matchers (comment-tree capture).

Registers an app whose seed matcher catches peakd-authored top-level posts
(stand-in for the DAO's metadata-tagged updates), with follow=true. Backfills
a recent window and shows: watch-set growth, and captured comments that do
NOT carry the seed metadata themselves — i.e. replies captured purely via
tree-following.

Run:  python scripts/follow_matcher_demo.py   (one-shot, exits)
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
for noisy in ("httpx", "blocktruth.backfill", "blocktruth.nodepool"):
    logging.getLogger(noisy).setLevel(logging.WARNING)

DSN = "dbname=blocktruth"
WINDOW = 3000  # ~2.5 hours of chain — enough for posts to gather replies


async def main() -> None:
    admin = await psycopg.AsyncConnection.connect("dbname=postgres", autocommit=True)
    await admin.execute("DROP DATABASE IF EXISTS blocktruth")
    await admin.execute("CREATE DATABASE blocktruth")
    await admin.close()

    conn = await db.connect(DSN)
    await db.apply_schema(conn)

    async with NodePool() as pool:
        head, lib = await get_head_info(pool)
        start, end = lib - WINDOW, lib - 1

        app = await registry.register_app(conn, "tree-demo", start)
        await registry.add_matcher(
            conn, app, "comment_operation",
            json_path="json_metadata.app", match_regex=r"^peakd/",
            follow=True,
        )
        matchers = await registry.load_matcher_set(conn)
        print(f"backfilling [{start}, {end}] with follow matcher...")
        t0 = time.monotonic()
        await run_backfill(pool, conn, matchers, start, end,
                           fetch_virtual_ops=False)
        print(f"done in {time.monotonic() - t0:.1f}s")

        n_watch = (await (await conn.execute(
            "SELECT count(*) AS n FROM app_watch WHERE app_id = %s", (app,)
        )).fetchone())["n"]
        cur = await conn.execute(
            "SELECT o.body FROM operations o "
            "WHERE o.app_ids @> %s::smallint[]", ([app],))
        rows = await cur.fetchall()
        seeds = followed = 0
        sample = None
        for r in rows:
            meta = r["body"].get("json_metadata", "")
            if '"app": "peakd' in meta or '"app":"peakd' in meta:
                seeds += 1
            else:
                followed += 1
                if sample is None and r["body"].get("parent_author"):
                    sample = r["body"]
        print(f"\nwatch entries: {n_watch}")
        print(f"captured ops: {len(rows)} total — {seeds} seed-matched, "
              f"{followed} captured by tree-following only")
        if sample:
            print(f"sample followed reply: @{sample['author']}/"
                  f"{sample['permlink']}\n  -> parent @{sample['parent_author']}"
                  f"/{sample['parent_permlink']}"
                  f"\n  metadata: {sample.get('json_metadata', '')[:80]}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
