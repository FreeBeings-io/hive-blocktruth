"""Account handling demo (one-shot, exits when done).

1. Bulk name sync, capped at 20 pages for the demo (full run: ~2.6k pages).
2. Resume proof: a second call continues from the checkpoint.
3. refresh_from_ops folds creation ops already stored in block truth.
4. On-demand property fetch + cache hit.

Run:  python scripts/accounts_demo.py
"""

import asyncio
import logging
import time

from blocktruth import accounts, db
from blocktruth.nodepool import NodePool

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)


async def main() -> None:
    conn = await db.connect("dbname=blocktruth")
    await db.apply_schema(conn)

    async with NodePool() as pool:
        t0 = time.monotonic()
        n = await accounts.sync_account_names(pool, conn, max_pages=20)
        rate = n / (time.monotonic() - t0)
        full_eta = 2_614_839 / rate / 60
        print(f"\nbulk sync: {n} names in {time.monotonic() - t0:.1f}s "
              f"({rate:.0f}/s -> full list ~{full_eta:.0f} min)")

        n2 = await accounts.sync_account_names(pool, conn, max_pages=2)
        cur = await conn.execute("SELECT count(*) AS n FROM accounts")
        total = (await cur.fetchone())["n"]
        print(f"resume: +{n2} more names, {total} total in table")

        folded = await accounts.refresh_from_ops(conn)
        cur = await conn.execute(
            "SELECT name, first_seen_block FROM accounts "
            "WHERE first_seen_block IS NOT NULL LIMIT 5")
        created = await cur.fetchall()
        print(f"\nrefresh_from_ops: {folded} creation ops; sample: "
              f"{[(r['name'], r['first_seen_block']) for r in created]}")

        t0 = time.monotonic()
        props = await accounts.get_account(pool, conn, "blocktrades")
        t1 = time.monotonic() - t0
        t0 = time.monotonic()
        props2 = await accounts.get_account(pool, conn, "blocktrades")
        t2 = time.monotonic() - t0
        print(f"\nproperties of 'blocktrades': balance={props['balance']}, "
              f"posts={props['post_count']}")
        print(f"  fetch={t1 * 1000:.0f}ms, cached={t2 * 1000:.0f}ms")
        missing = await accounts.get_account(pool, conn, "no-such-acct-xyz123")
        print(f"  unknown account -> {missing}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
