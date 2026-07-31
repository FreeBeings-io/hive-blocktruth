"""One-shot consumer demo: a dApp builds its derived DB from block truth.

Uses the data already in the local 'blocktruth' DB (from registry_demo.py).
The 'witness-rewards' app derives per-witness reward totals into its OWN
database ('witness_app'), with the cursor stored there too.

Run:  python scripts/consumer_demo.py
Runs to completion and exits — nothing stays running.
"""

import asyncio
import logging

import psycopg

from blocktruth.consumer import Consumer
from blocktruth.opid import decode_op_id

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

TRUTH_DSN = "dbname=blocktruth"
APP_DSN = "dbname=witness_app"

DERIVED_SQL = """
CREATE TABLE IF NOT EXISTS witness_totals (
    producer     text PRIMARY KEY,
    blocks       bigint NOT NULL DEFAULT 0,
    total_vests  numeric NOT NULL DEFAULT 0
)
"""


async def handler(ops: list[dict], app_conn: psycopg.AsyncConnection) -> None:
    """Fold producer_reward ops into per-witness totals."""
    for op in ops:
        body = op["body"]
        vests = int(body["vesting_shares"]["amount"])
        await app_conn.execute(
            "INSERT INTO witness_totals (producer, blocks, total_vests) "
            "VALUES (%s, 1, %s) ON CONFLICT (producer) DO UPDATE SET "
            "blocks = witness_totals.blocks + 1, "
            "total_vests = witness_totals.total_vests + EXCLUDED.total_vests",
            (body["producer"], vests),
        )


async def main() -> None:
    admin = await psycopg.AsyncConnection.connect("dbname=postgres", autocommit=True)
    exists = await (await admin.execute(
        "SELECT 1 FROM pg_database WHERE datname = 'witness_app'")).fetchone()
    if not exists:
        await admin.execute("CREATE DATABASE witness_app")
    await admin.close()

    app_conn = await psycopg.AsyncConnection.connect(APP_DSN)
    await app_conn.execute(DERIVED_SQL)
    await app_conn.commit()
    await app_conn.close()

    consumer = Consumer(TRUTH_DSN, APP_DSN, "witness-rewards")
    await consumer.connect()
    print(f"app_id={consumer.app_id}, cursor={await consumer.cursor()}")

    n = await consumer.catch_up(handler)
    cursor = await consumer.cursor()
    block, pos, _ = decode_op_id(cursor) if cursor else (0, 0, 0)
    print(f"processed {n} ops; cursor now {cursor} (block {block}, pos {pos})")

    n2 = await consumer.catch_up(handler)
    print(f"second catch_up: {n2} ops (cursor persisted -> no rework)")

    cur = await consumer.app.execute(
        "SELECT producer, blocks, total_vests FROM witness_totals "
        "ORDER BY blocks DESC LIMIT 8")
    print("\nderived table (top witnesses by blocks produced):")
    async for row in cur:
        print(f"  {row['producer']:20s} blocks={row['blocks']:4d} "
              f"vests={row['total_vests']}")
    cur = await consumer.app.execute(
        "SELECT count(*) AS n, sum(blocks) AS b FROM witness_totals")
    total = await cur.fetchone()
    print(f"  ({total['n']} witnesses, {total['b']} blocks total)")

    # prove the truth connection is read-only
    try:
        await consumer.truth.execute("DELETE FROM operations")
        print("\n!! truth DB accepted a write — BUG")
    except psycopg.errors.ReadOnlySqlTransaction:
        await consumer.truth.rollback()
        print("\ntruth connection correctly rejected a write (read-only)")

    await consumer.close()


if __name__ == "__main__":
    asyncio.run(main())
