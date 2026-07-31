"""Postgres layer: schema management, partitions, idempotent bulk inserts."""

from __future__ import annotations

import json
import logging
from importlib import resources
from typing import Iterable

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

logger = logging.getLogger(__name__)

PARTITION_SPAN = 1_000_000  # blocks per operations partition


async def connect(dsn: str) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(dsn, row_factory=dict_row)


async def apply_schema(conn: psycopg.AsyncConnection) -> None:
    sql = resources.files("blocktruth").joinpath("schema.sql").read_text()
    await conn.execute(sql)
    await seed_op_types(conn)
    await conn.commit()


async def seed_op_types(conn: psycopg.AsyncConnection) -> None:
    """Pre-seed op_types with the canonical name→id map so op_ids are
    deterministic regardless of ingestion order (sequential, parallel, any
    source). Idempotent; existing rows are left as-is."""
    from .opcatalog import CANONICAL_IDS
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO op_types (type_id, name) VALUES (%s, %s) "
            "ON CONFLICT (name) DO NOTHING",
            CANONICAL_IDS,
        )


async def ensure_partitions(
    conn: psycopg.AsyncConnection, start_block: int, end_block: int
) -> None:
    """Create operations partitions covering [start_block, end_block]."""
    first = start_block // PARTITION_SPAN
    last = end_block // PARTITION_SPAN
    for i in range(first, last + 1):
        low, high = i * PARTITION_SPAN, (i + 1) * PARTITION_SPAN
        await conn.execute(
            f"CREATE TABLE IF NOT EXISTS operations_p{i} "
            f"PARTITION OF operations FOR VALUES FROM ({low}) TO ({high})"
        )
    await conn.commit()


class OpTypeRegistry:
    """name <-> type_id mapping backed by op_types; assigns ids on first use."""

    def __init__(self) -> None:
        self._ids: dict[str, int] = {}

    async def load(self, conn: psycopg.AsyncConnection) -> None:
        cur = await conn.execute("SELECT type_id, name FROM op_types")
        self._ids = {r["name"]: r["type_id"] async for r in cur}

    async def get(self, conn: psycopg.AsyncConnection, name: str) -> int:
        if name in self._ids:
            return self._ids[name]
        # two writers (service + a standalone backfill_app) can race on the
        # same next id; the savepoint confines a type_id PK collision so the
        # surrounding batch transaction survives, then we retry
        for _ in range(5):
            try:
                async with conn.transaction():  # savepoint inside the batch
                    await conn.execute(
                        "INSERT INTO op_types (type_id, name) "
                        "SELECT coalesce(max(type_id), -1) + 1, %s FROM op_types "
                        "ON CONFLICT (name) DO NOTHING",
                        (name,),
                    )
            except psycopg.errors.UniqueViolation:
                continue  # lost the type_id race; retry
            cur = await conn.execute(
                "SELECT type_id FROM op_types WHERE name = %s", (name,)
            )
            row = await cur.fetchone()
            if row is not None:
                self._ids[name] = row["type_id"]
                return self._ids[name]
        raise RuntimeError(f"could not assign type_id for {name!r}")


async def insert_blocks(
    conn: psycopg.AsyncConnection,
    rows: Iterable[tuple],
    # (num, block_id, previous, ts, witness, irreversible, ops_count)
) -> None:
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO blocks (num, block_id, previous, ts, witness, irreversible, ops_count) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (num) DO NOTHING",
            list(rows),
        )


async def insert_transactions(
    conn: psycopg.AsyncConnection,
    rows: Iterable[tuple],  # (block_num, trx_in_block, trx_id, expiration)
) -> None:
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO transactions (block_num, trx_in_block, trx_id, expiration) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (block_num, trx_in_block) DO NOTHING",
            list(rows),
        )


async def insert_operations(
    conn: psycopg.AsyncConnection,
    rows: Iterable[tuple],
    # (op_id, block_num, trx_in_block, op_in_trx, op_type_id, body, ts, app_ids)
) -> None:
    prepared = [
        (op_id, bn, tib, oit, tid, Jsonb(body), ts, app_ids)
        for op_id, bn, tib, oit, tid, body, ts, app_ids in rows
    ]
    async with conn.cursor() as cur:
        await cur.executemany(
            "INSERT INTO operations "
            "(op_id, block_num, trx_in_block, op_in_trx, op_type_id, body, ts, app_ids) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (op_id, block_num) DO NOTHING",
            prepared,
        )


async def save_checkpoint(
    conn: psycopg.AsyncConnection,
    name: str,
    last_block: int,
    last_block_id: str | None,
    last_irreversible: int,
) -> None:
    await conn.execute(
        "INSERT INTO sync_state (name, last_block, last_block_id, last_irreversible) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (name) DO UPDATE SET last_block = EXCLUDED.last_block, "
        "last_block_id = EXCLUDED.last_block_id, "
        "last_irreversible = EXCLUDED.last_irreversible, updated_at = now()",
        (name, last_block, last_block_id, last_irreversible),
    )


async def load_checkpoint(
    conn: psycopg.AsyncConnection, name: str
) -> dict | None:
    cur = await conn.execute(
        "SELECT * FROM sync_state WHERE name = %s", (name,)
    )
    return await cur.fetchone()
