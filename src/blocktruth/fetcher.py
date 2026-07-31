"""Block and virtual-op fetching on top of the node pool.

Includes the chain-integrity checks from DESIGN.md: every fetched batch is
verified internally (previous-hash linkage) and against the caller-supplied
hash of the preceding block, so a misbehaving public node cannot poison a
backfill silently.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, AsyncIterator

from . import config
from .nodepool import NodePool
from .rpc import NodeError

logger = logging.getLogger(__name__)

VIRTUAL_TRX_IN_BLOCK = 0xFFFFFFFF


class ChainIntegrityError(Exception):
    """A fetched block does not link to its predecessor."""


@dataclass
class BlockBatch:
    start_block: int
    blocks: list[dict]  # raw block_api blocks, in order

    @property
    def end_block(self) -> int:
        return self.start_block + len(self.blocks) - 1

    @property
    def last_block_id(self) -> str:
        return self.blocks[-1]["block_id"]


def verify_linkage(
    start_block: int, blocks: list[dict], previous_block_id: str | None
) -> None:
    """Check previous-hash continuity within a batch and to its predecessor."""
    expected_previous = previous_block_id
    for offset, block in enumerate(blocks):
        if expected_previous is not None and block["previous"] != expected_previous:
            raise ChainIntegrityError(
                f"block {start_block + offset}: previous={block['previous']} "
                f"!= expected {expected_previous}"
            )
        expected_previous = block["block_id"]


async def get_head_info(pool: NodePool) -> tuple[int, int]:
    """(head_block_number, last_irreversible_block_num), raced for freshness."""
    props = await pool.race("condenser_api.get_dynamic_global_properties", [])
    return props["head_block_number"], props["last_irreversible_block_num"]


async def fetch_block_range(
    pool: NodePool,
    start_block: int,
    count: int,
    previous_block_id: str | None = None,
) -> BlockBatch:
    """Fetch up to MAX_BLOCK_RANGE blocks, integrity-verified.

    `previous_block_id` is the block_id of `start_block - 1` when known
    (i.e. always during backfill except the very first batch).
    """
    if not 1 <= count <= config.MAX_BLOCK_RANGE:
        raise ValueError(f"count must be 1..{config.MAX_BLOCK_RANGE}, got {count}")
    # Some public nodes answer get_block_range with a null result (observed live
    # 2026-07-17: a healthy-probing node consistently returned result=None).
    # That's a node defect, not a range problem — retry so the pool rotates to
    # another node instead of crashing the caller on the subscript.
    result = None
    for attempt in range(5):
        result = await pool.call(
            "block_api.get_block_range",
            {"starting_block_num": start_block, "count": count},
            timeout=60,
        )
        if result is not None and "blocks" in result:
            break
        logger.warning(
            "null get_block_range result for %d+%d (attempt %d) — retrying "
            "on another node", start_block, count, attempt + 1,
        )
        await asyncio.sleep(0.5 * (attempt + 1))
    else:
        raise NodeError("<pool>", "block_api.get_block_range",
                        f"null result for range {start_block}+{count} after retries")
    blocks = result["blocks"]
    if len(blocks) < count:
        logger.info(
            "range %d+%d returned %d blocks (near head or node behind)",
            start_block, count, len(blocks),
        )
    verify_linkage(start_block, blocks, previous_block_id)
    return BlockBatch(start_block=start_block, blocks=blocks)


async def fetch_block(
    pool: NodePool, block_num: int, *, race: bool = False
) -> dict | None:
    """Single block; None if not yet produced. race=True for tip-following."""
    params = {"block_num": block_num}
    if race:
        result = await pool.race("block_api.get_block", params)
    else:
        result = await pool.call("block_api.get_block", params)
    return result.get("block")


async def iter_virtual_ops(
    pool: NodePool,
    block_range_begin: int,
    block_range_end: int,  # exclusive, per the API
    include_reversible: bool = False,
    page_limit: int = 1000,
) -> AsyncIterator[dict]:
    """All virtual ops in [begin, end), following the API's pagination cursor."""
    begin, op_begin = block_range_begin, 0
    while begin < block_range_end:
        result = await pool.call(
            "account_history_api.enum_virtual_ops",
            {
                "block_range_begin": begin,
                "block_range_end": block_range_end,
                "operation_begin": op_begin,
                "include_reversible": include_reversible,
                "limit": page_limit,
            },
            need_account_history=True,
            timeout=60,
        )
        for op in result["ops"]:
            yield op
        next_begin = result["next_block_range_begin"]
        next_op = result["next_operation_begin"]
        if (next_begin, next_op) == (begin, op_begin) or next_begin == 0:
            break  # exhausted
        if next_begin >= block_range_end and next_op == 0:
            break
        begin, op_begin = next_begin, next_op


async def stream_batches(
    pool: NodePool,
    start_block: int,
    end_block: int,  # inclusive
    previous_block_id: str | None = None,
    batch_size: int = config.MAX_BLOCK_RANGE,
) -> AsyncIterator[BlockBatch]:
    """Sequential, integrity-chained batches covering [start_block, end_block]."""
    current = start_block
    prev_id = previous_block_id
    while current <= end_block:
        count = min(batch_size, end_block - current + 1)
        batch = await fetch_block_range(pool, current, count, prev_id)
        if not batch.blocks:
            raise ChainIntegrityError(
                f"empty batch at {current}; range should exist"
            )
        yield batch
        prev_id = batch.last_block_id
        current = batch.end_block + 1
