"""Deterministic encoded operation ids.

op_id = block_num << 32 | position_in_block << 8 | type_id

- block_num: 31 bits used today (~107M); fits until block ~2.1B (~200 years).
- position_in_block: 24 bits — position across the whole block, transactions
  first (in order), then virtual ops. Same op -> same position -> same id,
  so inserts are idempotent and replays/fork-reinserts never reassign ids.
- type_id: 8 bits — from the op_types table, assigned on first encounter.

op_ids sort in chain order, giving consumers a single-bigint cursor.
"""

from __future__ import annotations

MAX_POSITION = (1 << 24) - 1
MAX_TYPE_ID = (1 << 8) - 1
VIRTUAL_TRX_IN_BLOCK = 0xFFFFFFFF


def encode_op_id(block_num: int, position_in_block: int, type_id: int) -> int:
    if not 0 <= position_in_block <= MAX_POSITION:
        raise ValueError(f"position {position_in_block} out of range")
    if not 0 <= type_id <= MAX_TYPE_ID:
        raise ValueError(f"type_id {type_id} out of range")
    return (block_num << 32) | (position_in_block << 8) | type_id


def decode_op_id(op_id: int) -> tuple[int, int, int]:
    """-> (block_num, position_in_block, type_id)"""
    return op_id >> 32, (op_id >> 8) & MAX_POSITION, op_id & MAX_TYPE_ID


def block_cursor(block_num: int) -> int:
    """Smallest op_id belonging to `block_num`; use as an exclusive lower
    bound to read 'everything from this block on'."""
    return block_num << 32
