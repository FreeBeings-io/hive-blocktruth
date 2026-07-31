import pytest

from blocktruth.opid import block_cursor, decode_op_id, encode_op_id


def test_roundtrip():
    op_id = encode_op_id(107_155_600, 42, 18)
    assert decode_op_id(op_id) == (107_155_600, 42, 18)


def test_chain_order():
    ids = [
        encode_op_id(100, 0, 5),
        encode_op_id(100, 1, 2),    # later position beats lower type
        encode_op_id(100, 2, 0),
        encode_op_id(101, 0, 255),  # next block beats any position
    ]
    assert ids == sorted(ids)


def test_block_cursor_bounds():
    cursor = block_cursor(101)
    assert encode_op_id(100, 0xFFFFFF, 255) < cursor <= encode_op_id(101, 0, 0)


def test_out_of_range_rejected():
    with pytest.raises(ValueError):
        encode_op_id(100, 1 << 24, 0)
    with pytest.raises(ValueError):
        encode_op_id(100, 0, 256)
