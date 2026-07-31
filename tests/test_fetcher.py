import pytest

from blocktruth.fetcher import ChainIntegrityError, verify_linkage


def make_chain(start: int, n: int) -> list[dict]:
    blocks = []
    prev = f"id{start - 1:08x}"
    for i in range(start, start + n):
        bid = f"id{i:08x}"
        blocks.append({"block_id": bid, "previous": prev})
        prev = bid
    return blocks


def test_valid_chain_passes():
    blocks = make_chain(100, 5)
    verify_linkage(100, blocks, "id00000063")  # 99 = 0x63


def test_valid_chain_without_predecessor():
    blocks = make_chain(100, 5)
    verify_linkage(100, blocks, None)  # first batch ever: no predecessor known


def test_broken_internal_link_raises():
    blocks = make_chain(100, 5)
    blocks[3]["previous"] = "idbogus"
    with pytest.raises(ChainIntegrityError, match="block 103"):
        verify_linkage(100, blocks, None)


def test_wrong_predecessor_raises():
    blocks = make_chain(100, 5)
    with pytest.raises(ChainIntegrityError, match="block 100"):
        verify_linkage(100, blocks, "idwrong")


def test_empty_batch_is_noop():
    verify_linkage(100, [], "anything")


def test_local_hived_parallel_fetches_override():
    from blocktruth.sources import LocalHived
    default = LocalHived("http://x")
    assert default.parallel_fetches == LocalHived.DEFAULT_PARALLEL_FETCHES
    capped = LocalHived("http://x", parallel_fetches=2)
    assert capped.parallel_fetches == 2


def test_per_worker_fetches_shares_budget():
    from blocktruth.parallel_backfill import per_worker_fetches, TOTAL_FETCH_BUDGET
    assert per_worker_fetches(1) == TOTAL_FETCH_BUDGET
    assert per_worker_fetches(3) == TOTAL_FETCH_BUDGET // 3
    assert per_worker_fetches(100) == 1      # floored at 1, never 0
    assert per_worker_fetches(0) == TOTAL_FETCH_BUDGET  # guarded against div-by-zero


class _NullThenGoodPool:
    """Simulates a node that answers get_block_range with a null result."""
    def __init__(self, nulls, payload):
        self.nulls, self.payload, self.calls = nulls, payload, 0

    async def call(self, method, params, timeout=None):
        self.calls += 1
        if self.calls <= self.nulls:
            return None
        return self.payload


@pytest.mark.asyncio
async def test_fetch_block_range_retries_null_results():
    from blocktruth.fetcher import fetch_block_range
    payload = {"blocks": []}
    pool = _NullThenGoodPool(2, payload)
    batch = await fetch_block_range(pool, 100, 1)
    assert batch.blocks == []
    assert pool.calls == 3            # two nulls retried, third succeeded


@pytest.mark.asyncio
async def test_fetch_block_range_raises_after_persistent_nulls():
    from blocktruth.fetcher import fetch_block_range
    from blocktruth.rpc import NodeError
    pool = _NullThenGoodPool(99, {"blocks": []})
    with pytest.raises(NodeError):
        await fetch_block_range(pool, 100, 1)
