import asyncio

import blocktruth.follower as follower_mod
from blocktruth.follower import LiveFollower
from blocktruth.matchers import Matcher, MatcherSet


def make_follower(matchers: MatcherSet) -> LiveFollower:
    """A follower positioned at promoted=100, no DB needed for the promotion
    decision (the no-vop path never touches conn; the vop path here returns
    before any DB write)."""
    f = LiveFollower(pool=object(), conn=object(), matchers=matchers)
    f.last_promoted = 100
    f.last_block = 110
    f.last_block_id = "id00000110"
    return f


def test_promote_skips_vop_fetch_when_no_virtual_matcher(monkeypatch):
    # Real-op-only matcher set (the live app) → enum_virtual_ops must not run.
    def boom(*a, **k):
        raise AssertionError("iter_virtual_ops must not be called")
    monkeypatch.setattr(follower_mod, "iter_virtual_ops", boom)

    f = make_follower(MatcherSet([
        Matcher(app_id=1, op_type="custom_json_operation", json_path="id",
                match_value="example-dapp"),
    ]))
    flips = []
    async def fake_flip(lib, vop_rows):
        flips.append((lib, vop_rows))
    f._flip_irreversible = fake_flip

    asyncio.run(f._promote_to(105))
    assert flips == [(105, [])]   # promoted straight to LIB, no vops fetched


def test_promote_fetches_vops_when_virtual_matcher_present(monkeypatch):
    seen = {}
    async def fake_iter(pool, begin, end):
        seen["range"] = (begin, end)
        if False:        # makes this an async generator that yields nothing
            yield
    monkeypatch.setattr(follower_mod, "iter_virtual_ops", fake_iter)

    f = make_follower(MatcherSet([
        Matcher(app_id=2, op_type="producer_reward_operation"),  # virtual
    ]))
    # No vops returned → coverage leaves effective at last_promoted, so it
    # returns before any DB write; we only assert the fetch was attempted.
    asyncio.run(f._promote_to(105))
    assert seen["range"] == (101, 106)   # fetched [first, lib+1)
