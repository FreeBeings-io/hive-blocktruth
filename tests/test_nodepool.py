import random

from blocktruth.nodepool import NodePool, NodeState


def make_pool(latencies: dict[str, float]) -> tuple[NodePool, list[NodeState]]:
    """A pool with the given url→latency nodes; returns (pool, node list)."""
    pool = NodePool(nodes={})  # empty; bypass DEFAULT_NODES seeding
    nodes = [NodeState(url=u, latency_ewma=lat) for u, lat in latencies.items()]
    return pool, nodes


def test_weighted_order_is_a_permutation():
    pool, nodes = make_pool({"a": 0.1, "b": 0.2, "c": 0.3})
    order = pool._weighted_order(nodes)
    assert len(order) == len(nodes)
    assert {n.url for n in order} == {"a", "b", "c"}  # every node, exactly once


def test_weighted_order_empty():
    pool, _ = make_pool({})
    assert pool._weighted_order([]) == []


def test_weighted_order_single_node():
    pool, nodes = make_pool({"only": 0.5})
    assert [n.url for n in pool._weighted_order(nodes)] == ["only"]


def test_weighted_order_favors_faster_node_first():
    """The first pick — which serves most calls — should land on the faster
    node far more often, while still sometimes rotating to the slower one."""
    random.seed(1234)
    pool, _ = make_pool({})
    fast = NodeState(url="fast", latency_ewma=0.02)
    slow = NodeState(url="slow", latency_ewma=1.0)

    runs = 1000
    first_is_fast = sum(
        pool._weighted_order([fast, slow])[0].url == "fast" for _ in range(runs)
    )
    # weights are 50:1, so the fast node should lead the overwhelming majority
    # of the time — but it is a weighted *random* pick, not always-fastest.
    assert first_is_fast > runs * 0.9
    assert first_is_fast < runs  # not deterministic — the slow node still wins sometimes


def test_weighted_order_spreads_across_equal_nodes():
    """Equal-latency nodes should each lead a roughly equal share — this is the
    load-spreading the picker exists for (no single hot node)."""
    random.seed(99)
    pool, _ = make_pool({})
    nodes = [NodeState(url=u, latency_ewma=0.1) for u in ("a", "b", "c", "d")]

    runs = 2000
    leads = {u: 0 for u in ("a", "b", "c", "d")}
    for _ in range(runs):
        leads[pool._weighted_order(nodes)[0].url] += 1
    # each of 4 equal nodes should lead ~25% of the time; allow a wide band
    for count in leads.values():
        assert runs * 0.18 < count < runs * 0.32


# -- rate-limit learning (AIMD) ------------------------------------------------

def test_429_rests_node_and_doubles_backoff():
    node = NodeState(url="strict", latency_ewma=0.1)
    assert not node.is_limited
    node.record_rate_limit()
    assert node.is_limited                 # resting now
    assert node.limit_backoff == 60.0      # doubled from the 30s floor
    node.record_rate_limit()
    assert node.limit_backoff == 120.0     # and again


def test_backoff_is_capped():
    node = NodeState(url="strict", latency_ewma=0.1)
    for _ in range(20):
        node.record_rate_limit()
    assert node.limit_backoff == 600.0     # RATE_LIMIT_BACKOFF_CAP


def test_success_decays_backoff_toward_floor():
    node = NodeState(url="strict", latency_ewma=0.1)
    node.record_rate_limit()
    node.record_rate_limit()               # backoff now 120
    for _ in range(200):
        node.record_success(0.1)
    assert node.limit_backoff == 30.0      # back at the floor, never below


def test_limited_node_is_not_healthy():
    pool = NodePool(nodes={"a": NodeState(url="a")})
    node = pool.nodes["a"]
    node.latency_ewma = 0.1
    assert pool.healthy_nodes() == [node]
    node.record_rate_limit()
    assert pool.healthy_nodes() == []      # resting nodes take no traffic


def test_parallel_fetches_scales_with_healthy_pool():
    def pool_with(n):
        pool = NodePool(nodes={"seed": NodeState(url="seed")})  # skip defaults
        pool.nodes = {
            str(i): NodeState(url=str(i), latency_ewma=0.1) for i in range(n)
        }
        return pool
    assert pool_with(1).parallel_fetches == 2    # floor
    assert pool_with(6).parallel_fetches == 4    # 2/3 of healthy
    assert pool_with(10).parallel_fetches == 6
    assert pool_with(15).parallel_fetches == 8   # cap


def test_parallel_fetches_cap_bounds_adaptive_value():
    pool = NodePool(nodes={str(i): NodeState(url=str(i), latency_ewma=0.1)
                           for i in range(15)})  # adaptive would give 8 (cap)
    assert pool.parallel_fetches == 8       # no cap set: cap-clamped adaptive
    pool.parallel_fetches_cap = 2
    assert pool.parallel_fetches == 2       # cap wins when lower than adaptive
    pool.parallel_fetches_cap = 100
    assert pool.parallel_fetches == 8       # cap higher than adaptive: adaptive wins
