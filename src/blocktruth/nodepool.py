"""Health-aware pool of public Hive API nodes (the `public` block source).

Routing policy (per DESIGN.md):
- periodic probe of every known node: latency EWMA + head-block freshness
  + plugin availability (account_history_api is not on every node)
- backfill calls use a latency-weighted pick across the healthy nodes (weighted
  round-robin), failing over down the resulting order — so load is spread over
  the pool rather than hammering the single fastest node (which invites rate
  limiting), while faster nodes still take proportionally more traffic
- tip calls race the 2-3 best nodes and take the first answer
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Any

import httpx

from . import config
from .rpc import NodeError, RpcError, rpc_call

logger = logging.getLogger(__name__)

_PROBE_METHOD = "condenser_api.get_dynamic_global_properties"
_AH_PROBE_PARAMS = {  # cheap account_history_api availability check
    "block_range_begin": 1,
    "block_range_end": 2,
    "limit": 1,
}


@dataclass
class NodeState:
    url: str
    latency_ewma: float | None = None     # seconds
    head_block: int = 0
    has_account_history: bool | None = None
    last_failure: float = 0.0             # monotonic timestamp
    consecutive_failures: int = 0
    last_probe: float = 0.0
    # rate-limit learning (AIMD): personal backoff doubles on each 429 and
    # decays multiplicatively on success, so the pool learns each node's
    # tolerance instead of tripping the same limiter repeatedly
    limited_until: float = 0.0            # monotonic; rest until then
    limit_backoff: float = config.RATE_LIMIT_BACKOFF_FLOOR

    def record_success(self, latency: float) -> None:
        alpha = config.LATENCY_EWMA_ALPHA
        self.latency_ewma = (
            latency
            if self.latency_ewma is None
            else alpha * latency + (1 - alpha) * self.latency_ewma
        )
        self.consecutive_failures = 0
        # earn back trust slowly: decay the learned backoff toward the floor
        self.limit_backoff = max(
            config.RATE_LIMIT_BACKOFF_FLOOR,
            self.limit_backoff * config.RATE_LIMIT_DECAY,
        )

    def record_failure(self) -> None:
        self.last_failure = time.monotonic()
        self.consecutive_failures += 1

    def record_rate_limit(self) -> None:
        """A 429: the node is fine, just limiting us. Rest it for its learned
        backoff and double the backoff for next time (capped)."""
        self.limited_until = time.monotonic() + self.limit_backoff
        self.limit_backoff = min(
            self.limit_backoff * 2, config.RATE_LIMIT_BACKOFF_CAP
        )

    @property
    def is_limited(self) -> bool:
        return time.monotonic() < self.limited_until


@dataclass
class PublicNodePool:
    nodes: dict[str, NodeState] = field(default_factory=dict)
    client: httpx.AsyncClient | None = None
    # overridable: N parallel backfill workers sharing this pool must each
    # get a SHARE of total concurrency, or in-flight batch memory multiplies
    # by N (each in-flight batch holds up to batch_size full blocks) and can
    # OOM the host. None = the adaptive pool-health-based default.
    parallel_fetches_cap: int | None = None

    @property
    def parallel_fetches(self) -> int:
        """Backfill concurrency, adapted to pool health: ~2/3 of the healthy
        nodes (clamped), so a big healthy pool works harder and a shrinking
        one self-throttles. Re-read by the backfill every window."""
        healthy = len(self.healthy_nodes())
        adaptive = max(config.PARALLEL_FETCHES_MIN,
                        min(config.PARALLEL_FETCHES_MAX, (healthy * 2) // 3))
        if self.parallel_fetches_cap is not None:
            return max(1, min(adaptive, self.parallel_fetches_cap))
        return adaptive

    def __post_init__(self) -> None:
        if not self.nodes:
            for url in config.DEFAULT_NODES:
                self.nodes[url] = NodeState(url=url)

    async def __aenter__(self) -> "PublicNodePool":
        self.client = httpx.AsyncClient(
            headers={"Content-Type": "application/json"},
            limits=httpx.Limits(max_connections=20),
        )
        await self.probe_all()
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self.client:
            await self.client.aclose()

    # -- probing ------------------------------------------------------------

    async def probe_all(self) -> None:
        await asyncio.gather(*(self._probe(n) for n in self.nodes.values()))
        healthy = self.healthy_nodes()
        logger.info(
            "probe complete: %d/%d healthy: %s",
            len(healthy), len(self.nodes), [n.url for n in healthy],
        )

    async def _probe(self, node: NodeState) -> None:
        assert self.client is not None
        node.last_probe = time.monotonic()
        start = time.monotonic()
        try:
            props = await rpc_call(self.client, node.url, _PROBE_METHOD, [])
            node.record_success(time.monotonic() - start)
            node.head_block = props["head_block_number"]
        except (NodeError, RpcError, KeyError) as exc:
            node.record_failure()
            logger.debug("probe failed for %s: %s", node.url, exc)
            return
        # plugin check only once (or after the node was down)
        if node.has_account_history is None:
            try:
                await rpc_call(
                    self.client, node.url,
                    "account_history_api.enum_virtual_ops", _AH_PROBE_PARAMS,
                )
                node.has_account_history = True
            except RpcError:
                node.has_account_history = False
            except NodeError:
                pass  # transient; retry on a later probe

    async def probe_loop(self) -> None:
        """Run forever; re-probe all nodes on a fixed interval."""
        while True:
            await asyncio.sleep(config.PROBE_INTERVAL_SECONDS)
            await self.probe_all()

    # -- selection ----------------------------------------------------------

    def health_summary(self) -> str:
        return f"healthy_nodes={len(self.healthy_nodes())}/{len(self.nodes)}"

    def healthy_nodes(self, need_account_history: bool = False) -> list[NodeState]:
        """Healthy nodes, best first (lowest latency)."""
        consensus_head = max((n.head_block for n in self.nodes.values()), default=0)
        now = time.monotonic()
        eligible = [
            n for n in self.nodes.values()
            if n.latency_ewma is not None
            and not n.is_limited
            and now - n.last_failure > config.FAILURE_COOLDOWN_SECONDS
            and consensus_head - n.head_block <= config.MAX_ACCEPTABLE_HEAD_LAG
            and (not need_account_history or n.has_account_history)
        ]
        return sorted(eligible, key=lambda n: n.latency_ewma or 1e9)

    def _weighted_order(self, nodes: list[NodeState]) -> list[NodeState]:
        """Healthy nodes in a latency-weighted random order (DESIGN: weighted
        round-robin). Each call samples without replacement with weight
        1/latency, so the first pick — which serves most calls — rotates across
        the pool (lower latency ⇒ likelier), and the full order doubles as the
        failover sequence. Spreading the first pick is what keeps any one node
        from being hit every call and tripping its rate limit."""
        remaining = list(nodes)
        order: list[NodeState] = []
        while remaining:
            weights = [1.0 / (n.latency_ewma or 1.0) for n in remaining]
            chosen = random.choices(remaining, weights=weights, k=1)[0]
            order.append(chosen)
            remaining.remove(chosen)
        return order

    # -- calling ------------------------------------------------------------

    async def call(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        need_account_history: bool = False,
        timeout: float = config.REQUEST_TIMEOUT_SECONDS,
        max_rounds: int = config.POOL_RETRY_ROUNDS,
    ) -> Any:
        """Call with failover: try healthy nodes in a latency-weighted random
        order until one answers (DESIGN: weighted round-robin). The order
        rotates per call so no single node carries every request, while faster
        nodes still take proportionally more.

        RpcError (node answered with an error) is raised immediately — it is
        almost always a bad request, and retrying it elsewhere wastes pool
        capacity. NodeError (transport) fails over to the next node.

        If the entire pool fails (or is empty), back off, re-probe all known
        nodes, and try again — up to max_rounds rounds. This rides out
        transient pool-wide outages (local network blips, mass node hiccups)
        instead of crashing the sync service.
        """
        assert self.client is not None
        last_exc: NodeError | None = None
        for round_num in range(max_rounds):
            if round_num > 0:
                delay = config.POOL_RETRY_BACKOFF * 2 ** (round_num - 1)
                logger.warning(
                    "pool exhausted for %s (round %d/%d); re-probing in %.0fs",
                    method, round_num, max_rounds, delay,
                )
                await asyncio.sleep(delay)
                await self.probe_all()
            for node in self._weighted_order(self.healthy_nodes(need_account_history)):
                start = time.monotonic()
                try:
                    result = await rpc_call(
                        self.client, node.url, method, params, timeout
                    )
                    node.record_success(time.monotonic() - start)
                    return result
                except NodeError as exc:
                    if exc.status_code == 429:
                        node.record_rate_limit()
                        logger.info(
                            "rate limited by %s; resting it %.0fs",
                            node.url, node.limited_until - time.monotonic(),
                        )
                    else:
                        node.record_failure()
                        logger.warning("failover: %s", exc)
                    last_exc = exc
        raise last_exc or NodeError("<pool>", method, "no healthy nodes")

    async def race(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        contenders: int = 3,
        timeout: float = config.TIP_RACE_TIMEOUT_SECONDS,
    ) -> Any:
        """Query the N best nodes concurrently; return the first success.

        Used at the chain tip where freshness beats efficiency.
        """
        assert self.client is not None
        nodes = self.healthy_nodes()[:contenders]
        if not nodes:
            raise NodeError("<pool>", method, "no healthy nodes")

        async def attempt(node: NodeState) -> Any:
            start = time.monotonic()
            result = await rpc_call(self.client, node.url, method, params, timeout)
            node.record_success(time.monotonic() - start)
            return result

        tasks = [asyncio.create_task(attempt(n)) for n in nodes]
        try:
            done, pending = set(), set(tasks)
            while pending:
                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    if task.exception() is None:
                        return task.result()
                    exc = task.exception()
                    logger.debug("race loser: %s", exc)
            # all contenders failed
            raise NodeError("<pool>", method, f"all {len(tasks)} racers failed")
        finally:
            for task in tasks:
                task.cancel()


# Back-compat name: the class was NodePool before the BlockSource split
# (sources.py) made "which pool" meaningful.
NodePool = PublicNodePool
