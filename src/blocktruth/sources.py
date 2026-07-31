"""Block sources: where blocks come from.

A block source is anything the fetcher can drive. The interface is the
duck-typed surface the rest of the code already speaks:

    async call(method, params=None, *, need_account_history=False,
               timeout=..., max_rounds=...) -> Any
    async race(method, params=None, *, contenders=..., timeout=...) -> Any
    async probe_loop() -> None        # runs forever; periodic health upkeep
    health_summary() -> str           # one line for status logging
    parallel_fetches: int             # backfill concurrency the source tolerates
    async context manager             # owns its HTTP client

Two implementations:

- PublicNodePool (nodepool.py): health-aware rotation over community API
  nodes, politeness throttle, tip racing.
- LocalHived (here): one trusted endpoint — no rotation, no politeness
  throttle, higher backfill concurrency. "Local" does not mean "assumed
  correct": chain-linkage verification stays on in the fetcher either way.

The truth tables produced from a given block range are byte-identical
regardless of which source served the blocks (enforced by the acceptance
test). Sources are per-phase config: backfill from one, live-follow from
another.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from . import config
from .nodepool import PublicNodePool
from .rpc import NodeError, rpc_call

logger = logging.getLogger(__name__)

LOCAL_PROBE_INTERVAL_SECONDS = 60


class LocalHived:
    """A single trusted hived endpoint (local node or LAN block server).

    No rotation and no politeness throttle — the operator owns the node, so
    the only limits are its capacity. Transport failures retry against the
    same endpoint with backoff (there is nowhere to fail over to). RpcError
    passes through untouched: on a minimal block-server hived, a missing
    plugin (e.g. account_history_api for virtual ops) should surface, not be
    retried.
    """

    DEFAULT_PARALLEL_FETCHES = 8  # trusted local endpoint; no politeness needed

    def __init__(self, endpoint: str, parallel_fetches: int | None = None):
        self.endpoint = endpoint
        self.client: httpx.AsyncClient | None = None
        self.head_block = 0
        # overridable per instance: N parallel backfill workers against the
        # same local endpoint must each use a SHARE of this budget, or their
        # in-flight batch memory multiplies by N and can OOM the host (each
        # in-flight batch holds up to batch_size full blocks before insert).
        self.parallel_fetches = parallel_fetches or self.DEFAULT_PARALLEL_FETCHES

    async def __aenter__(self) -> "LocalHived":
        self.client = httpx.AsyncClient(
            headers={"Content-Type": "application/json"},
            limits=httpx.Limits(max_connections=self.parallel_fetches * 2),
        )
        head, _ = await self._head_info()
        logger.info("local hived %s at head %d", self.endpoint, head)
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self.client:
            await self.client.aclose()

    async def _head_info(self) -> tuple[int, int]:
        props = await self.call(
            "condenser_api.get_dynamic_global_properties", []
        )
        self.head_block = props["head_block_number"]
        return props["head_block_number"], props["last_irreversible_block_num"]

    # -- BlockSource surface --------------------------------------------------

    async def call(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        need_account_history: bool = False,
        timeout: float = config.REQUEST_TIMEOUT_SECONDS,
        max_rounds: int = config.POOL_RETRY_ROUNDS,
    ) -> Any:
        assert self.client is not None
        last_exc: NodeError | None = None
        for round_num in range(max_rounds):
            if round_num > 0:
                delay = config.POOL_RETRY_BACKOFF * 2 ** (round_num - 1)
                logger.warning(
                    "local hived unreachable for %s (round %d/%d); "
                    "retrying in %.0fs",
                    method, round_num, max_rounds, delay,
                )
                await asyncio.sleep(delay)
            try:
                return await rpc_call(
                    self.client, self.endpoint, method, params, timeout
                )
            except NodeError as exc:
                last_exc = exc
        raise last_exc or NodeError(self.endpoint, method, "unreachable")

    async def race(
        self,
        method: str,
        params: dict | list | None = None,
        *,
        contenders: int = 1,
        timeout: float = config.TIP_RACE_TIMEOUT_SECONDS,
    ) -> Any:
        """One endpoint — a race of one. Kept for interface parity."""
        return await self.call(method, params, timeout=timeout, max_rounds=1)

    async def probe_loop(self) -> None:
        """Track the head for health_summary; failures just log (call() has
        its own retry)."""
        while True:
            await asyncio.sleep(LOCAL_PROBE_INTERVAL_SECONDS)
            try:
                await self._head_info()
            except NodeError as exc:
                logger.warning("local hived probe failed: %s", exc)

    def health_summary(self) -> str:
        return f"local={self.endpoint} head={self.head_block}"


def make_source(
    kind: str, *, local_endpoint: str, haf_dsn: str | None = None,
    parallel_fetches: int | None = None,
):
    """Build a block source from config. kind: 'public' | 'local' | 'haf'.

    parallel_fetches caps this instance's fetch concurrency — pass a reduced
    value when N instances will run concurrently against the same endpoint
    (parallel backfill workers), so total in-flight batch memory across all
    of them stays bounded instead of multiplying by N.
    """
    if kind == "public":
        return PublicNodePool(parallel_fetches_cap=parallel_fetches)
    if kind == "local":
        return LocalHived(local_endpoint, parallel_fetches=parallel_fetches)
    if kind == "haf":
        from .haf import HafSource  # deferred: only import psycopg-heavy path if used
        if not haf_dsn:
            raise ValueError("source 'haf' requires --haf-dsn (or HAF_DSN)")
        return HafSource(haf_dsn, parallel_fetches=parallel_fetches)
    raise ValueError(f"unknown block source {kind!r} (expected public|local|haf)")
