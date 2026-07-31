"""The blocktruth service: backfill to LIB, then follow the tip — forever.

Lifecycle:
  1. apply schema, load matchers from the registry
  2. backfill from the configured start block (or the checkpoint) up to LIB
  3. live-follow with: registry hot-reload (LISTEN registry_changed),
     periodic account refresh from creation ops, periodic status logging,
     periodic node re-probing
  4. graceful shutdown on SIGINT/SIGTERM — finishes the current block,
     commits, exits (checkpoints make restart seamless)

Single-writer design: one DB connection, used only from the main loop.
The registry watcher and node prober run as side tasks with their own
connections; the watcher only sets a flag that the main loop acts on.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import time

from . import accounts, db, registry
from .backfill import run_backfill
from .config import MAX_BLOCK_RANGE
from .fetcher import get_head_info
from .follower import IDLE_POLL_SECONDS, LiveFollower
from .parallel_backfill import run_parallel_backfill
from .rpc import NodeError, RpcError
from .sources import make_source
from .watch import WatchSet

logger = logging.getLogger(__name__)

STATUS_INTERVAL = 30.0            # seconds between status log lines
ACCOUNT_REFRESH_INTERVAL = 300.0  # seconds between refresh_from_ops runs


class Service:
    def __init__(
        self,
        dsn: str,
        *,
        start_block: int | None = None,
        from_blocks_ago: int = 1000,
        fetch_virtual_ops: bool = True,
        backfill_source: str = "public",
        live_source: str = "public",
        local_endpoint: str = "http://127.0.0.1:8090",
        haf_dsn: str | None = None,
        backfill_workers: int = 1,
        log_level: str = "INFO",
    ):
        self.dsn = dsn
        self.log_level = log_level
        self.start_block = start_block
        self.from_blocks_ago = from_blocks_ago
        self.fetch_virtual_ops = fetch_virtual_ops
        self.backfill_source = backfill_source
        self.live_source = live_source
        self.local_endpoint = local_endpoint
        self.haf_dsn = haf_dsn
        self.backfill_workers = backfill_workers
        self.stop = asyncio.Event()
        self._reload_matchers = asyncio.Event()

    def install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self._request_stop, sig)

    def _request_stop(self, sig: signal.Signals) -> None:
        logger.info("received %s, shutting down after current block", sig.name)
        self.stop.set()

    async def run(self) -> None:
        conn = await db.connect(self.dsn)
        await db.apply_schema(conn)

        # one source instance per distinct kind; both phases may share it
        async with contextlib.AsyncExitStack() as stack:
            sources = {}
            for kind in {self.backfill_source, self.live_source}:
                sources[kind] = await stack.enter_async_context(
                    make_source(kind, local_endpoint=self.local_endpoint,
                                haf_dsn=self.haf_dsn)
                )
            backfill_src = sources[self.backfill_source]
            live_src = sources[self.live_source]

            side_tasks = [
                asyncio.create_task(
                    self._supervise(f"probe_loop[{kind}]", src.probe_loop)
                )
                for kind, src in sources.items()
            ]
            side_tasks.append(
                asyncio.create_task(
                    self._supervise(
                        "registry_watcher",
                        lambda: registry.watch_registry(
                            self.dsn, self._on_registry_change
                        ),
                    )
                )
            )
            try:
                await self._run_phases(backfill_src, live_src, conn)
            finally:
                for task in side_tasks:
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await task
                await conn.close()
        logger.info("shutdown complete")

    async def _on_registry_change(self) -> None:
        self._reload_matchers.set()

    async def _supervise(self, name: str, factory) -> None:
        """Keep a side task alive: a dead registry watcher means silently
        dropped ops, so crashes restart with backoff instead of being
        swallowed."""
        delay = 1.0
        while not self.stop.is_set():
            try:
                await factory()
                return  # completed normally (only happens at shutdown)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error(
                    "side task %s died: %r — restarting in %.0fs",
                    name, exc, delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60.0)
                # a registry change may have been missed during the gap;
                # reloading matchers is cheap, so always reconcile
                self._reload_matchers.set()

    async def _run_phases(self, backfill_src, live_src, conn) -> None:
        matchers = await registry.load_matcher_set(conn)
        watch = WatchSet()
        await watch.load(conn)
        head, lib = await get_head_info(backfill_src)

        checkpoint = await db.load_checkpoint(conn, "backfill")
        if checkpoint:
            start = checkpoint["last_block"] + 1
        elif self.start_block is not None:
            start = self.start_block
        else:
            start = lib - self.from_blocks_ago
        if start <= lib:
            # Parallel backfill (multi-process) when asked for and safe:
            # follow-matchers need global watch state that sharding would
            # split, so fall back to a single worker if any are present.
            parallel = self.backfill_workers > 1 and not matchers.follow_app_ids
            if self.backfill_workers > 1 and matchers.follow_app_ids:
                logger.warning(
                    "backfill-workers>1 ignored: follow-matchers require "
                    "single-worker backfill (global watch state)"
                )
            if parallel:
                logger.info(
                    "backfill phase: %d..%d via %d workers (%s)",
                    start, lib, self.backfill_workers, self.backfill_source,
                )
                await run_parallel_backfill(
                    conn, dsn=self.dsn, source_kind=self.backfill_source,
                    local_endpoint=self.local_endpoint, haf_dsn=self.haf_dsn,
                    start_block=min(start, lib), end_block=lib,
                    workers=self.backfill_workers,
                    fetch_virtual_ops=self.fetch_virtual_ops,
                    batch_size=MAX_BLOCK_RANGE, log_level=self.log_level,
                )
            else:
                logger.info(
                    "backfill phase: %d..%d via %s", start, lib,
                    backfill_src.health_summary(),
                )
                await run_backfill(
                    backfill_src, conn, matchers, min(start, lib), lib,
                    fetch_virtual_ops=self.fetch_virtual_ops,
                    stop=self.stop, watch=watch,
                )
        if self.stop.is_set():
            return

        checkpoint = await db.load_checkpoint(conn, "backfill")
        follower = LiveFollower(live_src, conn, matchers, watch=watch)
        await follower.start_from(
            checkpoint["last_block"], checkpoint["last_block_id"]
        )
        logger.info("live phase: following from %d", follower.last_block)

        last_status = last_refresh = time.monotonic()
        while not self.stop.is_set():
            if self._reload_matchers.is_set():
                self._reload_matchers.clear()
                follower.matchers = await registry.load_matcher_set(conn)
                logger.info("matchers hot-reloaded from registry")

            try:
                advanced = await follower.step()
            except (NodeError, RpcError) as exc:
                # transient chain-side trouble: log, breathe, keep following.
                # DB errors are NOT caught — crash and let systemd restart us.
                logger.warning("follower step failed (%s); retrying", exc)
                advanced = False
            if not advanced:
                # idle wait, but wake immediately on stop
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        self.stop.wait(), timeout=IDLE_POLL_SECONDS
                    )

            now = time.monotonic()
            if now - last_refresh >= ACCOUNT_REFRESH_INTERVAL:
                last_refresh = now
                await accounts.refresh_from_ops(conn)
            if now - last_status >= STATUS_INTERVAL:
                last_status = now
                head, lib = await get_head_info(live_src)
                logger.info(
                    "status: synced=%d head=%d lag=%d promoted=%d %s",
                    follower.last_block, head, head - follower.last_block,
                    follower.last_promoted, live_src.health_summary(),
                )
