"""Entrypoint: python -m blocktruth [options]

Backfills to LIB, then follows the chain tip until SIGINT/SIGTERM.
"""

import argparse
import asyncio
import logging
import os

from .service import Service


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="blocktruth",
        description="Hive block-truth sync service",
    )
    parser.add_argument(
        "--dsn", default="dbname=blocktruth",
        help="PostgreSQL DSN for the truth database (default: %(default)s)",
    )
    parser.add_argument(
        "--start-block", type=int, default=None,
        help="first block to sync on a fresh database "
             "(default: head minus --from-blocks-ago)",
    )
    parser.add_argument(
        "--from-blocks-ago", type=int, default=1000,
        help="fresh-start distance behind head when --start-block is not "
             "given (default: %(default)s)",
    )
    parser.add_argument(
        "--no-virtual-ops", action="store_true",
        help="skip virtual-op fetching (faster; only if no app needs them)",
    )
    parser.add_argument(
        "--source", choices=["public", "local", "haf"], default="public",
        help="block source for both phases: 'public' = health-aware pool of "
             "community API nodes, 'local' = a trusted hived JSON-RPC endpoint, "
             "'haf' = read a local HAF node's Postgres directly (needs --haf-dsn) "
             "(default: %(default)s)",
    )
    parser.add_argument(
        "--backfill-source", choices=["public", "local", "haf"], default=None,
        help="override --source for the backfill phase only "
             "(e.g. backfill from a local hived, then follow public nodes)",
    )
    parser.add_argument(
        "--live-source", choices=["public", "local", "haf"], default=None,
        help="override --source for the live-follow phase only",
    )
    parser.add_argument(
        "--local-endpoint", default="http://127.0.0.1:8090",
        help="hived JSON-RPC endpoint for the 'local' source "
             "(default: %(default)s)",
    )
    parser.add_argument(
        "--haf-dsn", default=os.environ.get("HAF_DSN"),
        help="Postgres DSN of the local HAF node for the 'haf' source "
             "(e.g. 'host=127.0.0.1 dbname=haf_block_log user=... password=...'; "
             "defaults to the HAF_DSN env var)",
    )
    parser.add_argument(
        "--backfill-workers", type=int, default=1,
        help="parallel backfill processes over disjoint block ranges "
             "(default: %(default)s). >1 uses multiple cores for the "
             "CPU-bound parse/match; ignored when a follow-matcher is "
             "registered (needs single-worker global watch state).",
    )
    parser.add_argument(
        "--log-level", default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    service = Service(
        args.dsn,
        start_block=args.start_block,
        from_blocks_ago=args.from_blocks_ago,
        fetch_virtual_ops=not args.no_virtual_ops,
        backfill_source=args.backfill_source or args.source,
        live_source=args.live_source or args.source,
        local_endpoint=args.local_endpoint,
        haf_dsn=args.haf_dsn,
        backfill_workers=args.backfill_workers,
        log_level=args.log_level,
    )

    async def run() -> None:
        service.install_signal_handlers()
        await service.run()

    asyncio.run(run())


if __name__ == "__main__":
    main()
