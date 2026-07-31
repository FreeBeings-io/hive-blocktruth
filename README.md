# hive-blocktruth

A lightweight, HAF-compatible Hive block-data service that any dApp operator
can run on small infrastructure. Syncs chain activity from a configured start
block, filters it through a per-app matcher registry, and stores it in
PostgreSQL as immutable, replay-deterministic block truth that dApps consume
to build their own derived databases.

See [docs/DESIGN.md](docs/DESIGN.md) for the architecture and
[docs/DEPLOY.md](docs/DEPLOY.md) for running it in production.

## Status

Pre-release. All core components are implemented and live-tested against
mainnet:

| Component | Module |
|---|---|
| Health-aware node pool (failover, tip racing, retry) | `nodepool.py`, `rpc.py` |
| Block/virtual-op fetching with chain verification | `fetcher.py` |
| Deterministic op ids (single-bigint consumer cursors) | `opid.py` |
| Matcher engine (op type + JSON path + value/regex) | `matchers.py` |
| Backfill worker (parallel, resumable, idempotent) | `backfill.py` |
| Live-tip follower (~1s latency, fork buffer, LIB promotion) | `follower.py` |
| App registry + two-phase per-app backfill | `registry.py` |
| Consumer library for dApps | `consumer.py` |
| Account name registry + on-demand properties | `accounts.py` |
| Service runner | `service.py`, `__main__.py` |
| Block sources: public pool · local hived · local HAF Postgres | `sources.py`, `haf.py` |

Three interchangeable block sources, selectable per phase: the **public node
pool** (health-aware rotation over community API nodes, polite by design), a
**local hived node** (`--source local`) for fast, unmetered backfill over
JSON-RPC — a minimal hived started on an existing block_log is enough — and a
**local HAF node** (`--source haf`), reading blocks and virtual ops straight
from HAF's Postgres (no HTTP, no pagination) when the operator already runs
one. Truth tables are byte-identical regardless of which source served the
blocks, enforced by the acceptance test in CI (`tests/test_acceptance.py`);
see `docs/DEPLOY.md` for each source's setup.

## Quick start

```bash
python -m venv .venv && .venv/bin/pip install -e '.[dev]'

# needs a local PostgreSQL; creates/uses database from --dsn
.venv/bin/python -m blocktruth --dsn dbname=blocktruth --from-blocks-ago 1000

# deep backfill from your own hived, then follow public nodes live
.venv/bin/python -m blocktruth --dsn dbname=blocktruth \
    --start-block 41967403 \
    --backfill-source local --local-endpoint http://127.0.0.1:8090 \
    --live-source public
```

Deployment config lives in an env file (`config.example` at the repo root)
consumed by the Docker entrypoint or a systemd `EnvironmentFile=`.

Register an app and give it matchers (see `scripts/registry_demo.py`):

```python
from blocktruth import registry
app_id = await registry.register_app(conn, "my-dapp", start_block)
await registry.add_matcher(conn, app_id, "custom_json_operation",
                           json_path="id", match_value="mydapp_v1")
```

Consume from a dApp (see `scripts/consumer_demo.py`):

```python
from blocktruth.consumer import Consumer
consumer = Consumer(TRUTH_DSN, APP_DSN, "my-dapp")
await consumer.connect()
await consumer.run(handler)   # handler(ops, app_conn) — atomic with cursor
```

## Data scope & disclosure

This service stores **public blockchain data** and is append-only by design:
truth tables are immutable and not subject to erasure. Operators indexing
account activity should disclose this to their users (e.g. in GDPR-oriented
privacy notices).

## Development

```bash
.venv/bin/python -m pytest tests/        # unit tests
.venv/bin/python scripts/smoke.py        # live node-pool smoke test
.venv/bin/python scripts/registry_demo.py  # end-to-end registry + backfill
```

All `scripts/*.py` are one-shot: they run against real public nodes,
print results, and exit.

## License

MIT — see [LICENSE](LICENSE).
