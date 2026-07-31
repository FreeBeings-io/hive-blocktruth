# Deploying blocktruth

Target: a small VPS (2+ cores, 4GB+ RAM) with PostgreSQL 15+. Disk grows with
your matchers — a filtered workload measured ~5–15MB per 1000 blocks
(~150–450MB/month); provision accordingly and monitor.

## 1. Database

```bash
sudo -u postgres createdb blocktruth
psql -d blocktruth -f scripts/setup_roles.sql   # read-only consumer role
```

Create one login role per consumer app:

```sql
CREATE ROLE myapp_reader LOGIN PASSWORD '...' IN ROLE blocktruth_reader;
```

`blocktruth_reader` is SELECT-only with `statement_timeout = 30s` and
read-only transactions — a misbehaving app cannot write truth or stall the
sync service.

The sync service itself needs a read-write role (or the database owner).

## 2. Service

Install:

```bash
python3.11 -m venv /opt/blocktruth/venv
/opt/blocktruth/venv/bin/pip install -e /opt/blocktruth/src
```

`/etc/systemd/system/blocktruth.service`:

```ini
[Unit]
Description=blocktruth Hive sync service
After=network-online.target postgresql.service
Wants=network-online.target

[Service]
Type=simple
User=blocktruth
ExecStart=/opt/blocktruth/venv/bin/python -m blocktruth \
    --dsn "dbname=blocktruth user=blocktruth_rw" \
    --start-block <YOUR_START_BLOCK>
Restart=always
RestartSec=10
# graceful shutdown drains the in-flight fetch window: up to ~3 min when
# virtual ops are enabled. Do not lower this below 240.
TimeoutStopSec=240

[Install]
WantedBy=multi-user.target
```

Notes:
- `--start-block` only matters on first run; afterwards the checkpoint wins.
- `Restart=always` is safe: every write path is checkpointed and idempotent
  (verified by SIGKILL testing) — crash recovery is resume, not repair.
- The service logs a status line every 30s:
  `status: synced=... head=... lag=... promoted=... healthy_nodes=...`.
  Alert if `lag` grows or `healthy_nodes` drops to 0.
- Instead of inlining flags, you can keep them in an env file
  (`EnvironmentFile=/etc/blocktruth/config` + the flag mapping the Docker
  entrypoint uses) — see `config.example` at the repo root.

## 3. Block sources

Two sources, selectable per phase (`--source`, or `--backfill-source` /
`--live-source` to mix):

- **`public`** (default) — the health-aware community-node pool. Zero
  infrastructure, polite by design, slower for deep history.
- **`local`** — one trusted hived endpoint (`--local-endpoint`, default
  `http://127.0.0.1:8090`): no rotation, no politeness throttle, double the
  backfill concurrency. Chain-linkage verification stays on — "local" does
  not mean "assumed correct".

The intended mix for deep backfills: `--backfill-source local
--live-source public`. Truth tables are byte-identical whichever source
served the blocks (enforced by `tests/test_acceptance.py`).

### Minimal hived as a block server

You do not need a fully synced hived: a node started on an existing
`block_log` can serve the whole backfill. Recipe (verify plugin details
against your hived version on first deploy — record deviations here):

1. Obtain a `block_log` (+ `block_log.artifacts`): copy from an existing
   node, or download a trusted snapshot. With a split block log, keep all
   parts hived expects.
2. Minimal `config.ini`:

   ```ini
   plugin = webserver block_api
   # add these two ONLY if this node must also serve virtual ops
   # (heavier: requires account_history storage and a replay):
   #plugin = account_history_rocksdb account_history_api
   webserver-http-endpoint = 127.0.0.1:8090
   shared-file-size = 1G   # block_api reads the block_log, not state
   ```

3. Start hived and wait for `block_api` to answer:
   `curl -s localhost:8090 -d '{"jsonrpc":"2.0","method":"block_api.get_block","params":{"block_num":1},"id":1}'`
4. Run the backfill with `--backfill-source local`. A plain block server has
   no `account_history_api`, so either pass `--no-virtual-ops` (only safe if
   no app matches virtual op types) or leave virtual ops on and let them come
   from the node only if it runs the account_history plugins.
5. The hived can be stopped (and its disk reclaimed) once the backfill
   reaches LIB; the service continues on `--live-source public`.

## 4. First sync

Via public nodes, for a deep backfill (months of history), expect ~70–250
blocks/s depending on node weather — roughly 2–8 hours per million blocks,
virtual ops included. Via a local hived, throughput is bounded by the node
and your Postgres, not politeness — expect it to be several times faster.
The service backfills to LIB first, then switches to live following
automatically. Watch progress:

```bash
journalctl -u blocktruth -f
# or
psql -d blocktruth -c "SELECT * FROM sync_state ORDER BY name"
```

## 5. Account registry (optional, recommended)

One-time bulk sync of all ~2.6M account names (resumable, ~90 min):

```python
from blocktruth import accounts
await accounts.sync_account_names(pool, conn)
```

After that the service keeps names current automatically (it folds creation
ops in every 5 minutes). Account properties are fetched and cached on demand
via `accounts.get_account()`.

## 6. Registering apps

Use `registry.register_app` / `add_matcher` from any script or admin tool —
the running service hot-reloads matchers via LISTEN/NOTIFY, no restart
needed. For an app registered after sync started, run its historical
backfill once:

```python
await registry.backfill_app(pool=pool, conn=conn, app_id=app_id,
                            end_block=<current LIB>)
```

Phase 1 (re-matching already-stored ops) is local and fast; phase 2 refetches
from public nodes only when the app needs op types outside the always-keep
set.

## 7. Consumers

Apps connect with their reader role and the `Consumer` library
(`consumer.py`). Their cursor and derived tables live in their own database;
`Consumer.run()` follows truth with ~1s latency via LISTEN. Consumer
connections must be session-mode (LISTEN does not survive pgbouncer
transaction pooling).

## Using a HAF node (the `haf` source)

If you already run a HAF node, blocktruth can read blocks and virtual ops
straight from its Postgres instead of over JSON-RPC — no HTTP, no pagination,
no politeness throttle. It stays a thin adapter: same truth schema, same
consumer protocol, byte-identical output (the acceptance test enforces this),
so moving a deployment onto HAF is a flag, not a rewrite.

```bash
# read everything from HAF
python -m blocktruth --dsn "$BLOCKTRUTH_DSN" --source haf \
  --haf-dsn "host=127.0.0.1 dbname=haf_block_log user=blocktruth password=..."

# or mix: deep-backfill from HAF, live-follow the public pool
python -m blocktruth --dsn "$BLOCKTRUTH_DSN" \
  --backfill-source haf --live-source public \
  --haf-dsn "host=127.0.0.1 dbname=haf_block_log user=blocktruth password=..."
```

`--haf-dsn` (or the `HAF_DSN` env var) is a standard libpq DSN; a read-only role
is enough. The adapter targets the modern HAF layout (`hive.*_view` API views +
the `hafd` data schema). The one query most likely to vary by HAF version is the
irreversible-block boundary (`SQL_IRREVERSIBLE` in `haf.py`, `hafd.blocks`); if
startup errors with a missing relation, adjust that constant for your version.
Validate any HAF deployment with the acceptance test, which compares HAF output
against the public pool byte-for-byte.
