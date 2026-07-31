# Changelog

All notable changes to **hive-blocktruth** are recorded here. Format follows
[Keep a Changelog](https://keepachangelog.com); this project uses
[SemVer](https://semver.org).

## [Unreleased]

## [0.2.0] - 2026-07-22

### Added
- **`haf` block source — read a local HAF node's Postgres directly.** A new
  drop-in source (`--source haf --haf-dsn …`, or the `HAF_DSN` env var) answers
  the fetcher from HAF's `hive.*_view` instead of JSON-RPC — no HTTP, no
  pagination round-trips, no politeness throttle — for operators who already run
  HAF. The parser, op-id encoding, chain verification, and truth schema are all
  unchanged, so it's a pure drop-in; the acceptance test enforces byte-identical
  truth across public / local / HAF. Selectable per phase (e.g. deep-backfill
  from HAF, live-follow the public pool). See `haf.py` and `docs/DEPLOY.md`.

## [0.1.2] - 2026-07-17

### Fixed
- A JSON-RPC error whose message indicates a node-side transient condition
  (e.g. "Request Timeout") is now reclassified as a transport failure and
  fails over to the next node, instead of crashing the whole service.
  Observed live 2026-07-17: one node answering HTTP 200 with an internal
  "Request Timeout" error crashed the backfill process every few minutes;
  each crash was checkpoint-safe (no data lost, `--restart unless-stopped`
  resumed it), but the process churn was unnecessary. Genuine application
  errors (bad params, unknown method) are unaffected and still surface
  immediately without wasting pool capacity on a retry.

## [0.1.1] - 2026-07-17

### Fixed
- `fetch_block_range` retries when a public node answers with a null
  result (observed live: a healthy-probing node consistently returned
  `result=None` for `block_api.get_block_range`), rotating to another
  node instead of crashing the caller; persistent nulls raise the
  pool's transport error.

### Added
- **Per-node rate-limit learning (AIMD).** A 429 is now its own signal:
  the node rests for its personal backoff, which doubles per 429 (30s
  floor, 10min cap) and decays on success — the pool learns each node's
  tolerance instead of re-tripping the same limiter. Resting nodes take
  no traffic but are not marked unhealthy.
- **Adaptive backfill concurrency.** `PublicNodePool.parallel_fetches` is
  now ~2/3 of the currently-healthy nodes (clamped 2..8), re-read every
  window — a large healthy pool works harder, a shrinking one
  self-throttles.
- Default node pool expanded with four beacon-verified public nodes.

### Added
- **`BlockSource` split: public pool + local hived.** The existing
  health-aware community-node pool is now `PublicNodePool` (behavior
  unchanged; `NodePool` remains as an alias), joined by `LocalHived`
  (`sources.py`) — a single trusted hived endpoint with no rotation, no
  politeness throttle, and double the backfill concurrency. Sources are
  per-phase config (`--source`, `--backfill-source`, `--live-source`,
  `--local-endpoint`); mixed operation (backfill local, follow public) is
  the intended deep-backfill setup. Chain-linkage verification stays on for
  both sources.
- **Acceptance test (spec §5):** the same block range imported via
  `LocalHived` and via `PublicNodePool` must produce byte-identical truth
  tables (`tests/test_acceptance.py`, in CI against PostgreSQL; enable
  locally with `BLOCKTRUTH_TEST_DSN`).
- **Array-aware matcher paths.** A dot path that crosses a JSON array now
  fans out over its elements (any element may satisfy the condition).
  Hive Engine batches multiple actions into one `custom_json` as an array
  (~20% of `ssc-mainnet-hive` payloads measured live), so
  `json.contractName` conditions now see every action instead of silently
  missing batched ones. Numeric keys still index; all conditions on a
  matcher remain ANDed.
- GitHub Actions CI (unit + acceptance tests, Python 3.11/3.12).
- `config.example`: deployment env-file documenting source selection, sync
  window, retention, and app-registration examples.
- Deploy guide: block-source section with the minimal-hived block-server
  recipe (serve a backfill from an existing block_log, then retire the node).

- Initial public codebase: health-aware public-node pool, chain-verified
  block/virtual-op
  fetching, deterministic op ids, matcher engine, resumable backfill,
  live-tip follower with fork buffer and LIB promotion, app registry with
  two-phase per-app backfill, consumer library, account registry, and
  service runner.
