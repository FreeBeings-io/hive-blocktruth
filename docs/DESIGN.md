# blocktruth — Design

A Hive blockchain block-data source service. Syncs chain activity from a start
block, filters it through an app registry, and stores it in PostgreSQL as
immutable "block truth" that dApps consume to build their own derived databases.

Status: implemented and live-tested (see Build order, end of doc). This is
the engineering design narrative describing how the service is built; the
README states the consumer-facing guarantees.

## Goals & constraints

- Power multiple Hive dApps from a single canonical data source.
- Run on small/cheap infrastructure — explicitly **not** running HAF or hived
  for now (no budget for 4TB-NVMe-class servers). May migrate to HAF later, so
  semantics and schema deliberately mirror HAF where practical.
- Near-real-time: target ~1s behind block production at the tip.
- Stack: Python (custom, no framework), PostgreSQL, public Hive API nodes.

## Research findings (verified live, 2026-06-10)

- Head block ~107.16M; 3-second block interval. Since HF26's One-Block
  Irreversibility (OBI), LIB usually equals the head block (observed live) —
  the ~15–20 block (~45–60s) lag is the worst case when OBI consensus is
  slow, not the norm. Irreversible-only consumers therefore get ~1s latency
  most of the time; the fork buffer handles the rare slow-LIB windows.
- All nodes speak JSON-RPC 2.0 over HTTPS POST. **Requests must include an
  `id` field** — omitting it returns
  `"data did not match any variant of untagged enum APICall"`.
- Key methods:
  - `block_api.get_block_range` — up to **1000 blocks/request** (~3.4s,
    ~11.6MB on api.deathwing.me). Bulk-sync workhorse.
  - `account_history_api.enum_virtual_ops` — virtual ops by block range,
    cursor-paginated (`next_block_range_begin` / `next_operation_begin`).
  - `account_history_api.get_ops_in_block` — real + virtual ops, single block.
  - `condenser_api.get_dynamic_global_properties` — head + LIB heartbeat.
- Two op categories, both needed:
  1. **Signed ops** inside `block.transactions[].operations[]` (`transfer`,
     `comment`, `vote`, `custom_json`, ...). Volume dominated by `custom_json`
     (the dApp layer — Splinterlands, Hive-Engine, podping...).
  2. **Virtual ops** — chain-computed consequences (`producer_reward`,
     `author_reward`, `effective_comment_vote`, `fill_order`, ...). Not in
     blocks; must be fetched separately.
- Amount formats differ by API: legacy strings (`"1.000 HIVE"`) vs NAI objects
  (`{"nai":"@@000000021","amount":"1000","precision":3}`). Canonical form: NAI.
- Node pool health check (2026-06-10): healthy — api.deathwing.me (fastest,
  ~0.3s), api.hive.blog, api.openhive.network, rpc.mahdiyari.info,
  techcoderx.com, api.c0ff33a.uk. Dead/timeout that day — anyx.io,
  hive-api.arcange.eu, hive-api.3speak.tv, hived.emre.sh. Pool membership is
  volatile → health-aware routing required, not naive round-robin. Not all
  nodes run all plugins (`account_history_api` especially).
- Full-history estimate for reference: ~107k range-requests, ~1.2TB raw JSON —
  out of scope; we sync filtered ops from a start block instead.

## HAF: an optional source, not a requirement

HAF (hived `sql_serializer` plugin → Postgres push, automatic fork-undo) is the
official version of exactly this service. A full HAF API node wants 32GB+ RAM
and 4TB NVMe; a filtered HAF node (`psql-track-operations`,
`psql-track-body-operations`, `psql-lite-mode`, ...) can run with a ~5–50GB
database but still needs hived (~500GB block_log unless pruned, ~25–30GB
shared_memory). The whole point of blocktruth is to run **without** requiring
that — the public pool and a minimal local hived cover the no-HAF operator.

Operators who *do* run HAF can read straight from it: `--source haf` (see
`haf.py`) answers the fetcher from HAF's `hive.*_view` instead of JSON-RPC. It's
a drop-in source — the parser, op-id encoding, verification, and truth schema
are unchanged, and the acceptance test enforces byte-identical output across all
sources. This is cheap by design: truth tables are shaped like HAF's
`hive.blocks/transactions/operations` and the consumer protocol never changes,
so switching a deployment to HAF is a config flag, not a rewrite.

HAF latency comparison: HAF sees blocks within tens of ms (push). This service
polls: node p2p delay + polling interval + HTTP RTT ≈ **0.5–1.5s behind the
network** — acceptable vs the 3s block interval.

## Architecture

```
Hive public nodes (health-aware round-robin + tip-racing)
        │  fetch
        ▼
┌─ SYNC SERVICE (Python) ─────────────────────┐
│  backfill worker · live-tip follower        │
│  fork buffer (~20 reversible blocks)        │
│  registry-driven op filter                  │
└──────────────┬───────────────────────────────┘
               ▼ writes
   CORE DB — "block truth" (PostgreSQL)
   blocks · transactions · operations(JSONB) · app registry
               │ remote read-only access (HAF-style)
               ▼
   dApp consumers — each owns a cursor, reads new matched ops,
   populates its OWN derived DB in its own shape → serves its APIs
```

## App registry

Each dApp registers with matchers that select the ops it needs:

```sql
apps(app_id, name, start_block, created_at)
app_matchers(
  matcher_id, app_id,
  op_type        text,      -- 'custom_json', 'comment', 'transfer', ...
  json_path      text,      -- e.g. '$.id' for custom_json, '$.json_metadata.app' for posts
  match_value    text,      -- exact value, e.g. 'mydapp_v1'
  match_regex    text,      -- e.g. transfer memos: '^mydapp:'
  effective_from_block bigint,  -- defaults to the app's start_block
  retired_at_block     bigint,  -- NULL while active
  conditions     jsonb      -- extra ANDed tests: [{"path","value"?,"regex"?}, ...]
)
```

A matcher may carry **multiple conditions** that are **ANDed**: the legacy
`json_path`/`match_value`/`match_regex` triple (if set) plus every entry of
`conditions` (each a `{path, value?, regex?}`; no value/regex = presence test)
must all hold. This lets one matcher require, say, `id == mydapp_v1` **and**
`json.action == bet` on the same op, instead of needing the op to match via a
separate broader matcher.

Matchers are versioned by block, not by an `active` flag: a matcher applies
from `max(app.start_block, effective_from_block)` (the floor is enforced at
load time) until `retired_at_block`. This makes "which ops did this app
see?" deterministic — a replay of any range produces exactly the same
matches as the live pass did. The registration default is the app's own
start_block: a new matcher is expected to cover the app's whole declared
range, and `backfill_app` is the mechanism that applies it retroactively.
Pass an explicit later block for matchers that must not rewrite history.

Matching conventions:
- **custom_json** → match the `id` field (Hive ecosystem convention).
- **posts/comments** → match `json_metadata.app` or a tag.
- **transfers** → regex on `memo` (dApp payment flows embed an app prefix).

**Follow matchers (comment-tree capture).** A matcher with `follow=true`
seeds a per-app watch set of `(author, permlink)` keys (table `app_watch`,
module `watch.py`). Comment ops additionally match when their *own* identity
is watched (catches edits — including metadata-removal edits a stateless
filter never sees — and deletes) or their *parent* is watched (replies; the
match extends the set, so trees self-extend in chain order, same-block
children included). The watch set is a pure function of the op stream —
replays rebuild it identically. Accepted edge: a post that only gains its
seed-matching payload via a later edit is watched from that edit on (dApps
control their own posting format, so seeds match from creation in practice).
This is how an app captures native-comment trees under its posts without
ingesting Hive's full comment firehose.

Sync service keeps active matchers in memory; reloads on Postgres
`LISTEN/NOTIFY` when the registry changes. An op matching any app is stored
once, tagged with an `app_ids smallint[]` array column on `operations` (GIN
indexed) — no duplication across apps, no join table to write/partition, and
"ops for app X past cursor" is a single index scan. (A separate
`operation_app_matches` join table was considered and rejected: it costs an
extra row write per matching app per op, and matcher churn is already handled
by block-versioned matchers.)

Retention policy:
- Store **all block headers** regardless of matching.
- "Always keep" op list is **empty by default** — blocktruth keeps only what
  registered apps match, so the truth DB is sized to its consumers, not the
  whole chain. Operators opt a baseline back in via `BLOCKTRUTH_ALWAYS_KEEP`
  (comma-separated op types, e.g. `transfer_operation,account_create_operation`)
  when they want cheap local re-matching of future apps, or to keep
  `accounts.refresh_from_ops` fed from creation ops.
- Everything else unmatched is dropped — this is what keeps storage small.
- Registering a new app later ⇒ **per-app backfill replay**, in two phases:
  1. **Re-match locally**: run the new app's matchers against ops already
     stored (always-keep list + other apps' matches) — fast and free, just
     updates `app_ids`. Often sufficient (e.g. an app consuming transfers when
     transfers are always-keep).
  2. **Refetch** only the ranges/op-types we never stored (e.g. a new
     custom_json id — unmatched custom_json was dropped).
  Backfill jobs are first-class in the sync worker, not a special case.

## Core DB schema (block truth)

```sql
blocks(num PK, block_id, previous, timestamp, witness, irreversible bool)
transactions(block_num, trx_in_block, trx_id, expiration,
             PRIMARY KEY (block_num, trx_in_block))   -- index on trx_id, NOT a PK:
                                                      -- early Steem-era history contains
                                                      -- duplicate trx_ids
operations(op_id bigint PK,        -- deterministic encoded id, see below
           block_num, trx_in_block,         -- 0xFFFFFFFF = virtual op
           op_in_trx, op_type, body JSONB, ts,
           app_ids smallint[])              -- which registered apps matched (GIN index)
sync_state(name, last_block, last_irreversible)     -- service checkpoints
```

- **Encoded op_id, not a serial**: pack `(block_num, position_in_block,
  op_type_id)` into a bigint, HAF-style (e.g.
  `block_num << 32 | position << 8 | type_id`). The same op always gets the
  same id, so inserts are idempotent (`ON CONFLICT DO NOTHING`), fork
  delete + re-insert and backfill replays never reassign ids, and ids sort in
  chain order. Virtual ops use `trx_in_block = 0xFFFFFFFF` (the chain's own
  convention), which sorts them after the block's transactions.
- `body` JSONB + GIN index → ad-hoc queries without schema churn.
- Reversible rows live in the same tables flagged `irreversible = false`;
  promotion on LIB advance is a flag flip; micro-fork = delete + re-insert.
- Partition `operations` by block range (~1M blocks/partition) from day one.

## Fork handling (HAF-equivalent semantics, cheap)

1. Reversible blocks (head back to LIB, ~20) ingested immediately, flagged.
2. On each new block, compare its `previous` block_id with stored head; a
   mismatch = micro-fork → discard orphaned block(s), refetch canonical chain.
   Hive micro-forks are rare and shallow (1–2 blocks).
3. When LIB advances, promote affected blocks/ops to irreversible. At
   promotion the blocks' virtual ops are fetched (`enum_virtual_ops`, the
   heaviest, account_history-gated pool call) **only when a registered matcher
   targets a virtual op type** — otherwise every vop would be dropped by the
   matcher, so the fetch is skipped and blocks promote straight to LIB. The
   registry hot-reload re-enables it the moment a virtual-op matcher registers.
4. Consumers choose: irreversible-only (simple, ~1min lag) or reversible
   (~1s latency, must handle `fork_detected(from_block)` rollback
   notifications).

## dApp consumption protocol

Core DB is append-only truth; each app maintains its own derived DB (its own
shape, serving its own APIs). A shared Python consumer library implements:

1. `SELECT ... FROM operations WHERE app_ids @> ARRAY[X] AND op_id > cursor
   ORDER BY op_id` — the encoded op_id gives a total chain order, so the
   cursor is a single bigint; consumers can commit mid-block safely.
2. Transform into the app's derived schema.
3. Cursor lives in the **app's own DB** so processing + cursor-advance commit
   atomically in one local transaction.
4. Low latency: `LISTEN block_applied` on the core DB (sync service NOTIFYs
   after each block commit) instead of polling. NOTIFY payload is the
   block_num only; consumers treat it as a **hint** — NOTIFY has no delivery
   guarantee across reconnects, so the library always reconciles from its
   cursor on (re)connect.

Apps connect remotely with a read-only role scoped to public truth tables,
with a `statement_timeout` set on the role so a bad consumer query can't
stall truth writes. Note on pooling: LISTEN requires session-mode
connections — consumers use a dedicated session-mode pool (or direct
connections), not pgbouncer transaction pooling.

Open question: derived DBs on the same Postgres cluster (cheapest; separate
database per app) vs separate servers (isolation). Decision: start with one
cluster, one database per app; consumer library takes a connection string so
moving an app out later is config-only.

## Sync service internals

- **HTTP**: `aiohttp` or `httpx` + `asyncio`. No heavyweight Hive lib (beem is
  large/sync/semi-maintained — reference only). Raw JSON-RPC is all we need.
- **Postgres**: `psycopg` v3 (async); `COPY` for backfill bulk inserts.
- **Node pool manager**: health score = latency EWMA + head-block freshness;
  periodic re-probe of full known-node list; weighted round-robin for
  backfill; race 2–3 nodes and take first response at the tip. Track per-node
  plugin availability.
- **Backfill worker**: `get_block_range` (1000/batch) + `enum_virtual_ops` per
  range → matchers → bulk insert. Parallel ranges across nodes, throttled
  (free community infrastructure — be polite).
- **Chain-integrity verification** (backfill, not just the tip): each batch's
  first block must link (`previous`) to the prior batch's last block_id, and
  within-batch links must hold — checked before bulk insert. This catches a
  misbehaving or lagging public node serving bad data, the failure mode
  round-robin increases exposure to. Record which node served each batch so a
  poisoned range is traceable.
- **Monitoring**: expose three numbers from day one (a `status` table is
  enough): network head vs our last synced block (lag), network LIB vs our
  last promoted block, and per-node health scores.
- **Live follower**: predictive polling on the 3s cadence (start ~200ms before
  expected block), fork buffer, LIB promotion.
- **Virtual ops**: flow through the same matcher pipeline, `trx_id = NULL`.
  Needed per-app (e.g. payout tracking wants `author_reward`,
  `comment_payout_update`).

## Account handling (planned — details TBD when we get to it)

dApps will need a valid account list and account properties. Plan:

- **Account-name sync**: a complete, valid registry of all Hive accounts.
  Originally planned as a names-only scan from block 1; superseded by a
  cheaper equivalent (verified live 2026-06-11):
  `condenser_api.lookup_accounts` paginates the ENTIRE current account set
  (2.61M names, 1000/page, ~2.6k calls ≈ 90 min single-node) and inherently
  includes genesis and PoW-era mined accounts — no block scan needed. The
  pagination lowerbound is checkpointed, so the sync is resumable.
  Freshness after the bulk sync comes from block truth: creation ops
  (`account_create`, `account_create_with_delegation`,
  `create_claimed_account`) are in the always-keep set, and
  `refresh_from_ops()` folds new names in (pow-created accounts are extinct
  on modern Hive). Account names are max 16 chars — nodes reject longer
  lookups with an RpcError, treated as "no such account".
- **Properties on demand**: account properties (keys, balances, metadata) are
  NOT bulk-synced. They are fetched live from Hive APIs
  (`database_api.find_accounts`) and cached when:
  - an account interacts with a registered app (op matched → ensure we have
    its properties), and/or
  - an app requests data about the account (fetch-on-read).
  Which trigger (or both), cache invalidation, and staleness rules are open
  questions — decide when we build it.

## Build order

1. Node pool manager + fetcher ✅
2. Core schema + backfill from start block with hardcoded matchers ✅
3. Live follower with fork buffer + LIB promotion ✅
4. Registry + dynamic matcher loading + per-app backfill ✅
5. Consumer library + first dApp's derived pipeline ✅
6. Account handling (bulk name sync + on-demand properties; see above) ✅

All six steps plus the service runner (`python -m blocktruth`) and a
hardening pass (code review fixes, server-side read-only role, pool retry)
are implemented and live-tested. See docs/DEPLOY.md for production setup.

## References

- HAF: https://gitlab.syncad.com/hive/haf (mirror: https://github.com/openhive-network/haf)
- HAF API node deployment: https://github.com/openhive-network/haf_api_node
- HAfAH: https://gitlab.syncad.com/hive/hafah
- Developer portal: https://developers.hive.io/
- Node health benchmarks: https://beacon.peakd.com
- BlockTrades HAF filtering benchmarks:
  https://hive.blog/hive-139531/@blocktrades/4th-update-of-2023-putting-haf-apps-through-their-paces
- Lite hived nodes:
  https://hive.blog/hive-139531/@blocktrades/7hf8ex-5th-update-of-2024-lite-hived-nodes-2nd-layer-plans-and-lots-more
