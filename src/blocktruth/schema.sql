-- blocktruth core schema: block truth + app registry (see docs/DESIGN.md)

CREATE TABLE IF NOT EXISTS blocks (
    num          bigint PRIMARY KEY,
    block_id     text NOT NULL,
    previous     text NOT NULL,
    ts           timestamptz NOT NULL,
    witness      text NOT NULL,
    irreversible boolean NOT NULL DEFAULT false,
    -- total signed ops in the block (kept or not): the position base for
    -- virtual ops, so op_ids stay stable when vops are ingested later
    ops_count    integer NOT NULL DEFAULT 0
);

-- trx_id is indexed but NOT the PK: early Steem-era history contains
-- duplicate transaction ids.
CREATE TABLE IF NOT EXISTS transactions (
    block_num    bigint NOT NULL,
    trx_in_block integer NOT NULL,
    trx_id       text NOT NULL,
    expiration   timestamptz,
    PRIMARY KEY (block_num, trx_in_block)
);
CREATE INDEX IF NOT EXISTS transactions_trx_id_idx ON transactions (trx_id);

-- Stable mapping of operation type name -> small id used in encoded op_ids.
-- Rows are inserted on first encounter and never change.
CREATE TABLE IF NOT EXISTS op_types (
    type_id  smallint PRIMARY KEY,
    name     text NOT NULL UNIQUE
);

-- op_id is deterministic: block_num << 32 | position_in_block << 8 | type_id.
-- Partitioned by block range (~1M blocks per partition).
CREATE TABLE IF NOT EXISTS operations (
    op_id        bigint NOT NULL,
    block_num    bigint NOT NULL,
    trx_in_block bigint NOT NULL,    -- 4294967295 = virtual op (exceeds int4)
    op_in_trx    integer NOT NULL,
    op_type_id   smallint NOT NULL,
    body         jsonb NOT NULL,
    ts           timestamptz NOT NULL,
    app_ids      smallint[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (op_id, block_num)
) PARTITION BY RANGE (block_num);

CREATE INDEX IF NOT EXISTS operations_app_ids_idx ON operations USING gin (app_ids);
CREATE INDEX IF NOT EXISTS operations_type_block_idx ON operations (op_type_id, block_num);
CREATE INDEX IF NOT EXISTS operations_body_idx ON operations USING gin (body jsonb_path_ops);

-- App registry (populated by step 4; schema here so consumers can build now)
CREATE TABLE IF NOT EXISTS apps (
    app_id      smallint PRIMARY KEY,
    name        text NOT NULL UNIQUE,
    start_block bigint NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS app_matchers (
    matcher_id           serial PRIMARY KEY,
    app_id               smallint NOT NULL REFERENCES apps,
    op_type              text NOT NULL,
    json_path            text,        -- legacy single condition: dot path, e.g. 'id'
    match_value          text,        -- exact match against the resolved path
    match_regex          text,        -- regex match against the resolved path
    effective_from_block bigint NOT NULL,
    retired_at_block     bigint,
    -- follow=true: ops matched by this matcher seed the app's watch set
    -- (author/permlink); comment ops whose own or parent identity is watched
    -- also match, and replies extend the set — capturing whole comment trees
    follow               boolean NOT NULL DEFAULT false,
    -- extra ANDed conditions: jsonb array of {"path","value"?,"regex"?}. The
    -- legacy json_path/match_value/match_regex above (if set) is ANDed with these.
    conditions           jsonb
);
ALTER TABLE app_matchers ADD COLUMN IF NOT EXISTS follow boolean NOT NULL DEFAULT false;
ALTER TABLE app_matchers ADD COLUMN IF NOT EXISTS conditions jsonb;

-- Watch set for follow matchers. Derived purely from the op stream in chain
-- order (replayable); persisted so restarts don't lose tree tracking.
CREATE TABLE IF NOT EXISTS app_watch (
    app_id    smallint NOT NULL REFERENCES apps,
    author    text NOT NULL,
    permlink  text NOT NULL,
    PRIMARY KEY (app_id, author, permlink)
);

-- Account registry: complete name list (bulk-synced via lookup_accounts,
-- kept current from always-keep creation ops), properties cached on demand.
CREATE TABLE IF NOT EXISTS accounts (
    name                  text PRIMARY KEY,
    first_seen_block      bigint,        -- NULL for bulk-synced names
    properties            jsonb,         -- NULL until first on-demand fetch
    properties_fetched_at timestamptz
);

-- Service checkpoints and monitoring (the three numbers from DESIGN.md)
CREATE TABLE IF NOT EXISTS sync_state (
    name              text PRIMARY KEY,
    last_block        bigint NOT NULL DEFAULT 0,
    last_block_id     text,
    last_irreversible bigint NOT NULL DEFAULT 0,
    updated_at        timestamptz NOT NULL DEFAULT now()
);
