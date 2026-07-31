-- Server-side enforcement of the consumer contract (DESIGN.md):
-- consumers get a read-only role with a statement timeout so a bad app
-- query can neither write truth nor stall the sync service.
--
-- Run against the truth database as a superuser:
--   psql -d blocktruth -f scripts/setup_roles.sql
--
-- Then create one LOGIN role per consumer app, e.g.:
--   CREATE ROLE witness_app_reader LOGIN PASSWORD '...' IN ROLE blocktruth_reader;

DO $$ BEGIN
    CREATE ROLE blocktruth_reader NOLOGIN;
EXCEPTION WHEN duplicate_object THEN
    RAISE NOTICE 'role blocktruth_reader already exists';
END $$;

GRANT USAGE ON SCHEMA public TO blocktruth_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO blocktruth_reader;
-- future tables (new operations partitions!) must be readable too
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT SELECT ON TABLES TO blocktruth_reader;

-- safety rails: reads only, bounded query time, bounded idle transactions
ALTER ROLE blocktruth_reader SET default_transaction_read_only = on;
ALTER ROLE blocktruth_reader SET statement_timeout = '30s';
ALTER ROLE blocktruth_reader SET idle_in_transaction_session_timeout = '60s';
