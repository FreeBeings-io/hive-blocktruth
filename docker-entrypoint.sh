#!/bin/sh
# blocktruth maps its config from CLI flags (it reads no env vars itself); this
# wrapper builds those flags from the container environment so the DSN — which
# carries the Postgres password — comes from the env/secret, never the image or
# the compose file.
set -eu

: "${BLOCKTRUTH_DSN:?set BLOCKTRUTH_DSN, e.g. 'host=172.17.0.1 dbname=blocktruth user=blocktruth_rw password=...'}"
set -- --dsn "$BLOCKTRUTH_DSN"

# Fresh-start window: an absolute START_BLOCK wins, else FROM_BLOCKS_AGO.
if [ -n "${START_BLOCK:-}" ]; then
  set -- "$@" --start-block "$START_BLOCK"
elif [ -n "${FROM_BLOCKS_AGO:-}" ]; then
  set -- "$@" --from-blocks-ago "$FROM_BLOCKS_AGO"
fi

# Block sources: SOURCE for both phases; per-phase overrides win.
if [ -n "${SOURCE:-}" ]; then
  set -- "$@" --source "$SOURCE"
fi
if [ -n "${BACKFILL_SOURCE:-}" ]; then
  set -- "$@" --backfill-source "$BACKFILL_SOURCE"
fi
if [ -n "${LIVE_SOURCE:-}" ]; then
  set -- "$@" --live-source "$LIVE_SOURCE"
fi
if [ -n "${LOCAL_ENDPOINT:-}" ]; then
  set -- "$@" --local-endpoint "$LOCAL_ENDPOINT"
fi

case "${NO_VIRTUAL_OPS:-}" in
  1 | true | TRUE | yes) set -- "$@" --no-virtual-ops ;;
esac

if [ -n "${BACKFILL_WORKERS:-}" ]; then
  set -- "$@" --backfill-workers "$BACKFILL_WORKERS"
fi

if [ -n "${LOG_LEVEL:-}" ]; then
  set -- "$@" --log-level "$LOG_LEVEL"
fi

exec python -m blocktruth "$@"
