"""Static configuration defaults."""

# Known public Hive API nodes. The pool manager probes these and routes only
# to healthy ones; membership here is a starting list, not a guarantee.
# Health cross-checked against beacon.peakd.com 2026-07-03.
DEFAULT_NODES = [
    "https://api.deathwing.me",      # fastest in testing
    "https://api.hive.blog",         # strictest rate limiter under load
    "https://api.openhive.network",
    "https://rpc.mahdiyari.info",
    "https://techcoderx.com",
    "https://api.c0ff33a.uk",
    "https://hapi.ecency.com",       # verified 2026-07-03 (beacon 100)
    "https://api.syncad.com",        # verified 2026-07-03 (beacon 100)
    "https://hive.atexoras.com:2096",  # verified 2026-07-03 (beacon 100)
    "https://hiveapi.actifit.io",    # verified 2026-07-03 (beacon 100)
    "https://hive.roelandp.nl",      # degraded 2026-07-03 (beacon 31); probing decides
    "https://anyx.io",               # timed out 2026-06-10; keep probing
    "https://hive-api.arcange.eu",   # timed out 2026-06-10; keep probing
    "https://hive-api.3speak.tv",    # dead (beacon 0); keep probing
    "https://hived.emre.sh",         # timed out 2026-06-10; keep probing
]

# Hive chain constants
BLOCK_INTERVAL_SECONDS = 3
MAX_BLOCK_RANGE = 1000  # block_api.get_block_range hard limit

# Pool tuning
PROBE_INTERVAL_SECONDS = 60       # full re-probe of all known nodes
REQUEST_TIMEOUT_SECONDS = 15
TIP_RACE_TIMEOUT_SECONDS = 5
LATENCY_EWMA_ALPHA = 0.3          # weight of newest sample
MAX_ACCEPTABLE_HEAD_LAG = 6       # blocks behind consensus head -> unhealthy
FAILURE_COOLDOWN_SECONDS = 30     # sit out after a hard failure
POOL_RETRY_ROUNDS = 4             # full-pool retry rounds before giving up
POOL_RETRY_BACKOFF = 2.0          # seconds; doubles per round (2, 4, 8)

# Per-node rate-limit learning (AIMD): a 429 puts the node on its personal
# backoff and doubles it; successes decay it back toward the floor. Strict
# nodes settle into long rest periods on their own; generous nodes carry more.
RATE_LIMIT_BACKOFF_FLOOR = 30.0   # seconds; first 429 sits out this long
RATE_LIMIT_BACKOFF_CAP = 600.0    # never rest a node longer than this
RATE_LIMIT_DECAY = 0.95           # per-success multiplier back toward floor

# Backfill concurrency adapts to pool health: ~2/3 of healthy nodes,
# clamped to [PARALLEL_FETCHES_MIN, PARALLEL_FETCHES_MAX].
PARALLEL_FETCHES_MIN = 2
PARALLEL_FETCHES_MAX = 8
