import os

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://engine_user:engine_password@localhost:5432/reservation_db"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
HOLD_TTL_SECONDS = int(os.getenv("HOLD_TTL_SECONDS", "600"))  # 10 minutes
RECONCILIATION_INTERVAL_SECONDS = int(os.getenv("RECONCILIATION_INTERVAL_SECONDS", "30"))

# Connection pool sizes. Defaults match local development; lower them on small hosted databases.
DB_POOL_MIN = int(os.getenv("DB_POOL_MIN", "10"))
DB_POOL_MAX = int(os.getenv("DB_POOL_MAX", "50"))
REDIS_MAX_CONNECTIONS = int(os.getenv("REDIS_MAX_CONNECTIONS", "100"))

# Public demo mode: enables POST /api/demo/reset and resets the demo event at startup.
# NEVER enable this on a database that holds real data.
DEMO_MODE = os.getenv("DEMO_MODE", "0") == "1"
DEMO_SEATS = int(os.getenv("DEMO_SEATS", "20"))
DEMO_EVENT_ID = os.getenv("DEMO_EVENT_ID", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
