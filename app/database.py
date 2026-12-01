import logging
from pathlib import Path

import asyncpg
import redis.asyncio as aioredis

from app.config import (
    DATABASE_URL, REDIS_URL, DB_POOL_MIN, DB_POOL_MAX, REDIS_MAX_CONNECTIONS,
    DEMO_MODE, DEMO_SEATS, DEMO_EVENT_ID,
)

logger = logging.getLogger("uvicorn.error")

# init.sql sits in the repository root (one level above the app/ package).
SCHEMA_FILE = Path(__file__).resolve().parent.parent / "init.sql"


class AppState:
    db_pool: asyncpg.Pool = None
    redis_client: aioredis.Redis = None


state = AppState()


async def apply_schema_if_missing():
    """
    Managed databases do not run init.sql automatically (the Postgres Docker image does).
    If the events table is missing, apply init.sql once. An advisory lock keeps two
    instances that start at the same moment from applying it twice.
    """
    async with state.db_pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(727001)")
            exists = await conn.fetchval("SELECT to_regclass('public.events')")
            if exists is not None:
                return
            if not SCHEMA_FILE.exists():
                logger.warning("Schema is missing and %s was not found in the image.", SCHEMA_FILE)
                return
            await conn.execute(SCHEMA_FILE.read_text())
            logger.info("Applied %s", SCHEMA_FILE.name)


async def seed_inventory():
    """
    Create each event's Redis counter from PostgreSQL if it does not exist yet.
    Counter = events.available_seats minus ALL pending holds.
    (Expired-but-unswept holds count as held; the worker restores them when it sweeps
    them, so they are not restored twice.)
    SET ... NX means a live counter is never overwritten.
    """
    async with state.db_pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT e.id,
                   e.available_seats
                     - COALESCE(SUM(r.seats) FILTER (WHERE r.status = 'PENDING'), 0) AS free
            FROM events e
            LEFT JOIN reservations r ON r.event_id = e.id
            GROUP BY e.id, e.available_seats
            """
        )
    for row in rows:
        await state.redis_client.set(
            f"event:{row['id']}:available", int(row["free"]), nx=True
        )
        logger.info("Seeded event %s with %s seats", row["id"], int(row["free"]))


async def reset_demo_state():
    """Wipe all reservations/orders and restore the demo event. Demo mode only."""
    async with state.db_pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("TRUNCATE reservations, orders, idempotency_keys CASCADE")
            await conn.execute(
                "UPDATE events SET total_seats = $1, available_seats = $1 WHERE id = $2",
                DEMO_SEATS, DEMO_EVENT_ID,
            )
    await state.redis_client.set(f"event:{DEMO_EVENT_ID}:available", DEMO_SEATS)


async def init_resources():
    state.db_pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=DB_POOL_MIN,
        max_size=DB_POOL_MAX,
        command_timeout=10.0,
    )

    # Blocking pool: requests wait for a free connection instead of failing.
    redis_pool = aioredis.BlockingConnectionPool.from_url(
        REDIS_URL,
        max_connections=REDIS_MAX_CONNECTIONS,
        timeout=10,  # seconds a request will wait for a free connection
        decode_responses=True,
    )
    state.redis_client = aioredis.Redis(connection_pool=redis_pool)

    await apply_schema_if_missing()
    if DEMO_MODE:
        await reset_demo_state()
    await seed_inventory()


async def close_resources():
    if state.redis_client:
        await state.redis_client.aclose()
    if state.db_pool:
        await state.db_pool.close()


async def get_db():
    async with state.db_pool.acquire() as connection:
        yield connection


async def get_redis():
    return state.redis_client
