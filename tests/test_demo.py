import uuid

import httpx
import redis.asyncio as aioredis

BASE_URL = "http://localhost:8000"
REDIS_URL = "redis://localhost:6379/0"
EVENT_ID = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
REDIS_KEY = f"event:{EVENT_ID}:available"


async def test_health():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        res = await client.get("/health")
    assert res.status_code == 200
    assert res.json() == {"status": "ok"}


async def test_availability_matches_redis_counter():
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await r.set(REDIS_KEY, 7)
    finally:
        await r.aclose()

    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        res = await client.get(f"/api/events/{EVENT_ID}/availability")
    assert res.status_code == 200
    assert res.json()["seats_available"] == 7


async def test_availability_unknown_event_returns_404():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        res = await client.get(f"/api/events/{uuid.uuid4()}/availability")
    assert res.status_code == 404


async def test_demo_page_is_served():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        res = await client.get("/demo")
    assert res.status_code == 200
    assert "Simulate 200 buyers" in res.text


async def test_demo_reset_is_disabled_by_default():
    """Run the test stack with DEMO_MODE off: the reset endpoint must not exist."""
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        res = await client.post("/api/demo/reset")
    assert res.status_code == 404
