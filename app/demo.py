import uuid
from pathlib import Path

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse

from app.config import DEMO_MODE, DEMO_SEATS
from app.database import state, reset_demo_state

router = APIRouter()

STATIC_DIR = Path(__file__).resolve().parent / "static"


@router.get("/health", include_in_schema=False)
async def health():
    """Used by hosting platforms as a liveness check."""
    return {"status": "ok"}


@router.get("/api/events/{event_id}/availability")
async def availability(event_id: uuid.UUID):
    """Seats currently available (total - confirmed - held), read from the Redis counter."""
    value = await state.redis_client.get(f"event:{event_id}:available")
    if value is None:
        raise HTTPException(status_code=404, detail="Event inventory not initialized.")
    return {"event_id": str(event_id), "seats_available": int(value)}


@router.get("/demo", include_in_schema=False)
async def demo_page():
    return FileResponse(STATIC_DIR / "demo.html")


@router.post("/api/demo/reset")
async def reset_demo():
    """
    Restore the demo event so visitors can run the demo again.
    Disabled unless DEMO_MODE=1, and rate-limited to one reset per 5 seconds.
    """
    if not DEMO_MODE:
        raise HTTPException(status_code=404, detail="Not found")

    allowed = await state.redis_client.set("demo:reset:cooldown", "1", nx=True, ex=5)
    if not allowed:
        raise HTTPException(status_code=429, detail="Reset was just used. Try again in a few seconds.")

    await reset_demo_state()
    return {"seats_available": DEMO_SEATS}
