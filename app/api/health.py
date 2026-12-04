"""GET /health."""
import logging

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app import config

router = APIRouter()


@router.get("/health")
async def health(request: Request):
    try:
        async with request.app.state.pool.acquire(timeout=2) as conn:
            await conn.fetchval("SELECT 1", timeout=2)
    except Exception:
        logging.exception("health check failed")
        return JSONResponse({"replica": config.REPLICA_ID, "db": "error"}, status_code=503)
    return {"replica": config.REPLICA_ID, "db": "ok"}
