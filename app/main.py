"""FastAPI app: pool and background workers at startup; every response names the replica."""
import asyncio
import contextlib
import json
import logging

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app import config, db
from app.api import health, inventory, reservations
from app.workers import expiry_sweeper


class JsonFormatter(logging.Formatter):
    """One JSON line per event. Extra fields go in extra={"fields": {...}}."""

    def format(self, record: logging.LogRecord) -> str:
        line = {"replica": config.REPLICA_ID, "level": record.levelname, "event": record.getMessage()}
        line.update(getattr(record, "fields", {}))
        if record.exc_info:
            line["error"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str)


handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logging.basicConfig(level=logging.INFO, handlers=[handler])


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await db.create_pool()
    sweeper = asyncio.create_task(expiry_sweeper.run(app.state.pool))
    yield
    sweeper.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await sweeper
    await app.state.pool.close()


app = FastAPI(lifespan=lifespan)
app.include_router(health.router)
app.include_router(reservations.router)
app.include_router(inventory.router)


@app.middleware("http")
async def add_replica_header(request: Request, call_next):
    try:
        response = await call_next(request)
    except Exception:
        # Handled here so that a 500 also carries X-Replica.
        logging.exception("unhandled_error")
        response = JSONResponse({"code": "INTERNAL_ERROR"}, status_code=500)
    response.headers["X-Replica"] = config.REPLICA_ID
    return response
