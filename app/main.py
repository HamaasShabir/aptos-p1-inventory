"""FastAPI app: creates the pool at startup and tags every response with the replica."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app import config, db
from app.api import health


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await db.create_pool()
    yield
    await app.state.pool.close()


app = FastAPI(lifespan=lifespan)
app.include_router(health.router)


@app.middleware("http")
async def add_replica_header(request: Request, call_next):
    try:
        response = await call_next(request)
    except Exception:
        # Handled here so that a 500 also carries X-Replica.
        logging.exception("unhandled error")
        response = JSONResponse({"code": "INTERNAL_ERROR"}, status_code=500)
    response.headers["X-Replica"] = config.REPLICA_ID
    return response
