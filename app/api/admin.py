"""Admin operations: shard rebalancing, and per-replica counters for the hot-SKU benchmark."""
from fastapi import APIRouter, Header, Request
from pydantic import BaseModel, Field

from app import config
from app.api.reservations import respond
from app.domain import idempotency, inventory

ENDPOINT = "admin_shards"  # idempotency scope

router = APIRouter()


class ShardRequest(BaseModel):
    node_id: str = Field(min_length=1)
    count: int = Field(ge=1, le=inventory.MAX_SHARDS)


@router.post("/admin/skus/{sku}/shards")
async def set_shards(
    request: Request,
    sku: str,
    payload: ShardRequest,
    idempotency_key: str | None = Header(default=None),
):
    if not idempotency_key:
        return respond(*idempotency.MISSING_KEY)
    code, body = await inventory.rebalance(
        request.app.state.pool, ENDPOINT, idempotency_key, sku, payload.node_id, payload.count
    )
    return respond(code, body)


@router.get("/admin/shard-stats")
async def shard_stats():
    """How multi-shard reserve attempts ended on THIS replica since it started."""
    return {"replica": config.REPLICA_ID, **inventory.SHARD_PATHS}
