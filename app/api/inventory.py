"""GET /inventory/{sku}."""
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.domain import inventory

router = APIRouter()


@router.get("/inventory/{sku}")
async def get_inventory(request: Request, sku: str):
    nodes = await inventory.read_sku_stock(request.app.state.pool, sku)
    if not nodes:
        return JSONResponse({"code": "NOT_FOUND"}, status_code=404)
    return {"sku": sku, "nodes": nodes}
