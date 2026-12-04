"""POST /reservations and GET /reservations/{id}."""
import uuid

from fastapi import APIRouter, Header, Request, Response
from pydantic import BaseModel, Field

from app.domain import idempotency, reservations

ENDPOINT = "reservations"  # idempotency scope

router = APIRouter()


class Line(BaseModel):
    sku: str = Field(min_length=1)
    qty: int = Field(ge=1, le=1_000_000)


class ShipTo(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


class ReservationRequest(BaseModel):
    cart_id: str = Field(min_length=1)
    lines: list[Line] = Field(min_length=1, max_length=30)
    ship_to: ShipTo


def respond(code: int, body: dict) -> Response:
    """Canonical bytes, so a replayed response is identical to the first one."""
    return Response(idempotency.canonical_json(body), status_code=code, media_type="application/json")


@router.post("/reservations")
async def create_reservation(
    request: Request,
    payload: ReservationRequest,
    idempotency_key: str | None = Header(default=None),
):
    if not idempotency_key:
        return respond(*idempotency.MISSING_KEY)
    lines = reservations.merge_lines((line.sku, line.qty) for line in payload.lines)
    code, body = await reservations.create(
        request.app.state.pool, ENDPOINT, idempotency_key,
        payload.cart_id, lines, (payload.ship_to.lat, payload.ship_to.lon),
    )
    return respond(code, body)


@router.get("/reservations/{reservation_id}")
async def get_reservation(request: Request, reservation_id: uuid.UUID):
    body = await reservations.get(request.app.state.pool, reservation_id)
    if body is None:
        return respond(404, {"code": "NOT_FOUND"})
    return respond(200, body)


@router.get("/reservations/{reservation_id}/allocation")
async def get_reservation_allocation(request: Request, reservation_id: uuid.UUID):
    body = await reservations.get_allocation(request.app.state.pool, reservation_id)
    if body is None:
        return respond(404, {"code": "NOT_FOUND"})
    return respond(200, body)
