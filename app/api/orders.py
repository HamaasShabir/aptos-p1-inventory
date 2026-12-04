"""GET /orders/{id}: status, amount, lines, shipments, saga state and saga_log."""
import json
import uuid

from fastapi import APIRouter, Request

from app.api.reservations import respond
from app.domain import reservations

router = APIRouter()


@router.get("/orders/{order_id}")
async def get_order(request: Request, order_id: uuid.UUID):
    pool = request.app.state.pool
    order = await pool.fetchrow(
        "SELECT o.reservation_id, o.status, o.amount_minor, o.created_at, o.updated_at,"
        "       s.owner, s.attempts, s.lease_until, s.first_psp_attempt_at, s.last_error"
        " FROM orders o JOIN sagas s ON s.order_id = o.id WHERE o.id = $1",
        order_id,
    )
    if order is None:
        return respond(404, {"code": "NOT_FOUND"})
    lines = await pool.fetch(
        "SELECT sku, node_id, SUM(qty)::int AS qty FROM reservation_lines"
        " WHERE reservation_id = $1 GROUP BY sku, node_id ORDER BY sku, node_id",
        order["reservation_id"],
    )
    shipments = await pool.fetch(
        "SELECT s.node_id, l.sku, l.qty FROM shipments s JOIN shipment_lines l ON l.shipment_id = s.id"
        " WHERE s.order_id = $1 ORDER BY s.node_id, l.sku",
        order_id,
    )
    log = await pool.fetch(
        "SELECT from_step, to_step, actor, at, detail FROM saga_log WHERE order_id = $1 ORDER BY id",
        order_id,
    )
    by_node: dict[str, list] = {}
    for row in shipments:
        by_node.setdefault(row["node_id"], []).append({"sku": row["sku"], "qty": row["qty"]})
    return respond(200, {
        "order_id": str(order_id),
        "reservation_id": str(order["reservation_id"]),
        "status": order["status"],
        "amount_minor": order["amount_minor"],
        "created_at": order["created_at"].isoformat(),
        "updated_at": order["updated_at"].isoformat(),
        "lines": [dict(line) for line in lines],
        "shipments": [{"node_id": node, "lines": items} for node, items in by_node.items()],
        "saga": {
            "owner": order["owner"],
            "attempts": order["attempts"],
            "lease_until": order["lease_until"].isoformat(),
            "first_psp_attempt_at": _iso(order["first_psp_attempt_at"]),
            "last_error": order["last_error"],
        },
        "saga_log": [
            {
                "from": row["from_step"], "to": row["to_step"], "actor": row["actor"],
                "at": row["at"].isoformat(), "detail": json.loads(row["detail"]) if row["detail"] else None,
            }
            for row in log
        ],
    })


@router.get("/orders/{order_id}/allocation")
async def get_order_allocation(request: Request, order_id: uuid.UUID):
    pool = request.app.state.pool
    reservation_id = await pool.fetchval("SELECT reservation_id FROM orders WHERE id = $1", order_id)
    body = None if reservation_id is None else await reservations.get_allocation(pool, reservation_id)
    if body is None:
        return respond(404, {"code": "NOT_FOUND"})
    return respond(200, {"order_id": str(order_id)} | body)


def _iso(value):
    return value.isoformat() if value is not None else None
