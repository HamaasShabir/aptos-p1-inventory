"""The allocator and its explanation API, end to end through nginx."""
import uuid

from tests.helpers import checkout, reserve

WORKED_CART = [("A", 1), ("B", 1), ("C", 1)]


async def test_worked_example_reserves_from_w2_and_explains_why(client, reseed):
    await reseed("worked-examples")

    response = await reserve(client, str(uuid.uuid4()), WORKED_CART)

    assert response.status_code == 201
    assert response.json()["lines"] == [
        {"sku": "A", "node_id": "W2", "qty": 1},
        {"sku": "B", "node_id": "W2", "qty": 1},
        {"sku": "C", "node_id": "W2", "qty": 1},
    ]
    reservation_id = response.json()["reservation_id"]
    explained = await client.get(f"/reservations/{reservation_id}/allocation")
    assert explained.status_code == 200
    body = explained.json()
    assert body["reservation_id"] == reservation_id
    assert body["chosen"] == [{
        "node": "W2", "distance_km": 40.0,
        "lines": [{"sku": "A", "qty": 1}, {"sku": "B", "qty": 1}, {"sku": "C", "qty": 1}],
        "why": "optimal plan: fewest shipments (1), then shortest total distance (40.0 km)",
    }]
    assert body["rejected"] == [
        {"node": "S7", "distance_km": 5.0, "reason": "more_shipments"},
        {"node": "W1", "distance_km": 10.0, "reason": "more_shipments"},
    ]
    assert body["greedy"] == {"nodes": ["S7", "W1"], "shipments": 2, "distance_km": 15.0}
    search = body["search"]
    assert (search["k_optimal"], search["bound_hit"], search["split_lines"]) == (1, False, [])
    assert search["expansions"] >= 1 and search["elapsed_ms"] >= 0


async def test_safety_stock_is_explained(client, reseed):
    await reseed("worked-examples")

    response = await reserve(client, str(uuid.uuid4()), [("A", 2)])

    assert response.json()["lines"] == [{"sku": "A", "node_id": "W1", "qty": 2}]
    body = (await client.get(f"/reservations/{response.json()['reservation_id']}/allocation")).json()
    reasons = {row["node"]: row["reason"] for row in body["rejected"]}
    assert reasons == {"S7": "safety_stock_protected", "W2": "dominated"}


async def test_order_allocation_after_checkout(client, reseed):
    await reseed("worked-examples")
    reservation_id = (await reserve(client, str(uuid.uuid4()), WORKED_CART)).json()["reservation_id"]
    response = await checkout(client, str(uuid.uuid4()), {"reservation_id": reservation_id}, "charge")
    assert response.status_code == 201
    order_id = response.json()["order_id"]

    by_order = await client.get(f"/orders/{order_id}/allocation")
    by_reservation = await client.get(f"/reservations/{reservation_id}/allocation")

    assert by_order.status_code == 200
    assert by_order.json() == {"order_id": order_id} | by_reservation.json()
    assert [row["node"] for row in by_order.json()["chosen"]] == ["W2"]


async def test_unknown_ids_are_404(client):
    unknown = uuid.uuid4()
    for path in (f"/reservations/{unknown}/allocation", f"/orders/{unknown}/allocation"):
        response = await client.get(path)
        assert response.status_code == 404
        assert response.json() == {"code": "NOT_FOUND"}
