"""Pure order allocation (no I/O).

TEMPORARY body: each line goes to the nearest node that can supply all of it.
The signature and the Allocation result are final.
"""
import math
from dataclasses import dataclass, field
from typing import NamedTuple

EARTH_RADIUS_M = 6_371_008.8


class Pick(NamedTuple):
    sku: str
    node_id: str
    qty: int


@dataclass(frozen=True)
class Allocation:
    picks: list[Pick]
    unfilled_sku: str | None = None  # set (and picks empty) when the cart cannot be filled
    chosen: list = field(default_factory=list)
    rejected: list = field(default_factory=list)
    greedy: dict = field(default_factory=dict)
    search: dict = field(default_factory=dict)


def haversine_m(a: tuple[float, float], b: tuple[float, float]) -> int:
    """Great-circle distance between two (lat, lon) points, in whole metres."""
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return round(2 * EARTH_RADIUS_M * math.asin(math.sqrt(h)))


def allocate(
    lines: list[tuple[str, int]],              # [(sku, qty)], each sku once
    snapshot: dict[str, dict[str, int]],       # {node: {sku: sellable}}
    coords: dict[str, tuple[float, float]],    # {node: (lat, lon)}
    ship_to: tuple[float, float],
) -> Allocation:
    distance = {node: haversine_m(coords[node], ship_to) for node in snapshot}
    picks = []
    for sku, qty in sorted(lines):
        covering = [node for node in snapshot if snapshot[node].get(sku, 0) >= qty]
        if not covering:
            return Allocation(picks=[], unfilled_sku=sku)
        nearest = min(covering, key=lambda node: (distance[node], node))
        picks.append(Pick(sku, nearest, qty))

    chosen = [
        {
            "node": node,
            "distance_km": round(distance[node] / 1000, 1),
            "lines": [{"sku": p.sku, "qty": p.qty} for p in picks if p.node_id == node],
            "why": "nearest node that covers the line",
        }
        for node in sorted({p.node_id for p in picks})
    ]
    return Allocation(picks=picks, chosen=chosen)
