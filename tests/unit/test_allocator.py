"""Allocator unit tests: pure functions, no stack needed."""
import dataclasses
import random
import time
from itertools import combinations

from hypothesis import given, settings
from hypothesis import strategies as st

from app.domain.allocator import Pick, allocate, greedy_baseline, haversine_m, plan_key
from harness.datagen import SHIP_TO, north_of_ship_to

UNLIMITED = {"max_expansions": 10**9, "budget_ms": 60_000}  # small instances never come close

# The worked example: W1 10 km (A, B), S7 5 km (C, plus 1 sellable A), W2 40 km (A, B, C).
WORKED_COORDS = {"W1": north_of_ship_to(10), "S7": north_of_ship_to(-5), "W2": north_of_ship_to(40)}
WORKED_SNAPSHOT = {
    "W1": {"A": 10, "B": 10},
    "S7": {"A": 1, "C": 10},
    "W2": {"A": 10, "B": 10, "C": 10},
}
WORKED_SAFETY = {"W1": {"A": 0, "B": 0}, "S7": {"A": 2, "C": 0}, "W2": {"A": 0, "B": 0, "C": 0}}


def key_of(picks, coords, ship_to):
    distance = {node: haversine_m(coords[node], ship_to) for node in coords}
    return plan_key({pick.node_id for pick in picks}, distance)


def without_timing(allocation):
    return dataclasses.replace(allocation, search={**allocation.search, "elapsed_ms": None})


def km_line(*nodes_with_km):
    return {node: north_of_ship_to(distance_km) for node, distance_km in nodes_with_km}


# ---------------------------------------------------------------- worked examples

def test_worked_example_ships_everything_from_w2():
    lines = [("A", 1), ("B", 1), ("C", 1)]
    result = allocate(lines, WORKED_SNAPSHOT, WORKED_COORDS, SHIP_TO, safety=WORKED_SAFETY)

    assert result.picks == [Pick("A", "W2", 1), Pick("B", "W2", 1), Pick("C", "W2", 1)]
    greedy = greedy_baseline(lines, WORKED_SNAPSHOT, WORKED_COORDS, SHIP_TO)
    assert {pick.node_id for pick in greedy} == {"W1", "S7"}
    assert result.greedy == {"nodes": ["S7", "W1"], "shipments": 2, "distance_km": 15.0}
    assert result.search["k_optimal"] == 1 and result.search["bound_hit"] is False
    assert result.search["reasons_exact"] is True
    assert [row["node"] for row in result.chosen] == ["W2"]
    assert result.chosen[0]["distance_km"] == 40.0
    assert result.rejected == [
        {"node": "S7", "distance_km": 5.0, "reason": "more_shipments"},
        {"node": "W1", "distance_km": 10.0, "reason": "more_shipments"},
    ]


def test_safety_stock_keeps_s7_out():
    # S7 has 3 A on hand, safety 2, so only 1 is sellable: 2 x A cannot come from S7.
    result = allocate([("A", 2)], WORKED_SNAPSHOT, WORKED_COORDS, SHIP_TO, safety=WORKED_SAFETY)

    assert result.picks == [Pick("A", "W1", 2)]
    reasons = {row["node"]: row for row in result.rejected}
    assert reasons["S7"]["reason"] == "safety_stock_protected"
    assert reasons["W2"] == {"node": "W2", "distance_km": 40.0, "reason": "dominated", "by": "W1"}


def test_unfillable_cart_names_the_short_sku():
    result = allocate([("A", 1), ("C", 21)], WORKED_SNAPSHOT, WORKED_COORDS, SHIP_TO)
    assert result.picks == [] and result.unfilled_sku == "C"


# ---------------------------------------------------------------- found vs improved

def test_greedy_plan_that_is_optimal_is_still_found_and_proven():
    # Greedy picks N1 (A) + N2 (B), and that IS the optimum. At k=2 the greedy seed is the
    # bound, so the search reaches the same plan without beating it. It must still count
    # as "level 2 has a solution", so k_optimal is 2 and not None or 3.
    coords = km_line(("N1", 1), ("N2", 2), ("N3", 3), ("N4", -2))
    snapshot = {"N1": {"A": 1}, "N2": {"B": 1}, "N3": {"A": 1, "B": 0}, "N4": {"B": 1}}
    lines = [("A", 1), ("B", 1)]

    result = allocate(lines, snapshot, coords, SHIP_TO, **UNLIMITED)

    assert result.picks == [Pick("A", "N1", 1), Pick("B", "N2", 1)]
    assert result.picks == sorted(greedy_baseline(lines, snapshot, coords, SHIP_TO))
    assert result.search["k_optimal"] == 2
    assert result.search["bound_hit"] is False
    assert result.chosen[0]["why"].startswith("optimal plan")


# ---------------------------------------------------------------- split lines

def test_split_line_is_filled_nearest_first_and_other_lines_still_optimised():
    coords = km_line(("N0", 0.5), ("N1", 1), ("N2", 2), ("N3", 3), ("N4", 4), ("N5", 5))
    snapshot = {
        "N0": {"B": 1},
        "N1": {"A": 2, "B": 1},
        "N2": {"A": 2},
        "N3": {"A": 3},
        "N4": {"C": 1},
        "N5": {"C": 1},
    }
    lines = [("A", 5), ("B", 1), ("C", 1)]  # no node holds 5 x A

    result = allocate(lines, snapshot, coords, SHIP_TO, **UNLIMITED)

    # A: N1 2 + N2 2 + N3 1. B rides along with N1 (already shipping) instead of nearer N0.
    assert result.picks == [
        Pick("A", "N1", 2), Pick("A", "N2", 2), Pick("A", "N3", 1),
        Pick("B", "N1", 1), Pick("C", "N4", 1),
    ]
    assert result.search["split_lines"] == ["A"]
    assert result.greedy["shipments"] == 5  # greedy sends B from N0
    reasons = {row["node"]: row for row in result.rejected}
    assert reasons["N0"]["reason"] == "more_shipments"
    assert reasons["N5"] == {"node": "N5", "distance_km": 5.0, "reason": "dominated", "by": "N4"}
    assert "split line A" in next(row["why"] for row in result.chosen if row["node"] == "N1")


# ---------------------------------------------------------------- brute force comparison

def brute_force(lines, snapshot, coords, ship_to):
    """Best key over EVERY node set, after the same specified split pre-pass."""
    distance = {node: haversine_m(coords[node], ship_to) for node in snapshot}
    nearest = sorted(snapshot, key=lambda node: (distance[node], node))
    fixed, whole = set(), []
    for sku, qty in lines:
        if any(snapshot[node][sku] >= qty for node in snapshot):
            whole.append((sku, qty))
            continue
        left = qty
        for node in nearest:
            if left and snapshot[node][sku]:
                fixed.add(node)
                left -= min(left, snapshot[node][sku])
    best = None
    for size in range(len(snapshot) + 1):
        if best is not None and size > best[0]:
            break
        for extra in combinations(sorted(snapshot), size):
            plan = fixed | set(extra)
            if all(any(snapshot[node][sku] >= qty for node in plan) for sku, qty in whole):
                key = plan_key(plan, distance)
                best = key if best is None else min(best, key)
    return best


@st.composite
def instances(draw):
    """≤6 lines, ≤12 nodes, integer-degree coordinates: equal distances happen all the time."""
    skus = "ABCDEF"[: draw(st.integers(1, 6))]
    nodes = [f"N{i:02d}" for i in range(draw(st.integers(1, 12)))]
    lines = [(sku, draw(st.integers(1, 3))) for sku in skus]
    point = st.tuples(st.integers(-2, 2), st.integers(-2, 2))
    coords = {node: draw(point) for node in nodes}
    snapshot = {node: {sku: draw(st.integers(0, 3)) for sku in skus} for node in nodes}
    ship_to = draw(st.tuples(st.integers(-1, 1), st.integers(-1, 1)))
    return lines, snapshot, coords, ship_to


def fillable(lines, snapshot):
    return all(sum(stock[sku] for stock in snapshot.values()) >= qty for sku, qty in lines)


def assert_picks_valid(picks, lines, snapshot):
    for sku, qty in lines:
        assert sum(pick.qty for pick in picks if pick.sku == sku) == qty
    for pick in picks:
        assert 0 < pick.qty <= snapshot[pick.node_id][pick.sku]


@settings(max_examples=400, deadline=None)
@given(instances())
def test_matches_brute_force_on_the_full_key(instance):
    lines, snapshot, coords, ship_to = instance
    result = allocate(lines, snapshot, coords, ship_to, **UNLIMITED)

    if not fillable(lines, snapshot):
        assert result.picks == [] and result.unfilled_sku is not None
        return
    assert result.search["bound_hit"] is False
    assert_picks_valid(result.picks, lines, snapshot)
    best = brute_force(lines, snapshot, coords, ship_to)
    assert key_of(result.picks, coords, ship_to) == best
    assert result.search["k_optimal"] == best[0]


@settings(max_examples=400, deadline=None)
@given(instances(), st.integers(0, 40))
def test_never_worse_than_greedy_and_bound_hit_is_truthful(instance, max_expansions):
    lines, snapshot, coords, ship_to = instance
    if not fillable(lines, snapshot):
        return
    result = allocate(lines, snapshot, coords, ship_to, max_expansions=max_expansions, budget_ms=60_000)

    assert_picks_valid(result.picks, lines, snapshot)
    ours = key_of(result.picks, coords, ship_to)
    assert ours <= key_of(greedy_baseline(lines, snapshot, coords, ship_to), coords, ship_to)
    if not result.search["bound_hit"]:
        assert ours == brute_force(lines, snapshot, coords, ship_to)


@settings(max_examples=200, deadline=None)
@given(instances())
def test_same_input_gives_identical_output(instance):
    lines, snapshot, coords, ship_to = instance
    first = allocate(lines, snapshot, coords, ship_to, **UNLIMITED)
    again = allocate(lines, snapshot, coords, ship_to, **UNLIMITED)
    # Same data, but the dicts in another order (as a different query plan might return them).
    shuffled = allocate(
        list(reversed(lines)),
        {node: dict(reversed(snapshot[node].items())) for node in reversed(snapshot)},
        dict(reversed(coords.items())), ship_to, **UNLIMITED,
    )
    assert without_timing(first) == without_timing(again) == without_timing(shuffled)


# ---------------------------------------------------------------- adversarial performance

def adversarial_instance(seed=7):
    """30 single-unit lines, 205 nodes at almost the same distance, each holding a random
    third of the SKUs. No node dominates another and 4 nodes are needed (proven in 0.6 s), so the
    search cannot finish in 25 ms: only the budget stops it."""
    rng = random.Random(seed)
    skus = [f"S{i:02d}" for i in range(30)]
    coords, snapshot = {}, {}
    for i in range(205):
        node = f"N{i:03d}"
        coords[node] = (SHIP_TO[0] + rng.uniform(-0.0901, 0.0901), SHIP_TO[1] + rng.choice((-1, 1)) * 0.092)
        snapshot[node] = {sku: 1 for sku in rng.sample(skus, 10)}
    return [(sku, 1) for sku in skus], snapshot, coords


def test_adversarial_cart_returns_within_budget():
    lines, snapshot, coords = adversarial_instance()
    started = time.perf_counter()
    result = allocate(lines, snapshot, coords, SHIP_TO, max_expansions=50_000, budget_ms=25)
    wall_ms = (time.perf_counter() - started) * 1000

    assert wall_ms <= 25 + 75, wall_ms  # slack for slow or busy machines
    search = result.search
    assert search["expansions"] <= 50_000  # deterministic, whatever the machine's speed
    assert search["bound_hit"] is True
    assert search["reasons_exact"] is False
    assert search["expansions"] >= 50_000 or search["elapsed_ms"] >= 25
    assert search["k_optimal"] is None  # nothing proven, so nothing claimed
    assert_picks_valid(result.picks, lines, snapshot)
    greedy = greedy_baseline(lines, snapshot, coords, SHIP_TO)
    assert key_of(result.picks, coords, SHIP_TO) <= key_of(greedy, coords, SHIP_TO)
