"""Pure order allocation: no I/O, no DB, no asyncio.

A plan is a set of nodes. Every plan is compared on ONE key, lower is better:
    (shipments, total distance in whole metres, sorted node ids)
The ids make the key a strict order on sets, so there is exactly one best plan.
"""
import math
import time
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


def km(metres: int) -> float:
    return round(metres / 1000, 1)


def plan_key(nodes, distance: dict[str, int]) -> tuple[int, int, tuple[str, ...]]:
    return len(nodes), sum(distance[node] for node in nodes), tuple(sorted(nodes))


def _distances(snapshot, coords, ship_to) -> tuple[dict[str, int], list[str]]:
    """({node: metres}, nodes nearest first with ties broken by id)."""
    distance = {node: haversine_m(coords[node], ship_to) for node in snapshot}
    return distance, sorted(snapshot, key=lambda node: (distance[node], node))


def _first_short_sku(lines, snapshot) -> str | None:
    """The first sku (in sku order) that all nodes together cannot supply."""
    for sku, qty in sorted(lines):
        if sum(stock.get(sku, 0) for stock in snapshot.values()) < qty:
            return sku
    return None


def _fill_nearest_first(sku: str, qty: int, snapshot, nearest_first) -> list[Pick]:
    picks = []
    for node in nearest_first:
        take = min(snapshot[node].get(sku, 0), qty)
        if take > 0:
            picks.append(Pick(sku, node, take))
            qty -= take
        if qty == 0:
            break
    return picks


def _split_picks(lines, snapshot, nearest_first) -> list[Pick]:
    """Step 1: a line that no node can supply in full is filled nearest-first."""
    picks = []
    for sku, qty in sorted(lines):
        if not any(snapshot[node].get(sku, 0) >= qty for node in nearest_first):
            picks += _fill_nearest_first(sku, qty, snapshot, nearest_first)
    return picks


def _greedy_picks(lines, snapshot, nearest_first) -> list[Pick]:
    picks = []
    for sku, qty in sorted(lines):
        full = next((node for node in nearest_first if snapshot[node].get(sku, 0) >= qty), None)
        if full is not None:
            picks.append(Pick(sku, full, qty))
        else:
            picks += _fill_nearest_first(sku, qty, snapshot, nearest_first)
    return picks


def greedy_baseline(lines, snapshot, coords, ship_to) -> list[Pick]:
    """Per line, the nearest node that can supply the FULL qty. Only a line no node can
    supply in full is filled nearest-first, like the split pre-pass. So greedy's plan is
    always one the search could also return. The cart must be fillable."""
    _, nearest_first = _distances(snapshot, coords, ship_to)
    return _greedy_picks(lines, snapshot, nearest_first)


def _assign(lines, snapshot, plan_nodes, split: list[Pick], nearest_first) -> list[Pick]:
    """Split picks as they are; every other line from the nearest plan node that has it in full.
    A plan node left with no line simply does not ship."""
    split_skus = {pick.sku for pick in split}
    picks = list(split)
    for sku, qty in sorted(lines):
        if sku not in split_skus:
            node = next(n for n in nearest_first if n in plan_nodes and snapshot[n].get(sku, 0) >= qty)
            picks.append(Pick(sku, node, qty))
    return sorted(picks)


class _Search:
    """DFS over plans with exactly k nodes beyond the fixed ones.

    Lines are bit positions. cover[node] is the bitmask of lines the node supplies in full.
    """

    def __init__(self, cover, candidates, distance, fixed, max_expansions, deadline):
        self.cover = cover
        self.candidates = candidates  # per line: the kept nodes covering it, nearest first
        # MRV: branch on the uncovered line with the fewest candidates. The counts never change.
        self.line_order = sorted(range(len(candidates)), key=lambda i: (len(candidates[i]), i))
        self.bit = {node: 1 << i for i, node in enumerate(cover)}
        self.all_lines = (1 << len(candidates)) - 1
        self.distance = distance
        self.fixed = fixed  # nodes from the split pre-pass: part of every plan
        self.fixed_m = sum(distance[node] for node in fixed)
        self.max_expansions = max_expansions
        self.deadline = deadline
        self.expansions = 0
        self.out_of_budget = False

    def level(self, k: int, bound: tuple[int, tuple] | None) -> None:
        """bound = (metres, ids) of a known plan with this many nodes. It is ONLY a pruning
        bound: reaching that same plan again still counts as found_leaf."""
        self.k = k
        self.found_leaf = False  # some complete cover was reached at this level
        self.improved = False    # some complete cover beat the bound
        self.best = bound
        self._dfs(0, [], self.fixed_m, 0)

    def _dfs(self, covered: int, used: list[str], metres: int, banned: int) -> None:
        if covered == self.all_lines:
            self._leaf(used, metres)
            return
        if self.expansions >= self.max_expansions or time.monotonic() >= self.deadline:
            self.out_of_budget = True
            return
        self.expansions += 1
        line = next(i for i in self.line_order if not covered >> i & 1)
        is_last = len(used) + 1 == self.k
        for node in self.candidates[line]:
            if banned & self.bit[node]:
                continue
            if is_last and covered | self.cover[node] != self.all_lines:
                continue  # this plan would need more than k nodes
            if self.best is not None and metres + self.distance[node] > self.best[0]:
                break  # strictly farther than the best, and so is every later candidate
            self._dfs(covered | self.cover[node], used + [node], metres + self.distance[node], banned)
            if self.out_of_budget:
                return
            banned |= self.bit[node]  # every plan in this subtree that contains node is searched

    def _leaf(self, used: list[str], metres: int) -> None:
        self.found_leaf = True
        key = (metres, tuple(sorted(self.fixed + used)))
        if self.best is None or key < self.best:
            self.best = key
            self.improved = True


def allocate(
    lines: list[tuple[str, int]],              # [(sku, qty)], each sku once
    snapshot: dict[str, dict[str, int]],       # {node: {sku: sellable}}
    coords: dict[str, tuple[float, float]],    # {node: (lat, lon)}
    ship_to: tuple[float, float],
    *,
    safety: dict[str, dict[str, int]] | None = None,  # {node: {sku: safety_stock}}, explanation only
    max_expansions: int = 50_000,
    budget_ms: float = 25.0,
) -> Allocation:
    started = time.monotonic()
    short = _first_short_sku(lines, snapshot)
    if short is not None:
        return Allocation(picks=[], unfilled_sku=short)
    distance, nearest_first = _distances(snapshot, coords, ship_to)

    split, fixed, remaining = _split_prepass(lines, snapshot, nearest_first)
    kept, dominated_by = _drop_dominated(_candidates(remaining, snapshot, nearest_first))
    candidates = [[node for node, mask in kept.items() if mask >> i & 1] for i in range(len(remaining))]

    greedy = _greedy_picks(lines, snapshot, nearest_first)
    greedy_key = plan_key({pick.node_id for pick in greedy}, distance)

    search = _Search(kept, candidates, distance, fixed, max_expansions, started + budget_ms / 1000)
    k_optimal, found = _deepen(search, len(remaining), fixed, greedy_key)

    from_greedy = found is None or greedy_key < plan_key(found, distance)
    plan_nodes = set(greedy_key[2] if from_greedy else found)
    picks = _assign(lines, snapshot, plan_nodes, split, nearest_first)
    stats = _search_stats(search, k_optimal, started, split)
    chosen, rejected, greedy_summary = explain(
        lines, snapshot, safety or {}, distance, picks, greedy, dominated_by, stats, from_greedy
    )
    return Allocation(picks, None, chosen, rejected, greedy_summary, stats)


def _split_prepass(lines, snapshot, nearest_first) -> tuple[list[Pick], list[str], list[tuple[str, int]]]:
    """Step 1: (split picks, their nodes, the lines left for the search).

    The split nodes are in every plan, so a line they can also supply in full is free
    (no extra shipment, no extra metres) and leaves the search.
    """
    split = _split_picks(lines, snapshot, nearest_first)
    fixed = sorted({pick.node_id for pick in split})
    split_skus = {pick.sku for pick in split}
    remaining = [
        (sku, qty) for sku, qty in sorted(lines)
        if sku not in split_skus and not any(snapshot[node].get(sku, 0) >= qty for node in fixed)
    ]
    return split, fixed, remaining


def _candidates(remaining, snapshot, nearest_first) -> dict[str, int]:
    """Step 2: {node: bitmask of the remaining lines it supplies in full}, nearest first.
    Nodes that supply none of them are left out."""
    cover = {}
    for node in nearest_first:
        mask = sum(1 << i for i, (sku, qty) in enumerate(remaining) if snapshot[node].get(sku, 0) >= qty)
        if mask:
            cover[node] = mask
    return cover


def _drop_dominated(cover: dict[str, int]) -> tuple[dict[str, int], dict[str, str]]:
    """Step 3: (kept nodes, {dropped node: the node that dominates it}).

    cover is nearest first, so every kept node is earlier on (metres, id): drop a node
    when a kept one supplies all its lines. Of two equal nodes, the first one stays.
    """
    kept, dominated_by = {}, {}
    for node, mask in cover.items():
        better = next((other for other, other_mask in kept.items() if mask & ~other_mask == 0), None)
        if better is None:
            kept[node] = mask
        else:
            dominated_by[node] = better
    return kept, dominated_by


def _deepen(search: _Search, line_count: int, fixed: list[str], greedy_key) -> tuple[int | None, tuple | None]:
    """Steps 4-7, iterative deepening: (k_optimal, best plan found).

    The first level searched to the end that reached a cover has the fewest possible
    shipments. With no line left to search, the fixed nodes alone are the plan.
    """
    if line_count == 0:
        return len(fixed), tuple(fixed)
    k_optimal, found = None, None
    for k in range(1, line_count + 1):
        shipments = len(fixed) + k
        search.level(k, greedy_key[1:] if greedy_key[0] == shipments else None)
        if search.improved:
            found = search.best[1]
        if search.out_of_budget:
            break
        if search.found_leaf:
            k_optimal = shipments
            break
    return k_optimal, found


def _search_stats(search: _Search, k_optimal: int | None, started: float, split: list[Pick]) -> dict:
    return {
        "k_optimal": k_optimal,
        "expansions": search.expansions,
        "elapsed_ms": round((time.monotonic() - started) * 1000, 2),
        "bound_hit": search.out_of_budget,
        "reasons_exact": not search.out_of_budget,
        "split_lines": sorted({pick.sku for pick in split}),
    }


def explain(
    lines, snapshot, safety, distance, picks: list[Pick], greedy_picks: list[Pick],
    dominated_by: dict[str, str], search: dict, from_greedy: bool,
) -> tuple[list, list, dict]:
    """(chosen, rejected, greedy) for the allocation API. Runs no search of its own.

    Each node that does not ship gets one reason, checked in this order:
      safety_stock_protected  supplies no unsplit line in full, but would for some line
                              if its safety stock were sellable
      insufficient_sellable   supplies no unsplit line in full
      dominated               a nearer kept node (by) supplies every line it does
      longer_distance         it could take over ALL lines of a chosen node (instead_of)
                              one-for-one, so the shipment count stays the same; the search
                              found that plan no better (when bound_hit is false)
      more_shipments          swapping it one-for-one for any chosen node leaves lines
                              uncovered, so using it needs another shipment

    search["reasons_exact"] is false when the search budget ran out (bound_hit): the
    plan is then not proven best, so a longer_distance reason in particular may be wrong.
    """
    plan = sorted({pick.node_id for pick in picks}, key=lambda node: (distance[node], node))
    shipped = {node: [pick for pick in picks if pick.node_id == node] for node in plan}
    chosen = _chosen_rows(plan, shipped, distance, search, from_greedy)
    split_skus = search["split_lines"]
    swappable = [node for node in plan if not any(pick.sku in split_skus for pick in shipped[node])]
    rejected = [
        {"node": node, "distance_km": km(distance[node])}
        | _rejection(node, dict(lines), snapshot, safety, split_skus, dominated_by, swappable, shipped)
        for node in sorted(set(snapshot) - set(plan), key=lambda node: (distance[node], node))
    ]
    return chosen, rejected, _greedy_summary(greedy_picks, distance)


def _chosen_rows(plan: list[str], shipped: dict, distance: dict[str, int], search: dict, from_greedy: bool) -> list:
    plan_m = sum(distance[node] for node in plan)

    def why(node: str) -> str:
        split_here = [pick.sku for pick in shipped[node] if pick.sku in search["split_lines"]]
        if split_here:
            return f"split line {', '.join(split_here)}: no single node can supply it, so it is filled nearest-first"
        if from_greedy and search["bound_hit"]:
            return "greedy plan: the search budget ran out before it found a better one"
        if search["bound_hit"]:
            return "best plan found before the search budget ran out"
        return f"optimal plan: fewest shipments ({len(plan)}), then shortest total distance ({km(plan_m)} km)"

    return [
        {
            "node": node,
            "distance_km": km(distance[node]),
            "lines": [{"sku": pick.sku, "qty": pick.qty} for pick in shipped[node]],
            "why": why(node),
        }
        for node in plan
    ]


def _rejection(
    node: str, wanted: dict[str, int], snapshot, safety, split_skus: list[str],
    dominated_by: dict[str, str], swappable: list[str], shipped: dict,
) -> dict:
    """The reason (and its by / instead_of) why one node that does not ship was not used."""
    def supplies(candidate: str, sku: str) -> bool:
        return snapshot[candidate].get(sku, 0) >= wanted[sku]

    whole_lines = [sku for sku in sorted(wanted) if sku not in split_skus]
    if not any(supplies(node, sku) for sku in whole_lines):
        protected = any(
            snapshot[node].get(sku, 0) < qty <= snapshot[node].get(sku, 0) + safety.get(node, {}).get(sku, 0)
            for sku, qty in sorted(wanted.items())
        )
        return {"reason": "safety_stock_protected" if protected else "insufficient_sellable"}
    if node in dominated_by:
        return {"reason": "dominated", "by": dominated_by[node]}
    target = next(
        (other for other in swappable if all(supplies(node, pick.sku) for pick in shipped[other])),
        None,
    )
    if target is None:
        return {"reason": "more_shipments"}
    return {"reason": "longer_distance", "instead_of": target}


def _greedy_summary(greedy_picks: list[Pick], distance: dict[str, int]) -> dict:
    greedy_nodes = sorted({pick.node_id for pick in greedy_picks})
    return {
        "nodes": greedy_nodes,
        "shipments": len(greedy_nodes),
        "distance_km": km(sum(distance[node] for node in greedy_nodes)),
    }
