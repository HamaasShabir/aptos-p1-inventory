# Allocation benchmark (seed 42)

| carts | n | split rate greedy → ours | avg shipments greedy → ours | avg distance km greedy → ours | greedy ms p50 / p95 / max | ours ms p50 / p95 / max | ours bound_hit |
|---|---|---|---|---|---|---|---|
| random | 500 | 87.6% → 1.6% | 2.83 → 1.02 | 25.6 → 17.8 | 0.05 / 0.07 / 0.21 | 0.27 / 0.38 / 0.75 | 0.0% |
| split-prone | 500 | 86.8% → 0.0% | 2.76 → 1.00 | 20.9 → 13.9 | 0.05 / 0.06 / 0.07 | 0.27 / 0.36 / 0.41 | 0.0% |

- Stock: the `flash` scenario as found in the database (1250 stock rows). Every cart
  is allocated against the same full stock; nothing is reserved between carts.
- random: 2-5 random SKUs, qty 1 (one line in four asks for 2), random ship-to within ~25 km.
- split-prone: one warehouse picked at random; 2-5 SKUs it holds, qty 1, random ship-to.
  One shipment is always possible, but nearer stores often hold single lines.
- Greedy = per line, the nearest node that can supply the full qty.
- Distance = sum over shipping nodes of node → ship-to (haversine). Fewer shipments can mean
  more kilometres: shipments come first in the comparison key.
- Times are wall-clock per cart in this process; ours includes building the explanation.
- Carts skipped as unfillable: random 0, split-prone 0.
