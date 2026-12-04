"""Pure helpers of the hot-SKU path (no database)."""
from app.domain.inventory import even_split, take_in_shard_order
from harness.datagen import split_evenly


def rows(*available: int) -> list[dict]:
    return [{"shard": shard, "available": units} for shard, units in enumerate(available)]


def test_take_in_shard_order_fills_from_the_lowest_shard():
    assert take_in_shard_order(rows(10, 10, 10), 25) == [(0, 10), (1, 10), (2, 5)]
    assert take_in_shard_order(rows(3, 4), 7) == [(0, 3), (1, 4)]


def test_take_in_shard_order_stops_once_qty_is_met():
    assert take_in_shard_order(rows(5, 9, 9), 5) == [(0, 5)]


def test_take_in_shard_order_refuses_when_the_pair_holds_too_little():
    assert take_in_shard_order(rows(1, 1), 3) is None
    assert take_in_shard_order([], 1) is None


def test_even_split_keeps_every_unit_and_differs_by_at_most_one():
    for total in (0, 1, 7, 5000, 5003):
        for count in (1, 3, 8, 64):
            parts = even_split(total, count)
            assert len(parts) == count and sum(parts) == total
            assert max(parts) - min(parts) <= 1
            assert parts == sorted(parts, reverse=True)


def test_seeding_and_rebalance_split_alike():
    assert all(split_evenly(t, c) == even_split(t, c) for t in range(40) for c in range(1, 10))
