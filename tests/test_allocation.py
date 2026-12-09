"""Allocator: exactness against brute force, never worse than greedy, the worked examples."""
from __future__ import annotations

from itertools import combinations

from hypothesis import given, settings, strategies as st

from app.allocation import explain, greedy_nearest, offers_from_input, solve


def brute_force(demand, offers, dist):
    """Independent oracle: try every node subset, smallest size first."""
    nodes = sorted(offers)
    for k in range(1, len(nodes) + 1):
        best = None
        for combo in combinations(nodes, k):
            if all(sum(offers[n].get(s, 0) for n in combo) >= q for s, q in demand.items()):
                key = (sum(dist[n] for n in combo), tuple(sorted(combo)))
                best = key if best is None or key < best else best
        if best:
            return k, best[0], best[1]
    return None


def check_plan_is_valid(plan, demand, offers):
    shipped: dict[str, int] = {}
    for s in plan.shipments:
        assert s.items, "a shipment with no items"
        for sku, qty in s.items:
            assert 0 < qty <= offers[s.node_id].get(sku, 0), "took more than the node offers"
            shipped[sku] = shipped.get(sku, 0) + qty
    assert shipped == {k: v for k, v in demand.items() if v}, "plan does not ship exactly the demand"


# ---------------------------------------------------------------- worked examples from the brief

def test_fewest_shipments_beats_nearest_node_greedy():
    demand = {"A": 1, "B": 1, "C": 1}
    offers = {"W1": {"A": 5, "B": 5}, "S7": {"C": 5}, "W2": {"A": 5, "B": 5, "C": 5}}
    dist = {"W1": 10_000, "S7": 5_000, "W2": 40_000}

    plan = solve(demand, offers, dist)
    greedy = greedy_nearest(demand, offers, dist)

    assert plan.node_ids == ("W2",)
    assert plan.stats.optimal
    assert set(greedy.node_ids) == {"W1", "S7"}        # the wrong answer the brief warns about
    assert plan.shipment_count < greedy.shipment_count


def test_safety_stock_is_not_offered_online():
    # S7 has 3 of A but safety stock 2: only 1 usable online, so 2 units must come from elsewhere.
    alloc_input = {"demand": {"A": 2}, "nodes": {
        "S7": {"distance_m": 5_000, "stock": {"A": [3, 2]}},
        "W1": {"distance_m": 30_000, "stock": {"A": [10, 0]}},
    }}
    demand, offers, dist = offers_from_input(alloc_input)
    assert offers["S7"]["A"] == 1
    assert solve(demand, offers, dist).node_ids == ("W1",)


def test_line_is_split_when_no_single_node_has_enough():
    plan = solve({"A": 5}, {"S1": {"A": 2}, "S2": {"A": 3}, "S3": {"A": 1}},
                 {"S1": 1_000, "S2": 2_000, "S3": 500})
    assert set(plan.node_ids) == {"S1", "S2"}
    check_plan_is_valid(plan, {"A": 5}, {"S1": {"A": 2}, "S2": {"A": 3}, "S3": {"A": 1}})


def test_infeasible_returns_none():
    assert solve({"A": 3}, {"S1": {"A": 1}, "S2": {"A": 1}}, {"S1": 1, "S2": 2}) is None


def test_ties_are_broken_deterministically_by_node_id():
    offers = {"S2": {"A": 1}, "S1": {"A": 1}, "S3": {"A": 1}}
    dist = {"S1": 1_000, "S2": 1_000, "S3": 1_000}
    results = {solve({"A": 1}, offers, dist).node_ids for _ in range(1000)}
    assert results == {("S1",)}


def test_budget_exhaustion_still_returns_a_valid_plan():
    offers = {f"S{i}": {"A": 1, "B": 1 if i % 3 == 0 else 0, "C": 1 if i % 5 == 0 else 0} for i in range(60)}
    dist = {n: 1_000 + i * 137 for i, n in enumerate(sorted(offers))}
    demand = {"A": 4, "B": 3, "C": 3}
    plan = solve(demand, offers, dist, max_expansions=5)
    assert plan is not None and plan.stats.optimal is False
    check_plan_is_valid(plan, demand, offers)


def test_explanation_says_why_the_nearer_nodes_lost():
    alloc_input = {"demand": {"A": 1, "B": 1, "C": 1}, "nodes": {
        "W1": {"distance_m": 10_000, "stock": {"A": [5, 0], "B": [5, 0]}},
        "S7": {"distance_m": 5_000, "stock": {"C": [5, 0]}},
        "S9": {"distance_m": 2_000, "stock": {"A": [2, 2]}},
        "W2": {"distance_m": 40_000, "stock": {"A": [5, 0], "B": [5, 0], "C": [5, 0]}},
    }}
    d, o, dist = offers_from_input(alloc_input)
    chosen = solve(d, o, dist)
    out = explain(alloc_input, chosen)
    reasons = {n["node_id"]: n for n in out["nodes"]}
    assert reasons["W2"]["decision"] == "chosen"
    assert "2 shipments instead of 1" in reasons["W1"]["reason"]
    assert "2 shipments instead of 1" in reasons["S7"]["reason"]
    assert "safety stock" in reasons["S9"]["reason"]
    assert out["replay_matches_recorded_plan"] is True
    assert "greedy would use 2 shipment(s)" in out["verdict"]


# ---------------------------------------------------------------- property tests

@st.composite
def instances(draw):
    skus = ["A", "B", "C", "D"][: draw(st.integers(1, 4))]
    demand = {s: draw(st.integers(1, 3)) for s in skus}
    n_nodes = draw(st.integers(1, 7))
    offers, dist = {}, {}
    for i in range(n_nodes):
        node = f"N{i}"
        offers[node] = {s: draw(st.integers(0, 3)) for s in skus}
        dist[node] = draw(st.integers(1, 12)) * 1_000   # coarse values => plenty of ties
    return demand, offers, dist


@settings(max_examples=400, deadline=None)
@given(instances())
def test_solver_matches_brute_force_optimum(inst):
    demand, offers, dist = inst
    plan = solve(demand, offers, dist)
    oracle = brute_force(demand, offers, dist)
    if oracle is None:
        assert plan is None
        return
    k, total, nodes = oracle
    assert plan.stats.optimal
    assert (plan.shipment_count, plan.total_distance_m, tuple(sorted(plan.node_ids))) == (k, total, nodes)
    check_plan_is_valid(plan, demand, offers)


@settings(max_examples=400, deadline=None)
@given(instances())
def test_solver_is_never_worse_than_greedy(inst):
    demand, offers, dist = inst
    plan, greedy = solve(demand, offers, dist), greedy_nearest(demand, offers, dist)
    assert (plan is None) == (greedy is None)
    if plan:
        assert (plan.shipment_count, plan.total_distance_m) <= (greedy.shipment_count, greedy.total_distance_m)
