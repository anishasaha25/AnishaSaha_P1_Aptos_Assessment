"""Fulfilment-node selection (pure functions, no I/O).

Objective, compared lexicographically:
    1. fewest shipments (distinct nodes)
    2. shortest total distance (sum of node -> customer distance, integer metres)
    3. smallest sorted tuple of node ids          (only so ties are deterministic)

Why not greedy: "nearest node per line" happily splits an order across
W1 + S7 when W2 could ship everything in one parcel. Choosing the node set is
a set-cover problem, so we search it exactly with branch-and-bound:

  * candidates: nodes that can supply at least one unit of a cart SKU
  * dominance:  drop node A if a no-farther node B fully covers every SKU A has
                (any plan using A is never better than the same plan using B)
  * iterative deepening on k = 1, 2, ... shipments: the first k with a feasible
    node set is the minimum, so we never explore k+1
  * inside one k: DFS over nodes in distance order;
      - a node is only added if it supplies something still missing
      - stop the loop once partial distance + next distance > best found
        (nodes are sorted, so every later node is worse)
      - prune when the remaining demand exceeds what later nodes can supply
  * bound: at most `max_expansions` DFS nodes or `time_budget_ms`, whichever
    comes first. Past that we return the best plan found so far (still the
    minimum k, since every smaller k was exhausted) or fall back to greedy,
    and mark the result optimal=False.

A line may be split across nodes when no chosen node has the full quantity.
"""
from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import asdict, dataclass, field

Demand = dict[str, int]                 # sku -> units wanted
Offers = dict[str, dict[str, int]]      # node -> sku -> units usable for online orders
Distances = dict[str, int]              # node -> metres to the customer


@dataclass(frozen=True)
class Shipment:
    node_id: str
    distance_m: int
    items: tuple[tuple[str, int], ...]  # (sku, qty), sorted by sku


@dataclass(frozen=True)
class SearchStats:
    candidates: int        # nodes holding any cart SKU
    after_dominance: int   # nodes left after dominance pruning
    expansions: int        # DFS nodes visited
    optimal: bool          # False if the search budget ran out
    elapsed_ms: float


@dataclass(frozen=True)
class Plan:
    shipments: tuple[Shipment, ...]
    stats: SearchStats | None = None

    @property
    def shipment_count(self) -> int:
        return len(self.shipments)

    @property
    def total_distance_m(self) -> int:
        return sum(s.distance_m for s in self.shipments)

    @property
    def node_ids(self) -> tuple[str, ...]:
        return tuple(s.node_id for s in self.shipments)

    def lines(self) -> list[tuple[str, str, int]]:
        """(sku, node_id, qty) sorted by (sku, node) — the lock order used by inventory.hold."""
        return sorted((sku, s.node_id, qty) for s in self.shipments for sku, qty in s.items)

    def summary(self) -> dict:
        return {
            "shipments": self.shipment_count,
            "total_km": round(self.total_distance_m / 1000, 3),
            "optimal": self.stats.optimal if self.stats else None,
            "nodes": [
                {
                    "node_id": s.node_id,
                    "distance_km": round(s.distance_m / 1000, 3),
                    "items": [{"sku": sku, "qty": qty} for sku, qty in s.items],
                }
                for s in self.shipments
            ],
        }


@dataclass
class _Problem:
    skus: list[str]
    need: tuple[int, ...]
    cap: dict[str, tuple[int, ...]]          # node -> units it can give per sku (capped at need)
    ordered: list[str]                       # candidate nodes sorted by (distance, id)
    dominator: dict[str, str] = field(default_factory=dict)  # dropped node -> node that dominates it
    distance_m: Distances = field(default_factory=dict)


def _prepare(demand: Demand, offers: Offers, distance_m: Distances) -> _Problem | None:
    skus = sorted(s for s, q in demand.items() if q > 0)
    if not skus:
        raise ValueError("empty demand")
    need = tuple(demand[s] for s in skus)
    cap: dict[str, tuple[int, ...]] = {}
    for node, stock in offers.items():
        c = tuple(min(max(stock.get(s, 0), 0), need[t]) for t, s in enumerate(skus))
        if any(c):
            cap[node] = c
    for t in range(len(skus)):
        if sum(c[t] for c in cap.values()) < need[t]:
            return None  # not enough stock anywhere
    ordered = sorted(cap, key=lambda n: (distance_m[n], n))

    # Dominance via bitmasks: A is dominated by an earlier B if every SKU that A
    # touches is one B can ship in full.  Checking only against kept nodes is
    # enough because dominance is transitive.
    full_mask = {n: sum(1 << t for t, c in enumerate(cap[n]) if c == need[t]) for n in ordered}
    touch_mask = {n: sum(1 << t for t, c in enumerate(cap[n]) if c > 0) for n in ordered}
    dominator: dict[str, str] = {}
    kept: list[str] = []
    for n in ordered:
        for b in kept:
            if touch_mask[n] & ~full_mask[b] == 0:
                dominator[n] = b
                break
        else:
            kept.append(n)
    return _Problem(skus, need, cap, ordered, dominator, distance_m)


def _assign(p: _Problem, nodes: list[str], stats: SearchStats | None) -> Plan:
    """Turn a chosen node set into shipments: each SKU is filled nearest-node-first."""
    nodes = sorted(nodes, key=lambda n: (p.distance_m[n], n))
    items: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for t, sku in enumerate(p.skus):
        left = p.need[t]
        for n in nodes:
            take = min(left, p.cap[n][t])
            if take:
                items[n].append((sku, take))
                left -= take
            if not left:
                break
        assert left == 0, "assign called with an infeasible node set"
    shipments = tuple(
        Shipment(n, p.distance_m[n], tuple(items[n])) for n in nodes if items[n]
    )
    return Plan(shipments, stats)


def solve(
    demand: Demand,
    offers: Offers,
    distance_m: Distances,
    *,
    max_expansions: int = 200_000,
    time_budget_ms: float = 50.0,
    forced: str | None = None,
) -> Plan | None:
    """Best plan, or None if the demand cannot be met at all.

    `forced` pins one node into the plan; used to answer "why not node X?".
    """
    started = time.perf_counter()
    p = _prepare(demand, offers, distance_m)
    if p is None or (forced is not None and forced not in p.cap):
        return None

    pool = [n for n in p.ordered if n not in p.dominator and n != forced]
    dist = [distance_m[n] for n in pool]
    caps = [p.cap[n] for n in pool]
    m = len(p.skus)
    # suffix[i][t] = units of sku t available from pool[i:]
    suffix = [[0] * m for _ in range(len(pool) + 1)]
    for i in range(len(pool) - 1, -1, -1):
        for t in range(m):
            suffix[i][t] = suffix[i + 1][t] + caps[i][t]

    base_rem = list(p.need)
    base_dist = 0
    base_nodes: tuple[str, ...] = ()
    if forced is not None:
        base_rem = [max(r - c, 0) for r, c in zip(base_rem, p.cap[forced])]
        base_dist = distance_m[forced]
        base_nodes = (forced,)

    best_key: tuple[int, tuple[str, ...]] | None = None
    best_nodes: list[str] | None = None
    expansions = 0
    truncated = False
    deadline = started + time_budget_ms / 1000

    def dfs(start: int, chosen: list[int], rem: list[int], d_sum: int, slots: int) -> None:
        nonlocal best_key, best_nodes, expansions, truncated
        expansions += 1
        if expansions > max_expansions or (expansions & 1023 == 0 and time.perf_counter() > deadline):
            truncated = True
            return
        if not any(rem):
            names = base_nodes + tuple(pool[i] for i in chosen)
            key = (d_sum, tuple(sorted(names)))
            if best_key is None or key < best_key:
                best_key, best_nodes = key, list(names)
            return
        if slots == 0:
            return
        sup = suffix[start]
        for t in range(m):
            if rem[t] > sup[t]:
                return  # later nodes cannot cover what is missing
        for i in range(start, len(pool)):
            nd = d_sum + dist[i]
            if best_key is not None and nd > best_key[0]:
                break  # sorted by distance: every later node is worse too
            new_rem = [r - c if r > c else 0 for r, c in zip(rem, caps[i])]
            if new_rem == rem:
                continue  # contributes nothing that is still missing
            if slots == 1 and any(new_rem):
                continue  # last slot has to finish the order
            chosen.append(i)
            dfs(i + 1, chosen, new_rem, nd, slots - 1)
            chosen.pop()
            if truncated:
                return

    if not any(base_rem):
        best_nodes = list(base_nodes)
    else:
        for k in range(1, len(pool) + 1):
            dfs(0, [], base_rem, base_dist, k)
            if best_nodes is not None or truncated:
                break

    stats = SearchStats(
        candidates=len(p.ordered),
        after_dominance=len(p.ordered) - len(p.dominator),
        expansions=expansions,
        optimal=not truncated,
        elapsed_ms=round((time.perf_counter() - started) * 1000, 3),
    )
    if best_nodes is None:
        if forced is not None:
            return None
        fallback = greedy_nearest(demand, offers, distance_m)
        return Plan(fallback.shipments, stats) if fallback else None
    return _assign(p, best_nodes, stats)


def greedy_nearest(demand: Demand, offers: Offers, distance_m: Distances) -> Plan | None:
    """The naive baseline: for each line, the nearest node that has it (split if none has enough)."""
    remaining = {n: dict(s) for n, s in offers.items()}
    ordered = sorted(offers, key=lambda n: (distance_m[n], n))
    items: dict[str, dict[str, int]] = defaultdict(dict)
    for sku, qty in demand.items():
        if qty <= 0:
            continue
        whole = next((n for n in ordered if remaining[n].get(sku, 0) >= qty), None)
        sources = [whole] if whole else ordered
        left = qty
        for n in sources:
            take = min(left, max(remaining[n].get(sku, 0), 0))
            if take:
                remaining[n][sku] -= take
                items[n][sku] = items[n].get(sku, 0) + take
                left -= take
            if not left:
                break
        if left:
            return None
    nodes = sorted(items, key=lambda n: (distance_m[n], n))
    return Plan(tuple(Shipment(n, distance_m[n], tuple(sorted(items[n].items()))) for n in nodes))


# ---------------------------------------------------------------------------
# Explanation ("why this node?")
# ---------------------------------------------------------------------------

def offers_from_input(alloc_input: dict) -> tuple[Demand, Offers, Distances]:
    """Rebuild solver input from the snapshot stored with a reservation.

    alloc_input = {"demand": {sku: qty},
                   "nodes": {node: {"distance_m": int, "stock": {sku: [available, safety]}}}}
    """
    demand = dict(alloc_input["demand"])
    offers: Offers = {}
    distances: Distances = {}
    for node, info in alloc_input["nodes"].items():
        distances[node] = info["distance_m"]
        offers[node] = {sku: max(av - safety, 0) for sku, (av, safety) in info["stock"].items()}
    return demand, offers, distances


def explain(alloc_input: dict, chosen: Plan, *, max_rejected: int = 8, **budget) -> dict:
    """Explain a decision from the exact input the optimiser saw at reservation time."""
    demand, offers, distances = offers_from_input(alloc_input)
    p = _prepare(demand, offers, distances)
    greedy = greedy_nearest(demand, offers, distances)
    replay = solve(demand, offers, distances, **budget)
    chosen_ids = set(chosen.node_ids)
    farthest_chosen = max((s.distance_m for s in chosen.shipments), default=0)
    k, total = chosen.shipment_count, chosen.total_distance_m

    nodes_out = []
    for s in chosen.shipments:
        others = chosen.shipment_count - 1
        nodes_out.append({
            "node_id": s.node_id,
            "decision": "chosen",
            "distance_km": round(s.distance_m / 1000, 3),
            "ships": [{"sku": sku, "qty": qty} for sku, qty in s.items],
            "reason": (
                f"ships everything in a single shipment ({total / 1000:.1f} km)"
                if others == 0 else
                f"with {others} other node(s) this is a {k}-shipment plan, the fewest possible; "
                f"among those it has the shortest total distance ({total / 1000:.1f} km)"
            ),
        })

    rejected = 0
    for node in sorted(alloc_input["nodes"], key=lambda n: (distances[n], n)):
        if node in chosen_ids:
            continue
        if distances[node] > farthest_chosen or rejected >= max_rejected:
            break
        rejected += 1
        nodes_out.append({
            "node_id": node,
            "decision": "rejected",
            "distance_km": round(distances[node] / 1000, 3),
            "reason": _why_not(node, alloc_input, demand, offers, distances, p, k, total, budget),
        })

    return {
        "objective": "fewest shipments, then shortest total distance, then lowest node ids",
        "demand": demand,
        "plan": {**chosen.summary(), "optimal": replay.stats.optimal if replay and replay.stats else None},
        "greedy_baseline": greedy.summary() if greedy else None,
        "verdict": _verdict(chosen, greedy),
        "search": asdict(replay.stats) if replay and replay.stats else None,
        "replay_matches_recorded_plan": bool(replay) and replay.lines() == chosen.lines(),
        "nodes": nodes_out,
    }


def _why_not(node, alloc_input, demand, offers, distances, p, k, total, budget) -> str:
    stock = alloc_input["nodes"][node]["stock"]
    if not any(min(offers[node].get(s, 0), q) for s, q in demand.items()):
        parts = [f"{sku}: {av} on hand but safety stock is {sf}" for sku, (av, sf) in sorted(stock.items())]
        return "no units usable online (" + "; ".join(parts) + ")"
    if p is not None and node in p.dominator:
        return (f"dominated by {p.dominator[node]}: no farther away and can ship in full "
                f"every cart SKU this node has")
    alt = solve(demand, offers, distances, forced=node, **budget)
    if alt is None:
        return "cannot be part of any feasible plan"
    if alt.shipment_count > k:
        return f"any plan using it needs {alt.shipment_count} shipments instead of {k}"
    if alt.total_distance_m > total:
        return (f"best {k}-shipment plan using it travels {alt.total_distance_m / 1000:.1f} km "
                f"vs {total / 1000:.1f} km")
    return "ties on shipments and distance; lower node ids win the tie-break"


def _verdict(chosen: Plan, greedy: Plan | None) -> str:
    if greedy is None:
        return "greedy could not fill the order"
    g = f"{greedy.shipment_count} shipment(s), {greedy.total_distance_m / 1000:.1f} km ({'+'.join(greedy.node_ids)})"
    c = f"{chosen.shipment_count} shipment(s), {chosen.total_distance_m / 1000:.1f} km ({'+'.join(chosen.node_ids)})"
    if (greedy.shipment_count, greedy.total_distance_m) == (chosen.shipment_count, chosen.total_distance_m):
        return f"same as nearest-node greedy: {c}"
    return f"nearest-node greedy would use {g}; we use {c}"
