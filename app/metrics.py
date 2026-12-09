"""Per-replica counters, exposed in Prometheus text format at GET /metrics."""
from __future__ import annotations

from collections import Counter

_counters: Counter[str] = Counter()


def inc(name: str, amount: int = 1, **labels: str) -> None:
    if labels:
        name += "{" + ",".join(f'{k}="{v}"' for k, v in sorted(labels.items())) + "}"
    _counters[name] += amount


def render(replica_id: str) -> str:
    lines = [f'replica_info{{replica="{replica_id}"}} 1']
    lines += [f"{k} {v}" for k, v in sorted(_counters.items())]
    return "\n".join(lines) + "\n"
