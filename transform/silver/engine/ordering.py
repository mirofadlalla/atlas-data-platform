"""Dataset execution order and failure blast radius, derived from foreign-key rules."""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Sequence, Set

from transform.silver.engine.spec import DatasetSpec

LEGACY_ORDER = ("customers", "products", "orders", "order_items", "returns")


def execution_order(dataset_names: Sequence[str], specs: Optional[Dict[str, DatasetSpec]]) -> List[str]:
    """Parents before children (Kahn's algorithm). Ties follow the legacy order, then name,
    so e-commerce tenants keep exactly the order they had. A cycle falls back to that tie order."""
    rank = {n: i for i, n in enumerate(LEGACY_ORDER)}
    tie = lambda n: (rank.get(n, len(rank)), n)  # noqa: E731
    names = sorted(dataset_names, key=tie)
    if not specs:
        return names

    present = set(names)
    parents: Dict[str, Set[str]] = {
        n: ({p for p in specs[n].parents if p in present and p != n} if n in specs else set()) for n in names
    }
    ordered: List[str] = []
    remaining = list(names)
    while remaining:
        ready = [n for n in remaining if parents[n] <= set(ordered)]
        if not ready:
            ordered.extend(remaining)  # cycle: keep deterministic order rather than fail
            break
        nxt = min(ready, key=tie)
        ordered.append(nxt)
        remaining.remove(nxt)
    return ordered


def failed_parents(dataset: str, specs: Optional[Dict[str, DatasetSpec]], failed: Iterable[str]) -> List[str]:
    """Parents of ``dataset`` that failed, so only the affected children are held."""
    if not specs or dataset not in specs:
        return []
    failed_set = set(failed)
    return [p for p in specs[dataset].parents if p in failed_set]
