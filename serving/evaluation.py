"""Evaluation harness: find confidently wrong answers before a tenant's users do.

Questions are generated from a tenant's catalog (row counts, sums, counts by category,
monthly trends). Each has the SQL that runs on the *served* ClickHouse objects (tables and
rollups) and an independently written SQL that runs on the Silver data (DuckDB over the
Silver Parquet). A mismatch means a bad load, a wrong rollup or a wrong role. Accuracy per
tenant is the tracked metric; run it on every contract change.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import math
from typing import Any, Callable, Dict, List, Sequence

from serving.ddl import CATEGORY_ROLES, MEASURE_ROLES, q, safe_name


@dataclass
class EvalQuestion:
    kind: str
    question: str
    served_sql: str      # runs on ClickHouse (tables/rollups)
    expected_sql: str    # independent SQL on Silver data (DuckDB)
    tolerance: float = 1e-6


@dataclass
class EvalReport:
    tenant_id: str
    results: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def passed(self) -> int:
        return sum(1 for r in self.results if r["passed"])

    @property
    def accuracy(self) -> float:
        return self.passed / self.total if self.total else 1.0


def generate_questions(catalog: Dict[str, Any], max_questions: int = 60) -> List[EvalQuestion]:
    out: List[EvalQuestion] = []
    rollups = {(m["dataset"], m["dimension"]): m for m in catalog["metrics"]}
    for name, ds in catalog["datasets"].items():
        t = q(name)
        out.append(EvalQuestion("row_count", f"How many rows are in {name}?",
                                f"SELECT count() AS v FROM {t}", f"SELECT count(*) AS v FROM {t}"))
        cols = [c for c in ds["columns"] if not c["restricted"]]
        measures = [c for c in cols if c["role"] in MEASURE_ROLES]
        cats = [c for c in cols if c["role"] in CATEGORY_ROLES]
        daily = rollups.get((name, None))

        for m in measures[:3]:
            mc = q(m["name"])
            out.append(EvalQuestion("sum", f"What is the total {m['name']} in {name}?",
                                    f"SELECT sum({mc}) AS v FROM {t}",
                                    f"SELECT sum(CAST({mc} AS DOUBLE)) AS v FROM {t}"))
            if daily:
                out.append(EvalQuestion("rollup_sum", f"What is the total {m['name']} in {name} by day, summed?",
                                        f"SELECT sum({q('sum_' + safe_name(m['name']))}) AS v FROM {q(daily['table'])}",
                                        f"SELECT sum(CAST({mc} AS DOUBLE)) AS v FROM {t} WHERE {q(ds['temporal_column'])} IS NOT NULL"))
        if cats:
            c = q(cats[0]["name"])
            out.append(EvalQuestion("count_by_category", f"How many {name} per {cats[0]['name']}?",
                                    f"SELECT {c} AS k, count() AS v FROM {t} WHERE {c} IS NOT NULL GROUP BY k ORDER BY k",
                                    f"SELECT {c} AS k, count(*) AS v FROM {t} WHERE {c} IS NOT NULL GROUP BY 1 ORDER BY 1"))
        if daily and measures:
            sm, mc, tc = q("sum_" + safe_name(measures[0]["name"])), q(measures[0]["name"]), q(ds["temporal_column"])
            out.append(EvalQuestion("monthly_trend", f"What is the monthly {measures[0]['name']} trend in {name}?",
                                    f"SELECT toString(toStartOfMonth(day)) AS k, sum({sm}) AS v FROM {q(daily['table'])} GROUP BY k ORDER BY k",
                                    f"SELECT CAST(CAST(date_trunc('month', CAST({tc} AS DATE)) AS DATE) AS VARCHAR) AS k, "
                                    f"sum(CAST({mc} AS DOUBLE)) AS v FROM {t} WHERE {tc} IS NOT NULL GROUP BY 1 ORDER BY 1"))
    return out[:max_questions]


def _norm(value: Any) -> Any:
    if isinstance(value, (int, float)) or hasattr(value, "quantize"):
        return float(value)
    return None if value is None else str(value)


def _equal(a: Sequence[Sequence[Any]], b: Sequence[Sequence[Any]], tol: float) -> bool:
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False
        for x, y in zip(ra, rb):
            x, y = _norm(x), _norm(y)
            if isinstance(x, float) and isinstance(y, float):
                if not math.isclose(x, y, rel_tol=tol, abs_tol=tol):
                    return False
            elif x != y:
                return False
    return True


def run_evaluation(
    tenant_id: str,
    questions: List[EvalQuestion],
    served_query: Callable[[str], Sequence[Sequence[Any]]],
    expected_query: Callable[[str], Sequence[Sequence[Any]]],
) -> EvalReport:
    report = EvalReport(tenant_id)
    for item in questions:
        try:
            got, want = list(served_query(item.served_sql)), list(expected_query(item.expected_sql))
            passed = _equal(got, want, item.tolerance)
            detail = "" if passed else f"served={got[:3]} expected={want[:3]}"
        except Exception as exc:  # noqa: BLE001
            passed, detail = False, f"error: {str(exc)[:200]}"
        report.results.append({"kind": item.kind, "question": item.question, "passed": passed, "detail": detail})
    return report
