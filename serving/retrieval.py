"""Find the part of a tenant's catalog a question needs.

A tenant with hundreds of columns cannot go into a prompt. ``LexicalRetriever`` scores
tables and columns by name, synonym, description and category-value matches and returns a
small slice with join paths. The ``Retriever`` interface lets an embedding retriever (the
plan names Qdrant) replace it later without changing the agent tools.
"""

from __future__ import annotations

from collections import deque
import re
from typing import Any, Dict, List, Optional, Protocol, Set, Tuple

STOPWORDS = {
    "the", "a", "an", "of", "in", "on", "for", "to", "by", "and", "or", "is", "are", "was", "were", "be",
    "what", "which", "who", "how", "many", "much", "show", "me", "give", "list", "get", "all", "each",
    "per", "with", "from", "that", "this", "my", "our", "total", "number", "count", "average", "top",
}


def _tokens(text: str) -> List[str]:
    out = []
    for t in re.split(r"[^\w]+|_", text.lower()):
        if t and t not in STOPWORDS:
            out.append(t[:-1] if len(t) > 3 and t.endswith("s") and not t.endswith("ss") else t)
    return out


class Retriever(Protocol):
    def slice(self, catalog: Dict[str, Any], question: str, max_tables: int = 4) -> Dict[str, Any]: ...


class LexicalRetriever:
    def slice(self, catalog: Dict[str, Any], question: str, max_tables: int = 4) -> Dict[str, Any]:
        q_tokens = set(_tokens(question))
        q_lower = question.lower()
        table_scores: Dict[str, float] = {}
        column_scores: Dict[Tuple[str, str], float] = {}
        value_matches: List[Dict[str, str]] = []

        for tname, ds in catalog["datasets"].items():
            score = 3.0 * len(q_tokens & set(_tokens(tname))) + 1.0 * len(q_tokens & set(_tokens(ds["description"])))
            for col in ds["columns"]:
                cscore = 3.0 * len(q_tokens & set(_tokens(col["name"])))
                cscore += 2.5 * len(q_tokens & {_s for syn in col["synonyms"] for _s in _tokens(syn)})
                cscore += 0.5 * len(q_tokens & set(_tokens(col["description"])))
                for value in col.get("top_values", []):
                    v = value.lower()
                    if len(v) > 1 and re.search(rf"(?<!\w){re.escape(v)}(?!\w)", q_lower):
                        cscore += 5.0
                        value_matches.append({"table": tname, "column": col["name"], "value": value})
                if cscore:
                    column_scores[(tname, col["name"])] = cscore
                    score += min(cscore, 6.0)
            if score:
                table_scores[tname] = score

        for m in catalog["metrics"]:
            if q_tokens & {_s for s in m["synonyms"] for _s in _tokens(s)} and m["dataset"] in table_scores:
                table_scores[m["dataset"]] += 1.0

        chosen = [t for t, _ in sorted(table_scores.items(), key=lambda kv: -kv[1])[:max_tables]]
        chosen = self._connect(catalog, chosen)

        tables = []
        for t in chosen:
            ds = catalog["datasets"][t]
            ranked = sorted(ds["columns"], key=lambda c: -column_scores.get((t, c["name"]), 0))
            keys = {c for c in ds["grain"]} | {r["child_column"] for r in catalog["relationships"] if r["child"] == t} | {
                r["parent_column"] for r in catalog["relationships"] if r["parent"] == t}
            keep = {c["name"] for c in ranked[:12]} | keys
            tables.append({
                "table": t, "kind": ds["kind"], "description": ds["description"], "grain": ds["grain"],
                "row_count": ds["row_count"], "freshness": ds["freshness"],
                "columns": [c for c in ds["columns"] if c["name"] in keep and not c["restricted"]],
                "restricted_columns": [c["name"] for c in ds["columns"] if c["restricted"]],
            })
        rels = [r for r in catalog["relationships"] if r["child"] in chosen and r["parent"] in chosen]
        metrics = [m for m in catalog["metrics"] if m["dataset"] in chosen]
        assumptions = [
            f"{t['table']}.{c['name']} is assumed to be '{c['role']}' (confidence {c['confidence']})"
            for t in tables for c in t["columns"] if c["assumed"]
        ]
        return {"tables": tables, "relationships": rels, "metrics": metrics, "value_matches": value_matches, "assumptions": assumptions}

    @staticmethod
    def _connect(catalog: Dict[str, Any], chosen: List[str]) -> List[str]:
        """Add the intermediate tables needed to join the chosen ones (shortest path over relationships)."""
        if len(chosen) < 2:
            return chosen
        graph: Dict[str, Set[str]] = {}
        for r in catalog["relationships"]:
            graph.setdefault(r["child"], set()).add(r["parent"])
            graph.setdefault(r["parent"], set()).add(r["child"])
        result = list(chosen)
        for target in chosen[1:]:
            path = LexicalRetriever._path(graph, chosen[0], target)
            for node in path or []:
                if node not in result:
                    result.append(node)
        return result

    @staticmethod
    def _path(graph: Dict[str, Set[str]], start: str, goal: str) -> Optional[List[str]]:
        queue, seen = deque([[start]]), {start}
        while queue:
            path = queue.popleft()
            if path[-1] == goal:
                return path
            for nxt in sorted(graph.get(path[-1], ())):
                if nxt not in seen:
                    seen.add(nxt)
                    queue.append(path + [nxt])
        return None
