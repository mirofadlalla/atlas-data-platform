"""Declarative Silver specs: what a dataset's cleaning rules are, independent of Spark.

A ``DatasetSpec`` comes from a domain pack (YAML) or is generated from an approved
contract. The compiler turns it into the existing ``QualityRule`` objects, so the
quality, quarantine, deduplication and accounting code is shared and unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

PACKS_DIR = Path(__file__).resolve().parents[1] / "packs"
DEFAULT_PACK = "ecommerce"

RULE_TYPES = {
    "required", "min_value", "value_range", "allowed_values", "pattern",
    "foreign_key", "cast_failed", "date_plausible",
}


@dataclass(frozen=True)
class RuleSpec:
    id: str
    type: str
    column: str
    reason: str = ""
    severity: str = "hard"   # hard: reject the row | soft: count only
    mode: str = "enforce"    # enforce | observe (observe is always counted only)
    params: Dict[str, Any] = field(default_factory=dict)

    @property
    def rejects(self) -> bool:
        return self.severity == "hard" and self.mode == "enforce"


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    key_columns: Tuple[str, ...] = ()
    rules: Tuple[RuleSpec, ...] = ()
    lowercase_cols: Tuple[str, ...] = ()
    uppercase_cols: Tuple[str, ...] = ()
    tie_breakers: Tuple[str, ...] = ()
    pack: Optional[str] = None

    @property
    def parents(self) -> List[str]:
        """Datasets this one references through foreign-key rules."""
        seen: List[str] = []
        for rule in self.rules:
            if rule.type == "foreign_key":
                parent = rule.params.get("parent")
                if parent and parent not in seen:
                    seen.append(parent)
        return seen


def _rule_from_dict(raw: Dict[str, Any]) -> RuleSpec:
    raw = dict(raw)
    rtype = raw.pop("type")
    if rtype not in RULE_TYPES:
        raise ValueError(f"unknown rule type '{rtype}' in rule {raw.get('id')}")
    rule_id = raw.pop("id")
    column = raw.pop("column")
    reason = raw.pop("reason", "")
    severity = raw.pop("severity", "hard")
    mode = raw.pop("mode", "enforce")
    return RuleSpec(rule_id, rtype, column, reason, severity, mode, raw)


def load_pack(name: str = DEFAULT_PACK, packs_dir: Optional[Path] = None) -> Dict[str, DatasetSpec]:
    """Load a domain pack YAML into ``{dataset: DatasetSpec}``."""
    path = (packs_dir or PACKS_DIR) / f"{name}.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    specs: Dict[str, DatasetSpec] = {}
    for dataset, body in doc["datasets"].items():
        specs[dataset] = DatasetSpec(
            name=dataset,
            key_columns=tuple(body.get("key", [])),
            rules=tuple(_rule_from_dict(r) for r in body.get("rules", [])),
            lowercase_cols=tuple(body.get("lowercase", [])),
            uppercase_cols=tuple(body.get("uppercase", [])),
            tie_breakers=tuple(body.get("tie_breakers", [])),
            pack=doc.get("pack", name),
        )
    return specs
