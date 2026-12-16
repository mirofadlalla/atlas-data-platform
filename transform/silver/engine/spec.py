"""Declarative Silver specs: what a dataset's cleaning rules are, independent of Spark.

A ``DatasetSpec`` comes from a domain pack (YAML) or is generated from an approved
contract. The compiler turns it into the existing ``QualityRule`` objects, so the
quality, quarantine, deduplication and accounting code is shared and unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import os

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[3]
PACKS_DIR = Path(__file__).resolve().parents[1] / "packs"   # named packs; none ship by default
PACK_ENV_VAR = "ATLAS_DOMAIN_PACK"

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
class ColumnSpec:
    """A typed column a pack declares for a dataset (SQL type name, e.g. ``DECIMAL(18,2)``)."""

    name: str
    type: str
    required: bool = True
    allow_missing_as_null: bool = False


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    key_columns: Tuple[str, ...] = ()
    rules: Tuple[RuleSpec, ...] = ()
    lowercase_cols: Tuple[str, ...] = ()
    uppercase_cols: Tuple[str, ...] = ()
    tie_breakers: Tuple[str, ...] = ()
    pack: Optional[str] = None
    columns: Tuple[ColumnSpec, ...] = ()   # typed schema declared by a pack; empty = no typing imposed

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


def _column_from_dict(raw: Dict[str, Any]) -> ColumnSpec:
    optional = bool(raw.get("optional", False))
    return ColumnSpec(
        name=raw["name"],
        type=str(raw["type"]).upper(),
        required=not optional,
        allow_missing_as_null=optional,
    )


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


def resolve_pack_path(source: str, packs_dir: Optional[Path] = None) -> Path:
    """A pack is a YAML file: given as a path (absolute, or relative to the cwd or the project
    root) or as a bare name looked up in ``packs_dir`` (default ``transform/silver/packs``)."""
    looks_like_path = any(sep in source for sep in ("/", "\\")) or source.lower().endswith((".yaml", ".yml"))
    if not looks_like_path:
        path = (packs_dir or PACKS_DIR) / f"{source}.yaml"
        if not path.is_file():
            raise FileNotFoundError(f"Domain pack '{source}' not found at {path}")
        return path
    candidate = Path(source)
    options = [candidate] if candidate.is_absolute() else [Path.cwd() / candidate, PROJECT_ROOT / candidate]
    for option in options:
        if option.is_file():
            return option
    raise FileNotFoundError(f"Domain pack file not found: {source} (tried {', '.join(str(o) for o in options)})")


def domain_pack_from_env() -> Dict[str, DatasetSpec]:
    """Packs are opt-in: ``ATLAS_DOMAIN_PACK`` is empty/``none`` by default, so no dataset name
    carries built-in behaviour. A value that cannot be loaded is an error, never a silent default."""
    value = os.getenv(PACK_ENV_VAR, "").strip()
    if not value or value.lower() == "none":
        return {}
    return load_pack(value)


def load_pack(source: str, packs_dir: Optional[Path] = None) -> Dict[str, DatasetSpec]:
    """Load a domain pack YAML into ``{dataset: DatasetSpec}``."""
    name = Path(source).stem
    path = resolve_pack_path(source, packs_dir)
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
            columns=tuple(_column_from_dict(c) for c in body.get("columns", [])),
        )
    return specs
