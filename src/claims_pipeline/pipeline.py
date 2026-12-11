"""Glue: run one dataset through contract -> rules -> split.  Used by the Databricks
notebooks AND by the local test runner, so what you test is what you run."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import cleaning as C
from .errors import CATALOG, PipelineError

DEFAULT_RULES_PATH = "config/business_rules.json"


@dataclass
class DatasetResult:
    dataset: str
    valid: DataFrame
    quarantine: DataFrame
    report: dict = field(default_factory=dict)


def load_contracts(contracts_dir: str, only: Optional[List[str]] = None) -> Dict[str, dict]:
    out = {}
    for fn in sorted(os.listdir(contracts_dir)):
        if fn.endswith(".json"):
            c = C.load_contract(os.path.join(contracts_dir, fn))
            if only is None or c["dataset"] in only:
                out[c["dataset"]] = c
    if only:
        missing = [d for d in only if d not in out]
        if missing:
            raise PipelineError("E003", f"no contract found for dataset(s) {missing} in {contracts_dir}")
    return out


def dependency_order(contracts: Dict[str, dict]) -> List[str]:
    """Topological order from `references` + `depends_on` in the contracts (no hardcoded order)."""
    deps = {}
    for name, c in contracts.items():
        d = {r["dataset"] for r in c.get("references", [])} | set(c.get("depends_on", []))
        deps[name] = {x for x in d if x in contracts and x != name}
        unknown = {x for x in d if x not in contracts}
        if unknown:
            raise PipelineError("E003", f"{name} depends on dataset(s) without a contract: {sorted(unknown)}")
    order, done = [], set()
    while len(order) < len(deps):
        ready = sorted(n for n, d in deps.items() if n not in done and d <= done)
        if not ready:
            raise PipelineError("E003", f"circular dataset dependencies among {sorted(set(deps) - done)}")
        order += ready
        done |= set(ready)
    return order


def load_rules(path: str, override_json: str = "") -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        rules = json.load(fh)
    if override_json and override_json.strip() not in ("", "{}"):
        try:
            ov = json.loads(override_json)
        except json.JSONDecodeError as ex:
            raise PipelineError("E003", f"rules_override is not valid JSON: {ex}")
        for k, v in ov.items():
            if isinstance(v, dict) and isinstance(rules.get(k), dict):
                rules[k].update(v)
            else:
                rules[k] = v
    return rules


def input_row_count_expr(contract: dict):
    """Rows that count as records at bronze (blank JSON lines are not records)."""
    if contract["format"] == "json_lines":
        return F.trim(F.col(contract.get("text_column", "raw_line"))) != ""
    return F.lit(True)


def process_dataset(bronze: DataFrame, contract: dict, refs: Dict[str, DataFrame],
                    run_id: str, batch_id: str) -> DatasetResult:
    """bronze (all strings) -> (valid typed silver, quarantine) for one dataset."""
    df, report = C.apply_contract(bronze, contract)
    df = C.apply_row_rules(df, contract.get("row_rules", []))
    for ref in contract.get("references", []):
        if ref["dataset"] not in refs:
            raise PipelineError("E003", f"{contract['dataset']} needs reference dataset '{ref['dataset']}' to be processed first")
        df = C.flag_orphans(df, ref["column"], refs[ref["dataset"]], ref["ref_column"], ref["code"])
    dd = contract.get("dedupe")
    if dd:
        df = C.flag_duplicates(df, dd["keys"], dd.get("keep", "first"), dd.get("on_duplicate", "quarantine"))
    valid, bad = C.split_valid_invalid(df)
    q = C.to_quarantine(bad, contract["dataset"], run_id, batch_id)
    valid = valid.drop("_errors", "_raw_record")
    return DatasetResult(contract["dataset"], valid, q, report)


def check_reconciliation(dataset: str, bronze_rows: int, valid: int, quarantined: int, on_duplicate: str) -> int:
    """bronze == valid + quarantined + superseded.  Returns superseded; raises E902 if rows vanished."""
    superseded = bronze_rows - valid - quarantined
    if superseded < 0 or (on_duplicate == "quarantine" and superseded != 0):
        raise PipelineError("E902", f"{dataset}: bronze={bronze_rows} valid={valid} quarantined={quarantined} superseded={superseded}")
    return superseded


def check_reject_threshold(dataset: str, bronze_rows: int, quarantined: int, rules: dict) -> float:
    limits = rules.get("max_reject_pct", {})
    limit = float(limits.get(dataset, limits.get("default", 100.0)))
    pct = (100.0 * quarantined / bronze_rows) if bronze_rows else 0.0
    if pct > limit:
        raise PipelineError("E901", f"{dataset}: {quarantined}/{bronze_rows} rows rejected = {pct:.2f}% > allowed {limit}%")
    return pct
