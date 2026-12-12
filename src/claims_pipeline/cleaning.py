"""Generic, contract-driven cleaning and validation.

Nothing in here knows about claims, members or providers. Everything comes from a
contract (contracts/<dataset>.json): column names, aliases, cleaning steps, types,
accepted date formats, patterns, allowed values, ranges and row rules.

Flow for one dataset:
    raw string DataFrame (bronze)
      -> extract_json_fields()            (JSON datasets only)
      -> apply_contract()                 clean + cast + validate, adds _errors / _warnings
      -> flag_duplicates()                key duplicates
      -> flag_orphans()                   referential checks
      -> apply_row_rules()                business rules written as SQL expressions
      -> split_valid_invalid()
Every problem is recorded as a struct(code, column, value). Nothing is dropped silently.
"""
from __future__ import annotations

import json
import re
from typing import Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .errors import CATALOG, ContractError

ERR_TYPE = "array<struct<code:string,column:string,value:string>>"


# --------------------------------------------------------------------------- #
# Names
# --------------------------------------------------------------------------- #
def normalize_name(name: str) -> str:
    """'  Claim ID ' / 'CLAIM-ID' / 'claimId' -> 'claim_id' (camelCase split too)."""
    n = name.replace("\ufeff", "").strip()
    n = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", n)
    n = re.sub(r"[^0-9a-zA-Z]+", "_", n).strip("_").lower()
    return n or "col"


def normalize_columns(df: DataFrame) -> DataFrame:
    """Rename every column to its normalised name (suffix _2, _3 on clashes)."""
    seen: Dict[str, int] = {}
    new = []
    for c in df.columns:
        if c.startswith("_"):  # lineage columns are left alone
            new.append(c)
            continue
        n = normalize_name(c)
        seen[n] = seen.get(n, 0) + 1
        new.append(n if seen[n] == 1 else f"{n}_{seen[n]}")
    return df.toDF(*new)


# --------------------------------------------------------------------------- #
# Contract loading / validation
# --------------------------------------------------------------------------- #
_ALLOWED_TYPES = {"string", "int", "date", "timestamp", "boolean", "array_string"}


def load_contract(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        contract = json.load(fh)
    validate_contract(contract, path)
    return contract


def validate_contract(contract: dict, label: str = "contract") -> None:
    for key in ("dataset", "format", "columns", "bronze_table", "silver_table"):
        if key not in contract:
            raise ContractError("E003", f"{label}: missing key '{key}'")
    names = set()
    for col in contract["columns"]:
        if "name" not in col or "type" not in col:
            raise ContractError("E003", f"{label}: column needs name and type: {col}")
        t = col["type"]
        if t not in _ALLOWED_TYPES and not t.startswith("decimal("):
            raise ContractError("E003", f"{label}: unsupported type {t} for {col['name']}")
        if col["name"] in names:
            raise ContractError("E003", f"{label}: duplicate column {col['name']}")
        names.add(col["name"])
    for k in contract.get("dedupe", {}).get("keys", []):
        if k not in names:
            raise ContractError("E003", f"{label}: dedupe key {k} is not a column")


# --------------------------------------------------------------------------- #
# Cleaning operations (applied in the order listed in the contract)
# --------------------------------------------------------------------------- #
def _clean(c: Column, ops: List[str]) -> Column:
    for op in ops:
        name, _, arg = op.partition(":")
        if name == "trim":
            c = F.trim(c)
        elif name == "upper":
            c = F.upper(c)
        elif name == "lower":
            c = F.lower(c)
        elif name == "title":
            c = F.initcap(c)
        elif name == "collapse_spaces":
            c = F.regexp_replace(c, r"\s+", " ")
        elif name == "remove_spaces":
            c = F.regexp_replace(c, r"\s+", "")
        elif name == "digits_only":
            c = F.regexp_replace(c, r"\D", "")
        elif name == "strip_prefix":
            c = F.regexp_replace(c, "(?i)^" + re.escape(arg), "")
        elif name == "money":
            # ₹, Rs., Rs, INR, thousands separators and spaces
            c = F.regexp_replace(c, r"(?i)(₹|rs\.?|inr)", "")
            c = F.regexp_replace(c, r"[,\s]", "")
        elif name == "icd10":
            # e11.9 / E119 / E11 .9  ->  E11.9 ; S83511A -> S83.511A
            c = F.regexp_replace(F.upper(c), r"[^A-Z0-9]", "")
            c = F.when(F.length(c) > 3, F.concat(F.substring(c, 1, 3), F.lit("."), F.substring(c, 4, 20))).otherwise(c)
        elif name == "null_tokens":
            # arg = comma list of tokens treated as null e.g. null_tokens:NULL,N/A,-
            toks = [t.strip().upper() for t in arg.split(",") if t.strip()]
            c = F.when(F.upper(c).isin(toks), F.lit(None)).otherwise(c)
        else:
            raise ContractError("E003", f"unknown cleaning op '{op}'")
    return c


def _to_date(c: Column, formats: List[str]) -> Column:
    parts = [F.try_to_timestamp(c, F.lit(f)).cast("date") for f in formats]
    return F.coalesce(*parts)


def _to_timestamp(c: Column, formats: List[str]) -> Column:
    return F.coalesce(*[F.try_to_timestamp(c, F.lit(f)) for f in formats])


def _typed(c: Column, spec: dict) -> Column:
    t = spec["type"]
    if t == "string":
        return c
    if t == "int":
        return c.try_cast("int")
    if t.startswith("decimal("):
        return c.try_cast(t)
    if t == "date":
        return _to_date(c, spec.get("formats", ["yyyy-MM-dd"]))
    if t == "timestamp":
        return _to_timestamp(c, spec.get("formats", ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd"]))
    if t == "boolean":
        true_v = [v.upper() for v in spec.get("true_values", ["Y", "YES", "TRUE", "1", "T"])]
        false_v = [v.upper() for v in spec.get("false_values", ["N", "NO", "FALSE", "0", "F"])]
        u = F.upper(c)
        return F.when(u.isin(true_v), F.lit(True)).when(u.isin(false_v), F.lit(False))
    raise ContractError("E003", f"unsupported type {t}")


def _err(code: str, column: str, value: Column) -> Column:
    return F.struct(F.lit(code).alias("code"), F.lit(column).alias("column"), value.cast("string").alias("value"))


# --------------------------------------------------------------------------- #
# JSON lines
# --------------------------------------------------------------------------- #
def extract_json_fields(df: DataFrame, contract: dict, text_col: str = "raw_line") -> DataFrame:
    """Parse one JSON document per row with VARIANT (schema-free).

    Corrupt lines do not stop the job: they get a E501 error and go to quarantine.
    A new or moved field only needs a `path` change in the contract.
    """
    if text_col not in df.columns:
        raise ContractError("E002", f"JSON dataset '{contract['dataset']}' has no column {text_col}")
    df = df.filter(F.trim(F.col(text_col)) != "")  # blank lines are not records
    df = df.withColumn("_v", F.expr(f"try_parse_json(`{text_col}`)"))
    for spec in contract["columns"]:
        path = spec.get("path", f"$.{spec['name']}")
        sql_type = "array<string>" if spec["type"] == "array_string" else "string"
        df = df.withColumn(spec["name"], F.expr(f"try_variant_get(_v, '{path}', '{sql_type}')"))
    df = df.withColumn("_json_corrupt", F.col("_v").isNull())
    return df.drop("_v")


# --------------------------------------------------------------------------- #
# Main entry point
# --------------------------------------------------------------------------- #
def apply_contract(df: DataFrame, contract: dict) -> Tuple[DataFrame, dict]:
    """Clean, cast and validate. Returns (df, report).

    Output columns: every contract column (typed), lineage columns (_*),
    _raw_record (JSON of the source row), _errors, _warnings.
    report = {missing_optional: [...], unknown_columns: [...]}.
    """
    fmt = contract["format"]
    if fmt == "json_lines":
        df = extract_json_fields(df, contract, contract.get("text_column", "raw_line"))
        src_cols = {spec["name"]: spec["name"] for spec in contract["columns"]}
        raw_payload = F.col(contract.get("text_column", "raw_line"))
        known = set(src_cols) | {contract.get("text_column", "raw_line"), "_json_corrupt"}
    else:
        df = normalize_columns(df)
        src_cols = {}
        present = set(df.columns)
        for spec in contract["columns"]:
            candidates = [normalize_name(spec["name"])] + [normalize_name(a) for a in spec.get("aliases", [])]
            hit = next((c for c in candidates if c in present), None)
            if hit:
                src_cols[spec["name"]] = hit
        data_cols = [c for c in df.columns if not c.startswith("_")]
        raw_payload = F.to_json(F.struct(*[F.col(c) for c in data_cols])) if data_cols else F.lit("{}")
        known = set(src_cols.values())

    missing_required = [s["name"] for s in contract["columns"] if s.get("required") and s["name"] not in src_cols]
    if missing_required:
        raise ContractError("E002", f"dataset '{contract['dataset']}' lacks required column(s) {missing_required}; found {sorted(df.columns)}")
    missing_optional = [s["name"] for s in contract["columns"] if s["name"] not in src_cols]
    unknown = [c for c in df.columns if not c.startswith("_") and c not in known and c != "_rescued_data"]
    if fmt == "json_lines":
        unknown = []  # variant ignores unknown keys by design

    lineage = [c for c in df.columns if c.startswith("_") and c not in ("_json_corrupt", "_rescued_data")]
    df = df.withColumn("_raw_record", raw_payload.cast("string"))

    select_cols: List[Column] = []
    err_cols: List[Column] = []
    warn_cols: List[Column] = []

    for spec in contract["columns"]:
        name = spec["name"]
        raw = F.col(src_cols[name]) if name in src_cols else F.lit(None).cast("string")
        if spec["type"] == "array_string":
            # already an array (JSON); only check required
            arr = raw
            select_cols.append(arr.alias(name))
            if spec.get("required"):
                err_cols.append(F.when((arr.isNull()) | (F.size(arr) == 0), _err("E101", name, F.lit(None))))
            continue

        raw_s = raw.cast("string")
        raw_blank_null = F.when(F.trim(raw_s) == "", F.lit(None)).otherwise(raw_s)
        cleaned = _clean(raw_blank_null, spec.get("clean", ["trim"]))
        cleaned = F.when(F.trim(cleaned) == "", F.lit(None)).otherwise(cleaned)
        typed = _typed(cleaned, spec)
        select_cols.append(typed.alias(name))

        bucket = warn_cols if spec.get("on_fail", "quarantine") == "warn" else err_cols
        pre = "W" if bucket is warn_cols else "E"

        def code(base: str) -> str:
            return base if pre == "E" else "W" + base[1:]

        if spec.get("required"):
            bucket.append(F.when(cleaned.isNull(), _err(code("E101"), name, raw_s)))
        if spec["type"] != "string":
            ecode = "E104" if spec["type"] in ("date", "timestamp") else "E102"
            if pre == "W":
                ecode = "W102"
            bucket.append(F.when(cleaned.isNotNull() & typed.isNull(), _err(ecode, name, cleaned)))
        if spec.get("pattern"):
            bucket.append(F.when(cleaned.isNotNull() & ~cleaned.rlike(spec["pattern"]), _err(code("E103"), name, cleaned)))
        if spec.get("allowed"):
            allowed = [str(a).upper() for a in spec["allowed"]]
            bucket.append(F.when(typed.isNotNull() & ~F.upper(typed.cast("string")).isin(allowed), _err(code("E105"), name, cleaned)))
        if "min" in spec or "max" in spec:
            lo, hi = spec.get("min"), spec.get("max")
            excl = spec.get("min_exclusive", False)
            cond = F.lit(False)
            if lo is not None:
                lo_c = F.lit(lo).cast("date") if spec["type"] == "date" else F.lit(lo)
                cond = cond | ((typed <= lo_c) if excl else (typed < lo_c))
            if hi is not None:
                hi_c = F.lit(hi).cast("date") if spec["type"] == "date" else F.lit(hi)
                cond = cond | (typed > hi_c)
            if bucket is warn_cols:
                bucket.append(F.when(typed.isNotNull() & cond, _err("W103", name, cleaned)))
            else:
                bucket.append(F.when(typed.isNotNull() & cond, _err("E106", name, cleaned)))

    if fmt == "json_lines":
        err_cols.append(F.when(F.col("_json_corrupt"), _err("E501", "raw_line", F.substring(F.col(contract.get("text_column", "raw_line")), 1, 200))))

    out = df.select(*select_cols, *[F.col(c) for c in lineage], F.col("_raw_record"),
                    F.array_compact(F.array(*err_cols)).alias("_errors") if err_cols else F.array().cast(ERR_TYPE).alias("_errors"),
                    F.array_compact(F.array(*warn_cols)).alias("_warnings") if warn_cols else F.array().cast(ERR_TYPE).alias("_warnings"))
    return out, {"missing_optional": missing_optional, "unknown_columns": unknown}


# --------------------------------------------------------------------------- #
# Dataset level checks
# --------------------------------------------------------------------------- #
def add_error(df: DataFrame, condition: Column, code: str, column: str, value: Column, target: str = "_errors") -> DataFrame:
    """Append a struct to _errors (or _warnings) where `condition` is true."""
    cond = F.coalesce(condition, F.lit(False))
    new = F.array_compact(F.array(F.when(cond, _err(code, column, value))))
    return df.withColumn(target, F.concat(F.col(target), new))


def flag_duplicates(df: DataFrame, keys: List[str], keep: str = "first",
                    on_duplicate: str = "quarantine") -> DataFrame:
    """Mark repeat keys.  keep=first|last decides which copy survives.

    on_duplicate=quarantine -> losers get E201 (claims: repeat submissions are evidence)
    on_duplicate=drop       -> losers are removed and show up as 'superseded' in the
                               reconciliation (dimensions: the newer file wins)
    Valid rows are ranked ahead of invalid ones, so a good copy always beats a bad one.
    Rows with a null key are never treated as duplicates of each other.
    """
    order = [F.col("_ingest_ts"), F.col("_source_file")] if "_ingest_ts" in df.columns else [F.monotonically_increasing_id()]
    order = [c.asc() if keep == "first" else c.desc() for c in order]
    valid_flag = (F.size("_errors") == 0)
    w = Window.partitionBy(*[F.col(k) for k in keys]).orderBy(valid_flag.desc(), *order)
    any_null = F.lit(False)
    for k in keys:
        any_null = any_null | F.col(k).isNull()
    df = df.withColumn("_rn", F.when(any_null, F.lit(1)).otherwise(F.row_number().over(w)))
    if on_duplicate == "drop":
        return df.filter(F.col("_rn") == 1).drop("_rn")
    key_val = F.concat_ws("|", *[F.col(k).cast("string") for k in keys])
    df = add_error(df, F.col("_rn") > 1, "E201", "|".join(keys), key_val)
    return df.drop("_rn")


def flag_orphans(df: DataFrame, key: str, ref: DataFrame, ref_key: str, code: str) -> DataFrame:
    """Left-anti style flag: rows whose `key` is not in ref[ref_key] get `code`."""
    refk = ref.select(F.col(ref_key).alias("__rk")).dropDuplicates().withColumn("__hit", F.lit(True))
    j = df.join(F.broadcast(refk), df[key] == F.col("__rk"), "left")
    # skip rows that already failed format/null checks on this column: one root cause, one code
    already = F.exists("_errors", lambda e: e["column"] == F.lit(key))
    j = add_error(j, F.col(key).isNotNull() & F.col("__hit").isNull() & ~already, code, key, F.col(key))
    return j.drop("__rk", "__hit")


def apply_row_rules(df: DataFrame, rules: List[dict]) -> DataFrame:
    """Business rules written as Spark SQL boolean expressions that mean 'this row is BAD'."""
    for r in rules:
        if r["code"] not in CATALOG:
            raise ContractError("E003", f"row rule uses unknown code {r['code']}")
        bad = F.expr(r["expr"])
        col = r.get("column", r["name"])
        val = F.expr(r["value"]) if r.get("value") else F.lit(r["name"])
        df = add_error(df, bad, r["code"], col, val)
    return df


def split_valid_invalid(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    return df.filter(F.size("_errors") == 0), df.filter(F.size("_errors") > 0)


def to_quarantine(bad: DataFrame, dataset: str, run_id: str, batch_id: str, stage: str = "silver") -> DataFrame:
    """Uniform dead-letter shape for every dataset."""
    sf = F.col("_source_file") if "_source_file" in bad.columns else F.lit(None).cast("string")
    its = F.col("_ingest_ts") if "_ingest_ts" in bad.columns else F.lit(None).cast("timestamp")
    return bad.select(
        F.lit(dataset).alias("dataset"),
        F.lit(stage).alias("stage"),
        F.lit(run_id).alias("run_id"),
        F.lit(batch_id).alias("batch_id"),
        sf.alias("source_file"),
        its.alias("ingest_ts"),
        F.transform("_errors", lambda e: e["code"]).alias("error_codes"),
        F.transform("_errors", lambda e: e["column"]).alias("error_columns"),
        F.to_json("_errors").alias("error_details"),
        F.col("_raw_record").alias("raw_record"),
        F.current_timestamp().alias("quarantined_at"),
    )
