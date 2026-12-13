# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: clean, validate, quarantine, adjudicate
# MAGIC Order of datasets comes from the contracts (`references` / `depends_on`). Every dataset goes through the same engine:
# MAGIC contract → row rules → orphan checks → duplicate check → **valid** (silver) / **invalid** (quarantine with error codes).
# MAGIC The silver tables are rebuilt from the full bronze history every run, so a re-run always gives the same answer.

# COMMAND ----------
import json, os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F
from claims_pipeline import cleaning as C, pipeline as P, rules as R, runtime as RT, metrics as M
from claims_pipeline.errors import PipelineError

for w in ["catalog", "run_id", "batch_id", "datasets", "rules_override", "as_of_date"]:
    dbutils.widgets.text(w, "")
p = RT.require({w: dbutils.widgets.get(w) for w in ["catalog", "run_id", "batch_id"]}, ["catalog", "run_id", "batch_id"])
repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
contracts = P.load_contracts(os.path.join(repo_root, "contracts"))
rules = P.load_rules(os.path.join(repo_root, "config", "business_rules.json"), dbutils.widgets.get("rules_override"))
as_of = dbutils.widgets.get("as_of_date").strip()
as_of = None if as_of.lower() in ("", "latest", "none", "null") else as_of     # ADF sends 'latest' instead of an empty value
as_of = as_of or rules.get("as_of_date") or None
wanted = set(RT.parse_dataset_list(dbutils.widgets.get("datasets"), list(contracts)))
order = [d for d in P.dependency_order(contracts) if d in wanted]
cat = p["catalog"]
QUAR = RT.table(cat, "quarantine", "dead_letter")
print("order:", order, "| rules:", rules)

# COMMAND ----------
def write_quarantine(q_df, ds):
    if spark.catalog.tableExists(f"{cat}.quarantine.dead_letter"):
        (q_df.write.format("delta").mode("overwrite").option("replaceWhere", f"dataset = '{ds}'").saveAsTable(QUAR))
    else:
        q_df.write.format("delta").mode("overwrite").saveAsTable(QUAR)


def run_dataset(ds):
    c = contracts[ds]
    bronze = spark.table(RT.table(cat, "bronze", c["bronze_table"]))
    n_in = bronze.filter(P.input_row_count_expr(c)).count()
    if n_in == 0 and c.get("required_dataset", True):
        raise PipelineError("E001", f"{ds}: bronze has no rows")
    refs = {d: spark.table(RT.table(cat, "silver", contracts[d]["silver_table"])) for d in contracts
            if d != ds and spark.catalog.tableExists(f"{cat}.silver.{contracts[d]['silver_table']}")}
    res = P.process_dataset(bronze, c, refs, p["run_id"], p["batch_id"])
    silver_fqn = RT.table(cat, "silver", c["silver_table"])
    res.valid.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_fqn)
    write_quarantine(res.quarantine, ds)
    n_valid = spark.table(silver_fqn).count()
    n_quar = spark.table(QUAR).filter(F.col("dataset") == ds).count()
    superseded = P.check_reconciliation(ds, n_in, n_valid, n_quar, c.get("dedupe", {}).get("on_duplicate", "quarantine"))
    return {"dataset": ds, "bronze_rows": n_in, "valid_rows": n_valid, "quarantined_rows": n_quar,
            "superseded_rows": superseded, "reject_pct": round(100.0 * n_quar / n_in, 2) if n_in else 0.0,
            "missing_optional_columns": res.report["missing_optional"], "new_unknown_columns": res.report["unknown_columns"]}

# COMMAND ----------
stats, adjudicated_rows = [], None
try:
    for ds in order:
        s = run_dataset(ds)
        stats.append(s)
        print(s)
    # Adjudicate when claims were (re)processed. Dimensions not processed in this run are read from silver.
    if "claims" in order:
        def silver(d):
            return spark.table(RT.table(cat, "silver", contracts[d]["silver_table"]))
        adj = R.adjudicate(silver("claims"), silver("members"), silver("providers"), silver("plans"),
                           silver("plan_coverage"), silver("fee_schedule"), rules, as_of)
        adj_fqn = RT.table(cat, "silver", "claims_adjudicated")
        adj.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(adj_fqn)
        adjudicated_rows = spark.table(adj_fqn).count()
        claims_valid = [s for s in stats if s["dataset"] == "claims"][0]["valid_rows"]
        if adjudicated_rows != claims_valid:
            raise PipelineError("E902", f"adjudication changed row count: valid claims={claims_valid}, adjudicated={adjudicated_rows}")
    # persist the run statistics next to the data (history of every run)
    hist = spark.createDataFrame([(p["run_id"], p["batch_id"], s["dataset"], s["bronze_rows"], s["valid_rows"],
                                   s["quarantined_rows"], s["superseded_rows"]) for s in stats],
                                 "run_id string, batch_id string, dataset string, bronze_rows long, valid_rows long, quarantined_rows long, superseded_rows long") \
        .withColumn("recorded_at", F.current_timestamp())
    hist.write.format("delta").mode("append").saveAsTable(RT.table(cat, "gold", "run_reconciliation"))
    # threshold gate AFTER writing, so the quarantine can be inspected even when the run fails
    for s in stats:
        P.check_reject_threshold(s["dataset"], s["bronze_rows"], s["quarantined_rows"], rules)
except PipelineError:
    raise
except Exception as ex:
    raise PipelineError("E904", f"silver failed: {type(ex).__name__}: {str(ex)[:500]}")

dbutils.notebook.exit(json.dumps({"stage": "silver", "datasets": stats, "adjudicated_rows": adjudicated_rows, "rules": rules}))
