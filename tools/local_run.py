"""Run the whole silver + gold logic locally (no Azure) on a folder shaped like the delivery zip.

    python tools/local_run.py /path/to/P5_insurance_claims [--out /tmp/out]

Useful to (1) see the expected row counts before touching Azure and (2) debug a rule.
Reads files exactly as delivered (all columns as strings) and uses the SAME functions as the notebooks.
"""
import argparse, glob, json, os, sys, uuid
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pyspark.sql import SparkSession, functions as F
from claims_pipeline import pipeline as P, cleaning as C, rules as R, metrics as M
from claims_pipeline.errors import PipelineError

FOLDERS = {"members": "landing/members", "providers": "landing/providers", "claims": "landing/claims",
           "plans": "reference", "plan_coverage": "reference", "fee_schedule": "reference"}
PATTERN = {"plans": "plans*.csv", "plan_coverage": "plan_coverage*.csv", "fee_schedule": "fee_schedule*.csv"}


def read_bronze(spark, root, contract):
    ds = contract["dataset"]
    pat = os.path.join(root, FOLDERS[ds], PATTERN.get(ds, "*.*"))
    files = sorted(glob.glob(pat))
    if contract["format"] == "json_lines":
        df = spark.read.text(files).withColumnRenamed("value", "raw_line")
    else:
        df = spark.read.option("header", True).option("inferSchema", False).csv(files)
    return (df.withColumn("_source_file", F.input_file_name())
              .withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit("local")).withColumn("_run_id", F.lit("local")))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("root"); ap.add_argument("--out", default="")
    a = ap.parse_args()
    here = os.path.join(os.path.dirname(__file__), "..")
    spark = (SparkSession.builder.master("local[2]").appName("local").config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    contracts = P.load_contracts(os.path.join(here, "contracts"))
    rules = P.load_rules(os.path.join(here, "config", "business_rules.json"))
    order = ["plans", "plan_coverage", "fee_schedule", "members", "providers", "claims"]
    refs, quarantines, stats = {}, [], {}
    for ds in order:
        c = contracts[ds]
        b = read_bronze(spark, a.root, c)
        n_in = b.filter(P.input_row_count_expr(c)).count()
        r = P.process_dataset(b, c, refs, "local", "local")
        valid = r.valid.localCheckpoint()
        q = r.quarantine.localCheckpoint()
        nv, nq = valid.count(), q.count()
        sup = P.check_reconciliation(ds, n_in, nv, nq, c.get("dedupe", {}).get("on_duplicate", "quarantine"))
        pct = P.check_reject_threshold(ds, n_in, nq, rules)
        refs[ds] = valid; quarantines.append(q)
        stats[ds] = dict(bronze=n_in, valid=nv, quarantined=nq, superseded=sup, reject_pct=round(pct, 2))
        print(f"{ds:14s} bronze={n_in:>7} valid={nv:>7} quarantined={nq:>6} superseded={sup:>3} ({pct:.2f}%)  report={r.report}")
    adj = R.adjudicate(refs["claims"], refs["members"], refs["providers"], refs["plans"], refs["plan_coverage"], refs["fee_schedule"], rules).localCheckpoint()
    print("adjudicated rows:", adj.count())
    adj.groupBy("adjudication_status").count().orderBy("adjudication_status").show()
    adj.groupBy("denial_reason").count().show()
    adj.groupBy("sla_status").count().show()
    M.monthly_plan_summary(adj).show(20, False)
    allq = quarantines[0]
    for q in quarantines[1:]: allq = allq.unionByName(q)
    M.reject_summary(allq).show(60, False)
    if a.out:
        M.monthly_plan_summary(adj).toPandas().to_csv(os.path.join(a.out, "plan_summary.csv"), index=False)
        M.reject_summary(allq).toPandas().to_csv(os.path.join(a.out, "reject_summary.csv"), index=False)
        json.dump(stats, open(os.path.join(a.out, "stats.json"), "w"), indent=2)
        adj.groupBy("adjudication_status", "sla_status").count().toPandas().to_csv(os.path.join(a.out, "status_counts.csv"), index=False)
    spark.stop()

if __name__ == "__main__":
    main()
