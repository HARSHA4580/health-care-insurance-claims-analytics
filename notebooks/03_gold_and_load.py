# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold metrics + load to Azure SQL staging (JDBC)
# MAGIC Builds the business tables, then writes them to **staging** tables in Azure SQL. ADF then runs
# MAGIC `etl.usp_MergeGold`, which reconciles row counts and swaps the data into the `dbo` tables in one transaction
# MAGIC (re-runnable, never leaves half-loaded reporting tables).

# COMMAND ----------
import json, os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from pyspark.sql import functions as F
from claims_pipeline import pipeline as P, runtime as RT, metrics as M
from claims_pipeline.errors import PipelineError

names = ["catalog", "run_id", "batch_id", "sql_server", "sql_database", "secret_scope"]
for w in names:
    dbutils.widgets.text(w, "")
p = RT.require({w: dbutils.widgets.get(w) for w in names}, names)
cat, run_id = p["catalog"], p["run_id"]
repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
contracts = P.load_contracts(os.path.join(repo_root, "contracts"))
jdbc = RT.jdbc_config(p["sql_server"], p["sql_database"], lambda k: dbutils.secrets.get(p["secret_scope"], k))

# COMMAND ----------
def save_delta(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(RT.table(cat, "gold", name))
    return spark.table(RT.table(cat, "gold", name))


def to_sql(df, table):
    (df.withColumn("run_id", F.lit(run_id)).write.format("jdbc")
       .option("url", jdbc["url"]).option("user", jdbc["user"]).option("password", jdbc["password"])
       .option("driver", jdbc["driver"]).option("dbtable", table).option("truncate", "true")
       .option("batchsize", "5000").mode("overwrite").save())


try:
    adj = spark.table(RT.table(cat, "silver", "claims_adjudicated"))
    plan = save_delta(M.monthly_plan_summary(adj), "insurance_claims_summary")
    prov = save_delta(M.provider_performance(adj), "provider_performance")
    den = save_delta(M.denial_reason_summary(adj), "denial_reason_summary")

    # data-quality summary: every reject (ERROR) and every flag (WARNING), by dataset and error code
    quar = spark.table(RT.table(cat, "quarantine", "dead_letter"))
    rej = M.reject_summary(quar).withColumn("severity", F.lit("ERROR"))
    warn = M.warning_summary(adj, "claims", run_id)
    for d, c in contracts.items():
        if d != "claims" and spark.catalog.tableExists(f"{cat}.silver.{c['silver_table']}"):
            warn = warn.unionByName(M.warning_summary(spark.table(RT.table(cat, "silver", c["silver_table"])), d, run_id))
    dq = rej.unionByName(warn.withColumn("severity", F.lit("WARNING"))) \
            .withColumn("run_id", F.lit(run_id)).select("run_id", "dataset", "severity", "error_code", "error_column", "record_count")
    samples = M.reject_samples(quar, 5).withColumn("run_id", F.lit(run_id))
    dq = save_delta(dq, "data_quality_summary")

    tables = {"stg.InsuranceClaimsSummary": plan, "stg.ProviderPerformance": prov, "stg.DenialReasonSummary": den,
              "stg.DataQualitySummary": dq, "stg.RejectedRecordSample": samples}
    manifest = []
    for t, df in tables.items():
        n = df.count()
        to_sql(df, t)
        manifest.append((t, n))
    # what we sent: the stored procedure compares this with what actually arrived in staging
    to_sql(spark.createDataFrame(manifest, "table_name string, row_count long"), "stg.RunManifest")
except PipelineError:
    raise
except Exception as ex:
    raise PipelineError("E904", f"gold/load failed: {type(ex).__name__}: {str(ex)[:500]}")

dbutils.notebook.exit(json.dumps({"stage": "gold", "tables": [{"table": t, "rows": n} for t, n in manifest]}))
