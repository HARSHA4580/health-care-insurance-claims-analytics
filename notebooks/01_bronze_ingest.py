# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze ingest (landing files → bronze Delta)
# MAGIC Loops over the datasets ADF says are enabled. For each one it reads the **contract**
# MAGIC (`contracts/<dataset>.json`), so adding a dataset = a new contract + a control-table row, no code change.
# MAGIC Auto Loader keeps a checkpoint, so only **new files** are read on every run. Everything stays a **string**:
# MAGIC bronze never rejects or changes data, it only adds lineage columns (`_source_file`, `_ingest_ts`, `_batch_id`, `_run_id`).

# COMMAND ----------
import json, os, sys
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))   # Git folder layout: notebooks/ and src/ are siblings
from pyspark.sql import functions as F
from claims_pipeline import cleaning as C, pipeline as P, runtime as RT
from claims_pipeline.errors import PipelineError

for w in ["catalog", "storage_account", "landing_container", "bronze_container", "run_id", "batch_id", "datasets"]:
    dbutils.widgets.text(w, "")
p = RT.require({w: dbutils.widgets.get(w) for w in ["catalog", "storage_account", "landing_container", "bronze_container", "run_id", "batch_id"]},
               ["catalog", "storage_account", "landing_container", "bronze_container", "run_id", "batch_id"])
repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
contracts = P.load_contracts(os.path.join(repo_root, "contracts"))
requested = RT.parse_dataset_list(dbutils.widgets.get("datasets"), list(contracts))
unknown = set(requested) - set(contracts)
if unknown:
    raise PipelineError("E003", f"control table lists dataset(s) without a contract: {sorted(unknown)}")
datasets = requested
print("datasets:", datasets)

# COMMAND ----------
def ingest(ds: str, contract: dict) -> dict:
    folder = contract.get("landing_folder", ds)
    src = RT.abfss(p["landing_container"], p["storage_account"], folder + "/")
    ckpt = RT.abfss(p["bronze_container"], p["storage_account"], f"_checkpoints/{ds}")
    try:
        files = [f for f in dbutils.fs.ls(src) if not f.isDir()]
    except Exception:
        files = []
    if not files and contract.get("required_dataset", True):
        raise PipelineError("E001", f"{ds}: no files under {src}")
    target = RT.table(p["catalog"], "bronze", contract["bronze_table"])

    is_text = contract["format"] == "json_lines"
    r = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.schemaLocation", ckpt + "/schema")
         .option("cloudFiles.schemaEvolutionMode", "none" if is_text else "addNewColumns")   # 'text' cannot evolve
         .option("cloudFiles.inferColumnTypes", "false"))          # keep every column as string
    if is_text:
        r = r.option("cloudFiles.format", "text")                  # one raw JSON document per row: parsed in silver
    else:
        opts = contract.get("csv_options", {})
        r = (r.option("cloudFiles.format", "csv").option("header", "true")
              .option("delimiter", opts.get("delimiter", ",")).option("encoding", opts.get("encoding", "UTF-8"))
              .option("multiLine", str(opts.get("multiline", False)).lower())
              .option("rescuedDataColumn", "_rescued_data"))
    df = r.load(src)
    if is_text:
        df = df.withColumnRenamed("value", "raw_line")
    else:
        df = C.normalize_columns(df)
    df = (df.withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_batch_id", F.lit(p["batch_id"])).withColumn("_run_id", F.lit(p["run_id"])))
    # Second safety net next to the Auto Loader checkpoint: a file path that is already in the bronze table is never loaded again,
    # even if the file was re-copied (new timestamp) or the checkpoint was reset. New data must arrive as a NEW file name.
    if spark.catalog.tableExists(f"{p['catalog']}.bronze.{contract['bronze_table']}"):
        seen = [r[0] for r in spark.table(target).select("_source_file").distinct().collect()]
        if seen:
            df = df.filter(~F.col("_source_file").isin(seen))
    (df.writeStream.format("delta").option("checkpointLocation", ckpt + "/data").option("mergeSchema", "true")
       .trigger(availableNow=True).toTable(target).awaitTermination())

    t = spark.table(target)
    this_run = t.filter(F.col("_batch_id") == p["batch_id"])
    new_rows = this_run.count()
    new_files = this_run.select("_source_file").distinct().count()
    total = t.count()
    if total == 0 and contract.get("required_dataset", True):
        raise PipelineError("E001", f"{ds}: bronze table is empty after ingest")
    return {"dataset": ds, "files_in_landing": len(files), "new_files": new_files, "new_rows": new_rows, "total_rows": total}

# COMMAND ----------
results = []
try:
    for ds in datasets:
        results.append(ingest(ds, contracts[ds]))
        print(results[-1])
except PipelineError:
    raise
except Exception as ex:                      # unexpected: still give ADF a code to show
    raise PipelineError("E904", f"bronze failed: {type(ex).__name__}: {str(ex)[:500]}")

dbutils.notebook.exit(json.dumps({"stage": "bronze", "datasets": results}))
