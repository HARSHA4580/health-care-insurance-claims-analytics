"""Generates adf_templates/*.json (reference definitions for the ADF pipelines, datasets, triggers).

Import path: ADF Studio -> Author -> pipeline -> {} (Code) -> paste the JSON "properties" part,
or copy the files into the /adf/<type>/ folder of the Git repo on a feature branch.
Nothing here contains an account name, server name or secret: all of that comes from
ADF *global parameters* (gp_*), linked services and the etl.DatasetControl table.
"""
import json, os

OUT = os.path.join(os.path.dirname(__file__), "..", "adf_templates")
LS_SQL = {"referenceName": "ls_sql_claims", "type": "LinkedServiceReference"}
LS_DBX = {"referenceName": "ls_databricks", "type": "LinkedServiceReference"}
TYPES = {"files_copied": "Int32", "bytes_copied": "Int64"}
POLICY = {"timeout": "0.12:00:00", "retry": 0, "retryIntervalInSeconds": 30, "secureOutput": False, "secureInput": False}


def expr(v):
    return {"value": v, "type": "Expression"}


def dep(name, *conds):
    return {"activity": name, "dependencyConditions": list(conds) or ["Succeeded"]}


def sp(name, proc, params, depends=None):
    return {"name": name, "type": "SqlServerStoredProcedure", "dependsOn": depends or [], "policy": POLICY, "userProperties": [],
            "typeProperties": {"storedProcedureName": proc,
                               "storedProcedureParameters": {k: {"value": v, "type": TYPES.get(k, "String")} for k, v in params.items()}},
            "linkedServiceName": LS_SQL}


def fail(name, msg, code, depends):
    return {"name": name, "type": "Fail", "dependsOn": depends, "userProperties": [],
            "typeProperties": {"message": expr(msg), "errorCode": code}}


def notebook(name, nb, params, depends=None):
    return {"name": name, "type": "DatabricksNotebook", "dependsOn": depends or [],
            "policy": dict(POLICY, retry=0), "userProperties": [],
            "typeProperties": {"notebookPath": expr(f"@concat(pipeline().globalParameters.gp_notebook_root,'/notebooks/{nb}')"),
                               "baseParameters": params},
            "linkedServiceName": LS_DBX}


def write(kind, name, props):
    d = os.path.join(OUT, kind)
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, f"{name}.json"), "w") as fh:
        json.dump({"name": name, "properties": props}, fh, indent=2)


# ----------------------------------------------------------------------------- datasets
def binary_ds(name, ls, loc_type, container_key):
    loc = {"type": loc_type, "fileName": expr("@dataset().p_file"), "folderPath": expr("@dataset().p_folder"),
           container_key: expr("@dataset().p_container")}
    return {"linkedServiceName": {"referenceName": ls, "type": "LinkedServiceReference"},
            "parameters": {"p_container": {"type": "string"}, "p_folder": {"type": "string"}, "p_file": {"type": "string", "defaultValue": ""}},
            "annotations": [], "type": "Binary", "typeProperties": {"location": loc}}


write("dataset", "ds_blob_binary", binary_ds("ds_blob_binary", "ls_blob_source", "AzureBlobStorageLocation", "container"))
write("dataset", "ds_adls_binary", binary_ds("ds_adls_binary", "ls_adls_lake", "AzureBlobFSLocation", "fileSystem"))
write("dataset", "ds_sql_control", {"linkedServiceName": LS_SQL, "annotations": [], "type": "AzureSqlTable", "schema": [], "typeProperties": {}})

# ----------------------------------------------------------------------------- pl_ingest_dataset (Ingestion lead)
P = lambda n: f"@pipeline().parameters.{n}"
src_ds = {"referenceName": "ds_blob_binary", "type": "DatasetReference",
          "parameters": {"p_container": expr(P("p_source_container")), "p_folder": expr(P("p_source_folder")), "p_file": ""}}
copy_in = {"referenceName": "ds_blob_binary", "type": "DatasetReference",
           "parameters": {"p_container": expr(P("p_source_container")), "p_folder": expr(P("p_source_folder")), "p_file": expr("@item().name")}}
copy_out = {"referenceName": "ds_adls_binary", "type": "DatasetReference",
            "parameters": {"p_container": expr(P("p_target_container")), "p_folder": expr(P("p_target_folder")), "p_file": expr("@item().name")}}
log = lambda name, status, extra, depends: sp(name, "[etl].[usp_LogPipelineRun]", dict(
    run_id=expr(P("p_run_id")), pipeline_name=expr("@pipeline().Pipeline"),
    activity_name=expr("@concat(pipeline().parameters.p_dataset,': ',item().name)"), status=status, **extra), depends)

for_each_body = [
    {"name": "cp_file", "type": "Copy", "dependsOn": [], "policy": dict(POLICY, timeout="0.00:30:00", retry=1), "userProperties": [],
     "typeProperties": {"source": {"type": "BinarySource", "storeSettings": {"type": "AzureBlobStorageReadSettings", "recursive": False}, "formatSettings": {"type": "BinaryReadSettings"}},
                        "sink": {"type": "BinarySink", "storeSettings": {"type": "AzureBlobFSWriteSettings"}}, "enableStaging": False},
     "inputs": [copy_in], "outputs": [copy_out]},
    log("sp_log_file_ok", "Succeeded",
        {"files_copied": expr("@activity('cp_file').output.filesWritten"), "bytes_copied": expr("@activity('cp_file').output.dataWritten")},
        [dep("cp_file", "Succeeded")]),
    log("sp_log_file_failed", "Failed", {"message": expr("@activity('cp_file').error.message")}, [dep("cp_file", "Failed")]),
    fail("fail_copy", "@concat('[E005] copy failed for ', pipeline().parameters.p_dataset, ': ', item().name)", "E005", [dep("sp_log_file_failed")]),
]
no_files_true = [fail("fail_no_files", "@concat('[E001] required dataset ', pipeline().parameters.p_dataset, ' has no ', pipeline().parameters.p_extension, ' files in ', pipeline().parameters.p_source_container, '/', pipeline().parameters.p_source_folder)", "E001", [])]
no_files_false = [sp("sp_log_no_files", "[etl].[usp_LogPipelineRun]", dict(
    run_id=expr(P("p_run_id")), pipeline_name=expr("@pipeline().Pipeline"), activity_name=expr(P("p_dataset")), status="Skipped",
    message="optional dataset: no files this run"))]
write("pipeline", "pl_ingest_dataset", {
    "description": "ONE dataset: list the files in its source folder and copy each unchanged to the lake. Driven by etl.DatasetControl.",
    "parameters": {k: {"type": "string"} for k in ["p_run_id", "p_dataset", "p_source_container", "p_source_folder", "p_target_container", "p_target_folder", "p_extension", "p_is_required"]},
    "activities": [
        {"name": "gm_list_files", "type": "GetMetadata", "dependsOn": [], "policy": POLICY, "userProperties": [],
         "typeProperties": {"dataset": src_ds, "fieldList": ["childItems"], "storeSettings": {"type": "AzureBlobStorageReadSettings", "recursive": False}, "formatSettings": {"type": "BinaryReadSettings"}}},
        {"name": "flt_files", "type": "Filter", "dependsOn": [dep("gm_list_files")], "userProperties": [],
         "typeProperties": {"items": expr("@activity('gm_list_files').output.childItems"),
                            "condition": expr("@and(equals(item().type,'File'), endswith(toLower(item().name), toLower(pipeline().parameters.p_extension)))")}},
        {"name": "if_has_files", "type": "IfCondition", "dependsOn": [dep("flt_files")], "userProperties": [],
         "typeProperties": {"expression": expr("@greater(activity('flt_files').output.FilteredItemsCount, 0)"),
                            "ifTrueActivities": [{"name": "fe_files", "type": "ForEach", "dependsOn": [], "userProperties": [],
                                                  "typeProperties": {"items": expr("@activity('flt_files').output.Value"), "isSequential": False, "batchCount": 4, "activities": for_each_body}}],
                            "ifFalseActivities": [{"name": "if_required", "type": "IfCondition", "dependsOn": [], "userProperties": [],
                                                   "typeProperties": {"expression": expr("@equals(pipeline().parameters.p_is_required,'True')"),
                                                                      "ifTrueActivities": no_files_true, "ifFalseActivities": no_files_false}}]}}],
    "annotations": []})

# ----------------------------------------------------------------------------- pl_transform_databricks (Transformation lead)
common = lambda: {"catalog": expr("@pipeline().globalParameters.gp_catalog"), "run_id": expr(P("p_run_id")), "batch_id": expr(P("p_batch_id"))}
audit = lambda name, stage, nb, depends: sp(name, "[etl].[usp_LogAudit]", dict(
    run_id=expr(P("p_run_id")), batch_id=expr(P("p_batch_id")), pipeline_name=expr("@pipeline().Pipeline"), stage=stage, status="SUCCEEDED",
    payload=expr(f"@string(activity('{nb}').output.runOutput)")), depends)
write("pipeline", "pl_transform_databricks", {
    "description": "Runs the three Databricks notebooks in order and writes the per-dataset counts to dbo.PipelineAuditLog.",
    "parameters": {k: {"type": "string"} for k in ["p_run_id", "p_batch_id", "p_datasets", "p_rules_override", "p_as_of_date"]},
    "activities": [
        notebook("nb_bronze", "01_bronze_ingest", dict(common(), storage_account=expr("@pipeline().globalParameters.gp_storage_account"),
                 landing_container=expr("@pipeline().globalParameters.gp_landing_container"), bronze_container=expr("@pipeline().globalParameters.gp_bronze_container"),
                 datasets=expr(P("p_datasets")))),
        audit("sp_audit_bronze", "BRONZE", "nb_bronze", [dep("nb_bronze")]),
        notebook("nb_silver", "02_silver_transform", dict(common(), datasets=expr(P("p_datasets")), rules_override=expr(P("p_rules_override")), as_of_date=expr(P("p_as_of_date"))),
                 [dep("sp_audit_bronze")]),
        audit("sp_audit_silver", "SILVER", "nb_silver", [dep("nb_silver")]),
        notebook("nb_gold", "03_gold_and_load", dict(common(), sql_server=expr("@pipeline().globalParameters.gp_sql_server"),
                 sql_database=expr("@pipeline().globalParameters.gp_sql_database"), secret_scope=expr("@pipeline().globalParameters.gp_secret_scope")),
                 [dep("sp_audit_silver")]),
        sp("sp_audit_gold", "[etl].[usp_LogAudit]", dict(run_id=expr(P("p_run_id")), batch_id=expr(P("p_batch_id")), pipeline_name=expr("@pipeline().Pipeline"),
                                                         stage="GOLD", status="SUCCEEDED"), [dep("nb_gold")])],
    "annotations": []})

# ----------------------------------------------------------------------------- pl_serve_sql (Serving lead)
write("pipeline", "pl_serve_sql", {
    "description": "Reconcile staging vs what Databricks sent, then swap into the dbo reporting tables in one transaction.",
    "parameters": {k: {"type": "string"} for k in ["p_run_id", "p_batch_id"]},
    "activities": [
        sp("sp_merge_gold", "[etl].[usp_MergeGold]", dict(run_id=expr(P("p_run_id")))),
        sp("sp_audit_serve", "[etl].[usp_LogAudit]", dict(run_id=expr(P("p_run_id")), batch_id=expr(P("p_batch_id")), pipeline_name=expr("@pipeline().Pipeline"),
                                                          stage="SERVE", status="SUCCEEDED"), [dep("sp_merge_gold")])],
    "annotations": []})

# ----------------------------------------------------------------------------- pl_master_claims (Orchestration lead)
def stage_handlers(stage, activity, prefix):
    s = f"sp_fail_{prefix}"
    return [sp(s, "[etl].[usp_LogAudit]", dict(run_id=expr("@pipeline().RunId"), batch_id=expr("@variables('v_batch_id')"), pipeline_name=expr("@pipeline().Pipeline"),
                                               stage=stage, status="FAILED", message=expr(f"@activity('{activity}').error.message")), [dep(activity, "Failed")]),
            fail(f"fail_{prefix}", f"@concat('{stage} failed: ', activity('{activity}').error.message)", f"{stage}_FAILED", [dep(s)])]

ing_item = lambda f: expr(f"@item().{f}")
master = [
    {"name": "set_batch", "type": "SetVariable", "dependsOn": [], "userProperties": [],
     "typeProperties": {"variableName": "v_batch_id", "value": expr("@concat(formatDateTime(utcNow(),'yyyyMMdd'),'-',substring(pipeline().RunId,0,8))")}},
    sp("sp_start", "[etl].[usp_LogAudit]", dict(run_id=expr("@pipeline().RunId"), batch_id=expr("@variables('v_batch_id')"), pipeline_name=expr("@pipeline().Pipeline"),
                                                stage="START", status="STARTED", message=expr("@concat('trigger=', pipeline().TriggerType, ' rules_override=', pipeline().parameters.p_rules_override)")), [dep("set_batch")]),
    {"name": "lkp_control", "type": "Lookup", "dependsOn": [dep("sp_start")], "policy": POLICY, "userProperties": [],
     "typeProperties": {"source": {"type": "AzureSqlSource", "sqlReaderQuery": "SELECT dataset_name, source_container, source_folder, target_container, target_folder, file_extension, CAST(is_required AS varchar(5)) AS is_required FROM etl.DatasetControl WHERE is_enabled = 1 ORDER BY load_order, dataset_name",
                                   "queryTimeout": "02:00:00", "partitionOption": "None"},
                        "dataset": {"referenceName": "ds_sql_control", "type": "DatasetReference"}, "firstRowOnly": False}},
    {"name": "lkp_datasets_json", "type": "Lookup", "dependsOn": [dep("sp_start")], "policy": POLICY, "userProperties": [],
     "typeProperties": {"source": {"type": "AzureSqlSource", "sqlReaderQuery": "SELECT CONCAT('[', STRING_AGG(CONCAT('\"', dataset_name, '\"'), ','), ']') AS datasets_json FROM etl.DatasetControl WHERE is_enabled = 1",
                                   "queryTimeout": "02:00:00", "partitionOption": "None"},
                        "dataset": {"referenceName": "ds_sql_control", "type": "DatasetReference"}, "firstRowOnly": True}},
    {"name": "fe_ingest", "type": "ForEach", "dependsOn": [dep("lkp_control"), dep("lkp_datasets_json")], "userProperties": [],
     "typeProperties": {"items": expr("@activity('lkp_control').output.value"), "isSequential": False, "batchCount": 3, "activities": [
         {"name": "ep_ingest_dataset", "type": "ExecutePipeline", "dependsOn": [], "policy": {"secureInput": False}, "userProperties": [],
          "typeProperties": {"pipeline": {"referenceName": "pl_ingest_dataset", "type": "PipelineReference"}, "waitOnCompletion": True,
                             "parameters": {"p_run_id": expr("@pipeline().RunId"), "p_dataset": ing_item("dataset_name"), "p_source_container": ing_item("source_container"),
                                            "p_source_folder": ing_item("source_folder"), "p_target_container": ing_item("target_container"), "p_target_folder": ing_item("target_folder"),
                                            "p_extension": ing_item("file_extension"), "p_is_required": ing_item("is_required")}}}]}},
    {"name": "ep_transform", "type": "ExecutePipeline", "dependsOn": [dep("fe_ingest")], "policy": {"secureInput": False}, "userProperties": [],
     "typeProperties": {"pipeline": {"referenceName": "pl_transform_databricks", "type": "PipelineReference"}, "waitOnCompletion": True,
                        "parameters": {"p_run_id": expr("@pipeline().RunId"), "p_batch_id": expr("@variables('v_batch_id')"),
                                       "p_datasets": expr("@activity('lkp_datasets_json').output.firstRow.datasets_json"),
                                       "p_rules_override": expr(P("p_rules_override")), "p_as_of_date": expr(P("p_as_of_date"))}}},
    {"name": "ep_serve", "type": "ExecutePipeline", "dependsOn": [dep("ep_transform")], "policy": {"secureInput": False}, "userProperties": [],
     "typeProperties": {"pipeline": {"referenceName": "pl_serve_sql", "type": "PipelineReference"}, "waitOnCompletion": True,
                        "parameters": {"p_run_id": expr("@pipeline().RunId"), "p_batch_id": expr("@variables('v_batch_id')")}}},
    sp("sp_end_ok", "[etl].[usp_LogAudit]", dict(run_id=expr("@pipeline().RunId"), batch_id=expr("@variables('v_batch_id')"), pipeline_name=expr("@pipeline().Pipeline"),
                                                 stage="END", status="SUCCEEDED"), [dep("ep_serve")]),
] + stage_handlers("INGEST", "fe_ingest", "ingest") + stage_handlers("TRANSFORM", "ep_transform", "transform") + stage_handlers("SERVE", "ep_serve", "serve")
write("pipeline", "pl_master_claims", {
    "description": "Master: ingest every enabled dataset, run Databricks, load Azure SQL, audit every step, controlled failure path.",
    "parameters": {"p_rules_override": {"type": "string", "defaultValue": "{}"}, "p_as_of_date": {"type": "string", "defaultValue": ""}},
    "variables": {"v_batch_id": {"type": "String"}}, "activities": master, "annotations": []})

# ----------------------------------------------------------------------------- triggers (created STOPPED)
write("trigger", "tr_monthly_0600_ist", {"annotations": [], "runtimeState": "Stopped",
      "pipelines": [{"pipelineReference": {"referenceName": "pl_master_claims", "type": "PipelineReference"}, "parameters": {}}],
      "type": "ScheduleTrigger", "typeProperties": {"recurrence": {"frequency": "Month", "interval": 1, "startTime": "2027-01-01T06:00:00", "timeZone": "India Standard Time",
                                                                     "schedule": {"monthDays": [1], "hours": [6], "minutes": [0]}}}})
write("trigger", "tr_claims_file_arrived", {"annotations": [], "runtimeState": "Stopped",
      "pipelines": [{"pipelineReference": {"referenceName": "pl_master_claims", "type": "PipelineReference"}, "parameters": {}}],
      "type": "BlobEventsTrigger", "typeProperties": {"blobPathBeginsWith": "/<source-container>/blobs/claims/", "blobPathEndsWith": ".csv", "ignoreEmptyBlobs": True,
                                                       "scope": "/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Storage/storageAccounts/<source-storage-account>",
                                                       "events": ["Microsoft.Storage.BlobCreated"]}})

# ----------------------------------------------------------------------------- linked services (reference, no secrets)
ls = {
 "ls_blob_source": {"type": "AzureBlobStorage", "typeProperties": {"serviceEndpoint": "https://<source-storage-account>.blob.core.windows.net/", "accountKind": "StorageV2"}},
 "ls_adls_lake": {"type": "AzureBlobFS", "typeProperties": {"url": "https://<adls-storage-account>.dfs.core.windows.net"}},
 "ls_sql_claims": {"type": "AzureSqlDatabase", "typeProperties": {"server": "<server>.database.windows.net", "database": "<database>", "encrypt": "mandatory", "trustServerCertificate": False, "authenticationType": "SystemAssignedManagedIdentity"}},
 "ls_databricks": {"type": "AzureDatabricks", "typeProperties": {"domain": "https://<workspace-url>.azuredatabricks.net", "authentication": "MSI", "workspaceResourceId": "/subscriptions/<subscription-id>/resourceGroups/<resource-group>/providers/Microsoft.Databricks/workspaces/<workspace-name>", "existingClusterId": "<cluster-id>"}},
}
for n, p in ls.items():
    write("linkedService", n, dict(p, annotations=[]))
print("ADF templates written")
