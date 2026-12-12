"""Gold-layer metrics. Pure DataFrame -> DataFrame."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

M18 = "decimal(18,2)"


def _common_aggs():
    settled = F.col("settlement_date").isNotNull()
    return [
        F.countDistinct("claim_id").alias("total_claims"),
        F.count("*").alias("total_claim_lines"),
        F.sum(F.when(F.col("is_denied"), 1).otherwise(0)).alias("denied_claim_lines"),
        F.sum(F.when(F.col("adjudication_status") == "PENDING_SETTLEMENT", 1).otherwise(0)).alias("pending_claim_lines"),
        F.sum(F.when(F.col("adjudication_status") == "MANUAL_REVIEW", 1).otherwise(0)).alias("manual_review_lines"),
        F.sum(F.when(settled, 1).otherwise(0)).alias("settled_claim_lines"),
        F.sum(F.when(F.col("is_sla_breached"), 1).otherwise(0)).alias("sla_breached_lines"),
        F.sum(F.when(F.col("is_open_breach"), 1).otherwise(0)).alias("open_breach_lines"),
        F.avg("settlement_tat_days").alias("_avg_tat"),
        F.sum("billed_amount").cast(M18).alias("gross_billed_amount"),
        F.sum("contracted_allowed_amount").cast(M18).alias("contracted_allowed_amount"),
        F.sum("denied_amount").cast(M18).alias("total_denied_amount"),
        F.sum("member_copay_amount").cast(M18).alias("member_copay_amount"),
        F.sum("net_paid_amount").cast(M18).alias("net_paid_amount"),
        F.sum("expected_payout_amount").cast(M18).alias("pending_expected_payout"),
    ]


def _rates(df: DataFrame) -> DataFrame:
    return (df.withColumn("denial_rate", F.round(F.col("denied_claim_lines") / F.col("total_claim_lines"), 4).cast("decimal(7,4)"))
              .withColumn("sla_breach_rate", F.when(F.col("settled_claim_lines") > 0,
                          F.round(F.col("sla_breached_lines") / F.col("settled_claim_lines"), 4)).cast("decimal(7,4)"))
              .withColumn("avg_settlement_days", F.round("_avg_tat", 2).cast("decimal(7,2)"))
              .drop("_avg_tat"))


def monthly_plan_summary(adj: DataFrame) -> DataFrame:
    """Grain: report_month x plan.  Feeds dbo.InsuranceClaimsSummary."""
    g = adj.groupBy("report_month", F.col("plan_id").alias("plan_type"), "plan_name").agg(*_common_aggs())
    cols = ["report_month", "plan_type", "plan_name", "total_claims", "total_claim_lines", "denied_claim_lines",
            "denial_rate", "pending_claim_lines", "manual_review_lines", "settled_claim_lines", "sla_breached_lines",
            "open_breach_lines", "sla_breach_rate", "avg_settlement_days", "gross_billed_amount",
            "contracted_allowed_amount", "total_denied_amount", "member_copay_amount", "net_paid_amount",
            "pending_expected_payout"]
    return _rates(g).select(*cols).orderBy("report_month", "plan_type")


def provider_performance(adj: DataFrame) -> DataFrame:
    """Grain: report_month x provider.  Answers 'which hospitals cost us / are late'."""
    g = adj.groupBy("report_month", "provider_npi", "provider_name", "provider_network", "provider_city", "provider_state").agg(*_common_aggs())
    g = _rates(g).withColumn("billed_above_contract_amount",
                              (F.col("gross_billed_amount") - F.col("total_denied_amount") - F.col("contracted_allowed_amount")).cast(M18))
    cols = ["report_month", "provider_npi", "provider_name", "provider_network", "provider_city", "provider_state",
            "total_claim_lines", "denied_claim_lines", "denial_rate", "settled_claim_lines", "sla_breached_lines",
            "sla_breach_rate", "avg_settlement_days", "gross_billed_amount", "contracted_allowed_amount",
            "total_denied_amount", "billed_above_contract_amount", "net_paid_amount"]
    return g.select(*cols).orderBy("report_month", F.col("net_paid_amount").desc())


def denial_reason_summary(adj: DataFrame) -> DataFrame:
    """Grain: report_month x plan x denial_reason."""
    return (adj.filter(F.col("is_denied"))
               .groupBy("report_month", F.col("plan_id").alias("plan_type"), "denial_reason")
               .agg(F.count("*").alias("denied_claim_lines"), F.sum("denied_amount").cast(M18).alias("denied_amount"))
               .orderBy("report_month", "plan_type", "denial_reason"))


def reject_summary(quarantine: DataFrame) -> DataFrame:
    """Rejected records by dataset x error code x column (explains every reject)."""
    exploded = quarantine.select("dataset", "run_id", F.explode(F.arrays_zip("error_codes", "error_columns")).alias("e"))
    return (exploded.select("dataset", "run_id", F.col("e.error_codes").alias("error_code"), F.col("e.error_columns").alias("error_column"))
            .groupBy("run_id", "dataset", "error_code", "error_column").agg(F.count("*").alias("record_count"))
            .orderBy("dataset", F.col("record_count").desc()))


def warning_summary(df: DataFrame, dataset: str, run_id: str) -> DataFrame:
    """Warnings (records kept, but flagged) by code and column."""
    e = df.select(F.explode("_warnings").alias("w"))
    return (e.select(F.lit(run_id).alias("run_id"), F.lit(dataset).alias("dataset"),
                     F.col("w.code").alias("error_code"), F.col("w.column").alias("error_column"))
             .groupBy("run_id", "dataset", "error_code", "error_column").agg(F.count("*").alias("record_count")))


def reject_samples(quarantine: DataFrame, per_code: int = 5) -> DataFrame:
    from pyspark.sql import Window
    e = quarantine.select("dataset", "run_id", "source_file", "raw_record",
                          F.explode(F.arrays_zip("error_codes", "error_columns")).alias("e"))
    e = e.select("dataset", "run_id", "source_file", F.col("e.error_codes").alias("error_code"),
                 F.col("e.error_columns").alias("error_column"), "raw_record")
    w = Window.partitionBy("dataset", "error_code").orderBy("source_file")
    return e.withColumn("_n", F.row_number().over(w)).filter(F.col("_n") <= per_code).drop("_n") \
            .withColumn("raw_record", F.substring("raw_record", 1, 1000))
