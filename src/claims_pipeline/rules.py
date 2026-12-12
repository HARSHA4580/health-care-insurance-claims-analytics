"""Adjudication, pricing and SLA rules.  Pure DataFrame -> DataFrame (no I/O)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .cleaning import add_error
from .errors import ContractError

MONEY = "decimal(14,2)"


def adjudicate(claims: DataFrame, members: DataFrame, providers: DataFrame, plans: DataFrame,
               coverage: DataFrame, fees: DataFrame, rules: dict, as_of_date=None) -> DataFrame:
    """Join a clean claim line with member policy, provider network, plan coverage and fee schedule.

    All thresholds come from `rules` (config/business_rules.json), nothing is hardcoded:
      sla_days, report_month_basis, unknown_coverage_action, apply_copay
    `as_of_date` (a Column or None) is used to age PENDING claims; None = latest submission_date.
    """
    sla_days = int(rules["sla_days"])
    basis = rules.get("report_month_basis", "service_date")
    if basis not in ("service_date", "submission_date", "settlement_date"):
        raise ContractError("E003", f"report_month_basis '{basis}' is not valid")
    unknown_action = rules.get("unknown_coverage_action", "deny")
    apply_copay = bool(rules.get("apply_copay", True))

    m = members.select("member_id", "plan_id", "policy_start_date", "policy_end_date")
    p = providers.select("provider_npi", "provider_name",
                         F.col("network").alias("provider_network"),
                         F.col("city").alias("provider_city"), F.col("state").alias("provider_state"))
    pl = plans.select("plan_id", "plan_name", "copay_pct")
    cv = coverage.select("plan_id", "cpt_code", F.col("covered").alias("is_covered"))
    fe = fees.select("provider_network", "cpt_code", F.col("contracted_amount_inr").alias("contracted_amount"),
                     F.col("cpt_description"))

    df = (claims.join(F.broadcast(m), "member_id", "left")
                .join(F.broadcast(p), "provider_npi", "left")
                .join(F.broadcast(pl), "plan_id", "left")
                .join(F.broadcast(cv), ["plan_id", "cpt_code"], "left")
                .join(F.broadcast(fe), ["provider_network", "cpt_code"], "left"))

    if as_of_date is None:  # age PENDING claims against the latest submission in the data
        as_of_date = claims.agg(F.max("submission_date")).first()[0]
    as_of = F.lit(as_of_date).cast("date")

    active = F.coalesce((F.col("service_date") >= F.col("policy_start_date")) &
                        (F.col("service_date") <= F.col("policy_end_date")), F.lit(False))
    coverage_flag = (F.when(F.col("is_covered") == True, "COVERED")  # noqa: E712
                      .when(F.col("is_covered") == False, "NOT_COVERED")  # noqa: E712
                      .otherwise("NO_RULE"))
    deny_unknown = unknown_action == "deny"

    df = (df.withColumn("is_policy_active", active)
            .withColumn("coverage_flag", coverage_flag)
            .withColumn("denial_reason",
                        F.when(~F.col("is_policy_active"), "OUTSIDE_POLICY_PERIOD")
                         .when(F.col("coverage_flag") == "NOT_COVERED", "PROCEDURE_NOT_COVERED")
                         .when((F.col("coverage_flag") == "NO_RULE") & F.lit(deny_unknown), "NO_COVERAGE_RULE"))
            .withColumn("is_denied", F.col("denial_reason").isNotNull())
            .withColumn("fee_found", F.col("contracted_amount").isNotNull())
            .withColumn("is_pending", F.col("settlement_date").isNull())
            .withColumn("adjudication_status",
                        F.when(F.col("is_denied"), "AUTO_DENIED")
                         .when(~F.col("fee_found"), "MANUAL_REVIEW")
                         .when(F.col("is_pending"), "PENDING_SETTLEMENT")
                         .otherwise("APPROVED")))

    eligible = F.when(~F.col("is_denied") & F.col("fee_found"),
                      F.least(F.col("billed_amount"), F.col("contracted_amount"))).otherwise(F.lit(0))
    copay = F.round(F.col("eligible_amount") * F.coalesce(F.col("copay_pct"), F.lit(0)) / 100, 2) if apply_copay else F.lit(0)

    df = (df.withColumn("eligible_amount", eligible.cast(MONEY))
            .withColumn("member_copay_amount", copay.cast(MONEY))
            .withColumn("payable_amount", (F.col("eligible_amount") - F.col("member_copay_amount")).cast(MONEY))
            .withColumn("contracted_allowed_amount", F.col("eligible_amount"))
            .withColumn("denied_amount", F.when(F.col("is_denied"), F.col("billed_amount")).otherwise(F.lit(0)).cast(MONEY))
            .withColumn("net_paid_amount", F.when(F.col("adjudication_status") == "APPROVED", F.col("payable_amount")).otherwise(F.lit(0)).cast(MONEY))
            .withColumn("expected_payout_amount", F.when(F.col("adjudication_status") == "PENDING_SETTLEMENT", F.col("payable_amount")).otherwise(F.lit(0)).cast(MONEY))
            .withColumn("settlement_tat_days", F.datediff("settlement_date", "submission_date"))
            .withColumn("_as_of", as_of)
            .withColumn("open_age_days", F.when(F.col("is_pending"), F.datediff(F.col("_as_of"), F.col("submission_date"))))
            .withColumn("sla_status",
                        F.when(~F.col("is_pending"), F.when(F.col("settlement_tat_days") > sla_days, "BREACHED").otherwise("MET"))
                         .otherwise(F.when(F.col("open_age_days") > sla_days, "OPEN_BREACHED").otherwise("OPEN_WITHIN_SLA")))
            .withColumn("is_sla_breached", F.col("sla_status") == "BREACHED")
            .withColumn("is_open_breach", F.col("sla_status") == "OPEN_BREACHED")
            .withColumn("status_mismatch", F.col("is_denied") != (F.col("claim_status") == "DENIED"))
            .withColumn("report_month", F.date_format(F.col(basis), "yyyy-MM")))

    # warnings (kept on the row, never quarantined)
    df = add_error(df, F.col("provider_network").isNull(), "W302", "provider_network", F.col("provider_npi"), "_warnings")
    df = add_error(df, ~F.col("is_denied") & ~F.col("fee_found") & F.col("provider_network").isNotNull(),
                   "W301", "contracted_amount", F.concat_ws("|", F.col("provider_network"), F.col("cpt_code")), "_warnings")
    df = add_error(df, F.col("coverage_flag") == "NO_RULE", "W304", "coverage", F.concat_ws("|", F.col("plan_id"), F.col("cpt_code")), "_warnings")
    df = add_error(df, F.col("status_mismatch"), "W303", "claim_status", F.col("claim_status"), "_warnings")

    return df.select(
        "claim_id", "line_no", "member_id", "plan_id", "plan_name", "provider_npi", "provider_name",
        "provider_network", "provider_city", "provider_state", "icd10_code", "cpt_code", "cpt_description",
        "service_date", "submission_date", "settlement_date", "report_month",
        "policy_start_date", "policy_end_date", "is_policy_active", "coverage_flag",
        F.col("claim_status").alias("source_claim_status"),
        "adjudication_status", "denial_reason", "is_denied", "fee_found",
        "billed_amount", "contracted_amount", "contracted_allowed_amount", "denied_amount",
        "member_copay_amount", "net_paid_amount", "expected_payout_amount",
        "settlement_tat_days", "open_age_days", "sla_status", "is_sla_breached", "is_open_breach",
        "status_mismatch", "_warnings", "_source_file", "_ingest_ts", "_batch_id", "_run_id")
