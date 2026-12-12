from datetime import date
from decimal import Decimal
import pytest
from pyspark.sql import functions as F
from claims_pipeline import rules as R, metrics as M


@pytest.fixture(scope="module")
def dims(spark):
    members = spark.createDataFrame([
        ("MBR1", "PLN-GOLD", date(2026, 1, 1), date(2026, 12, 31)),
        ("MBR2", "PLN-BASIC", date(2026, 10, 1), date(2027, 9, 30))],
        "member_id string, plan_id string, policy_start_date date, policy_end_date date")
    providers = spark.createDataFrame([
        ("1000000001", "H1", "GOLD", "Pune", "MH"), ("1000000002", "H2", None, "Goa", "GA")],
        "provider_npi string, provider_name string, network string, city string, state string")
    plans = spark.createDataFrame([("PLN-GOLD", "Gold", Decimal("5")), ("PLN-BASIC", "Basic", Decimal("20"))],
                                  "plan_id string, plan_name string, copay_pct decimal(5,2)")
    cov = spark.createDataFrame([("PLN-GOLD", "99213", True), ("PLN-GOLD", "27447", False),
                                 ("PLN-BASIC", "99213", True)], "plan_id string, cpt_code string, covered boolean")
    fees = spark.createDataFrame([("GOLD", "99213", "Office visit", Decimal("1000.00")), ("GOLD", "27447", "Knee replacement", Decimal("9000.00"))],
                                 "provider_network string, cpt_code string, cpt_description string, contracted_amount_inr decimal(14,2)")
    return members, providers, plans, cov, fees


def claim(spark, rows):
    schema = ("claim_id string, line_no int, member_id string, provider_npi string, cpt_code string, icd10_code string, "
              "service_date date, submission_date date, settlement_date date, billed_amount decimal(14,2), claim_status string")
    df = spark.createDataFrame(rows, schema)
    return (df.withColumn("_warnings", F.array().cast("array<struct<code:string,column:string,value:string>>"))
              .withColumn("_source_file", F.lit("f")).withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit("b")).withColumn("_run_id", F.lit("r")))


def run(spark, dims, rows, rules, as_of=None):
    m, p, pl, c, f = dims
    out = R.adjudicate(claim(spark, rows), m, p, pl, c, f, rules, as_of)
    return {r["claim_id"]: r for r in out.collect()}


D = date


def test_approved_pays_contract_not_billed_minus_copay(spark, dims, rules):
    r = run(spark, dims, [("A", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("1500"), "APPROVED")], rules)["A"]
    assert r["adjudication_status"] == "APPROVED"
    assert r["contracted_allowed_amount"] == Decimal("1000.00")       # we pay the agreed rate, not the bill
    assert r["member_copay_amount"] == Decimal("50.00") and r["net_paid_amount"] == Decimal("950.00")


def test_billed_below_contract_pays_billed(spark, dims, rules):
    r = run(spark, dims, [("A", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("600"), "APPROVED")], rules)["A"]
    assert r["contracted_allowed_amount"] == Decimal("600.00")


def test_outside_policy_period_auto_denied(spark, dims, rules):
    r = run(spark, dims, [("A", 1, "MBR2", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("500"), "APPROVED")], rules)["A"]
    assert r["adjudication_status"] == "AUTO_DENIED" and r["denial_reason"] == "OUTSIDE_POLICY_PERIOD"
    assert r["net_paid_amount"] == 0 and r["denied_amount"] == Decimal("500.00")


def test_policy_boundaries_are_inclusive(spark, dims, rules):
    rows = [("S", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 1, 1), D(2026, 1, 2), D(2026, 1, 5), Decimal("100"), "APPROVED"),
            ("E", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 12, 31), D(2026, 12, 31), D(2026, 12, 31), Decimal("100"), "APPROVED")]
    out = run(spark, dims, rows, rules)
    assert out["S"]["is_policy_active"] and out["E"]["is_policy_active"]


def test_procedure_not_covered(spark, dims, rules):
    r = run(spark, dims, [("A", 1, "MBR1", "1000000001", "27447", "M17.0", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("50000"), "APPROVED")], rules)["A"]
    assert r["denial_reason"] == "PROCEDURE_NOT_COVERED" and r["adjudication_status"] == "AUTO_DENIED"


def test_policy_reason_wins_over_coverage(spark, dims, rules):
    r = run(spark, dims, [("A", 1, "MBR2", "1000000001", "27447", "M17.0", D(2026, 1, 1), D(2026, 1, 2), D(2026, 1, 3), Decimal("1"), "APPROVED")], rules)["A"]
    assert r["denial_reason"] == "OUTSIDE_POLICY_PERIOD"


def test_unknown_coverage_follows_config(spark, dims, rules):
    row = [("A", 1, "MBR2", "1000000001", "27447", "M17.0", D(2026, 11, 1), D(2026, 11, 2), D(2026, 11, 3), Decimal("10"), "APPROVED")]
    assert run(spark, dims, row, rules)["A"]["denial_reason"] == "NO_COVERAGE_RULE"
    lenient = dict(rules, unknown_coverage_action="allow")
    assert run(spark, dims, row, lenient)["A"]["is_denied"] is False


def test_sla_boundary_15_days_is_met_16_is_breached(spark, dims, rules):
    rows = [("OK", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 1), D(2026, 9, 16), Decimal("100"), "APPROVED"),
            ("LATE", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 1), D(2026, 9, 17), Decimal("100"), "APPROVED")]
    out = run(spark, dims, rows, rules)
    assert out["OK"]["sla_status"] == "MET" and out["OK"]["settlement_tat_days"] == 15
    assert out["LATE"]["sla_status"] == "BREACHED" and out["LATE"]["is_sla_breached"]


def test_sla_days_comes_from_config(spark, dims, rules):
    row = [("X", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 1), D(2026, 9, 11), Decimal("100"), "APPROVED")]
    assert run(spark, dims, row, dict(rules, sla_days=7))["X"]["sla_status"] == "BREACHED"


def test_pending_claim_is_open_not_paid_and_ages(spark, dims, rules):
    rows = [("P1", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 11, 1), D(2026, 11, 1), None, Decimal("100"), "PENDING"),
            ("P2", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 11, 20), D(2026, 11, 28), None, Decimal("100"), "PENDING")]
    out = run(spark, dims, rows, rules, as_of=D(2026, 12, 10))
    assert out["P1"]["adjudication_status"] == "PENDING_SETTLEMENT" and out["P1"]["net_paid_amount"] == 0
    assert out["P1"]["expected_payout_amount"] > 0
    assert out["P1"]["sla_status"] == "OPEN_BREACHED" and out["P2"]["sla_status"] == "OPEN_WITHIN_SLA"


def test_missing_fee_goes_to_manual_review_with_warning(spark, dims, rules):
    rows = [("F", 1, "MBR1", "1000000002", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 5), Decimal("100"), "APPROVED")]  # provider w/o network
    r = run(spark, dims, rows, rules)["F"]
    assert r["adjudication_status"] == "MANUAL_REVIEW" and r["net_paid_amount"] == 0
    assert "W302" in [w["code"] for w in r["_warnings"]]


def test_copay_can_be_switched_off(spark, dims, rules):
    row = [("A", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("1500"), "APPROVED")]
    assert run(spark, dims, row, dict(rules, apply_copay=False))["A"]["net_paid_amount"] == Decimal("1000.00")


def test_invalid_report_basis_is_fatal(spark, dims, rules):
    from claims_pipeline.errors import PipelineError
    with pytest.raises(PipelineError):
        run(spark, dims, [("A", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("1"), "APPROVED")], dict(rules, report_month_basis="nope"))


def test_monthly_summary_math_reconciles(spark, dims, rules):
    rows = [("A", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 10), Decimal("1500"), "APPROVED"),
            ("B", 1, "MBR1", "1000000001", "27447", "M17.0", D(2026, 9, 1), D(2026, 9, 2), D(2026, 9, 30), Decimal("8000"), "APPROVED"),
            ("C", 1, "MBR1", "1000000001", "99213", "E11.9", D(2026, 9, 2), D(2026, 9, 2), None, Decimal("700"), "PENDING")]
    m, p, pl, c, f = dims
    adj = R.adjudicate(claim(spark, rows), m, p, pl, c, f, rules, D(2026, 12, 1))
    s = M.monthly_plan_summary(adj).first()
    assert s["total_claim_lines"] == 3 and s["denied_claim_lines"] == 1
    assert s["denial_rate"] == Decimal("0.3333")
    assert s["gross_billed_amount"] == Decimal("10200.00") and s["total_denied_amount"] == Decimal("8000.00")
    assert s["net_paid_amount"] == Decimal("950.00") and s["pending_expected_payout"] == Decimal("665.00")
    assert s["avg_settlement_days"] == Decimal("18.00")      # (8 + 28) / 2, pending excluded
    assert s["sla_breached_lines"] == 1 and s["settled_claim_lines"] == 2
    assert s["sla_breach_rate"] == Decimal("0.5000")


def test_sla_boundary_and_override():
    from claims_pipeline import pipeline as P
    default_rules = P.load_rules("config/business_rules.json")
    assert default_rules["sla_days"] == 15
 
    overridden = P.load_rules("config/business_rules.json", '{"sla_days": 10}')
    assert overridden["sla_days"] == 10
