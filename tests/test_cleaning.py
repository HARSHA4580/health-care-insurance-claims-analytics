"""One test per error code and per cleaning behaviour. Data is inline (no data files in Git)."""
import pytest
from pyspark.sql import functions as F
from claims_pipeline import cleaning as C, pipeline as P
from claims_pipeline.errors import ContractError, CATALOG


def contract(contracts_dir, name):
    return C.load_contract(f"{contracts_dir}/{name}.json")


def bronze(spark, rows, cols):
    df = spark.createDataFrame(rows, cols)
    return (df.withColumn("_source_file", F.lit("f1.csv")).withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit("b")).withColumn("_run_id", F.lit("r")))


CLAIM_COLS = ["claim_id", "line_no", "member_id", "provider_npi", "icd10_code", "cpt_code", "service_date",
              "submission_date", "settlement_date", "billed_amount", "claim_status"]
GOOD = ("CLM70000001", "1", "MBR3000001", "1003000000", "E11.9", "99213", "2026-09-09", "2026-09-10", "2026-09-20", "1030.00", "APPROVED")


def run_claims(spark, contracts_dir, rows, cols=CLAIM_COLS):
    c = contract(contracts_dir, "claims")
    df, rep = C.apply_contract(bronze(spark, rows, cols), c)
    return df, rep


def codes(df):
    return {r["claim_id"]: sorted(e["code"] for e in r["_errors"]) for r in df.select("claim_id", "_errors").collect()}


def test_good_row_has_no_errors(spark, contracts_dir):
    df, _ = run_claims(spark, contracts_dir, [GOOD])
    assert codes(df)["CLM70000001"] == []


@pytest.mark.parametrize("raw,expected", [
    ("1003000000", "1003000000"), ("NPI1003000000", "1003000000"), ("10030 00000", "1003000000"),
    ("npi 1003000000", "1003000000")])
def test_npi_is_standardised(spark, contracts_dir, raw, expected):
    row = list(GOOD); row[3] = raw
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert df.first()["provider_npi"] == expected and df.first()["_errors"] == []


def test_truncated_npi_is_E103(spark, contracts_dir):
    row = list(GOOD); row[3] = "100300222"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert codes(df)["CLM70000001"] == ["E103"]


@pytest.mark.parametrize("raw", ["e11.9", "E119", "E11 .9", " e119 "])
def test_icd10_normalised(spark, contracts_dir, raw):
    row = list(GOOD); row[4] = raw
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert df.first()["icd10_code"] == "E11.9" and df.first()["_errors"] == []


def test_icd10_long_code(spark, contracts_dir):
    row = list(GOOD); row[4] = "s83511a"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert df.first()["icd10_code"] == "S83.511A"


@pytest.mark.parametrize("raw,expected", [("₹1,090", "1090.00"), ("Rs. 750", "750.00"), ("Rs 1,250.50", "1250.50"),
                                          ("INR 99", "99.00"), ("1,090.00", "1090.00"), ("550", "550.00")])
def test_money_cleaning(spark, contracts_dir, raw, expected):
    row = list(GOOD); row[9] = raw
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert str(df.first()["billed_amount"]) == expected and df.first()["_errors"] == []


@pytest.mark.parametrize("raw", ["2026-10-28", "28-10-2026", "28/10/2026", "2026/10/28"])
def test_multiple_date_formats(spark, contracts_dir, raw):
    row = list(GOOD); row[6] = raw; row[7] = "2026-10-29"; row[8] = "2026-11-02"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert str(df.first()["service_date"]) == "2026-10-28" and df.first()["_errors"] == []


def test_unparseable_date_E104(spark, contracts_dir):
    row = list(GOOD); row[6] = "31-02-2026"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E104" in codes(df)["CLM70000001"]


def test_null_required_E101(spark, contracts_dir):
    row = list(GOOD); row[2] = "  "
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E101" in codes(df)["CLM70000001"]


def test_type_mismatch_E102(spark, contracts_dir):
    row = list(GOOD); row[1] = "two"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E102" in codes(df)["CLM70000001"]


def test_amount_not_numeric_E102(spark, contracts_dir):
    row = list(GOOD); row[9] = "free"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E102" in codes(df)["CLM70000001"]


@pytest.mark.parametrize("amt", ["-50.00", "0", "0.00"])
def test_non_positive_amount_E106(spark, contracts_dir, amt):
    row = list(GOOD); row[9] = amt
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E106" in codes(df)["CLM70000001"]


def test_unknown_status_E105(spark, contracts_dir):
    row = list(GOOD); row[10] = "WHATEVER"
    df, _ = run_claims(spark, contracts_dir, [tuple(row)])
    assert "E105" in codes(df)["CLM70000001"]


def test_row_rules_E401_E403(spark, contracts_dir):
    c = contract(contracts_dir, "claims")
    r1 = list(GOOD); r1[0] = "CLM70000001"; r1[8] = "2026-09-05"          # settled before submitted
    r2 = list(GOOD); r2[0] = "CLM70000002"; r2[8] = ""                     # APPROVED but no settlement date
    r3 = list(GOOD); r3[0] = "CLM70000003"; r3[8] = ""; r3[10] = "PENDING"  # legitimately open
    df, _ = C.apply_contract(bronze(spark, [tuple(r1), tuple(r2), tuple(r3)], CLAIM_COLS), c)
    df = C.apply_row_rules(df, c["row_rules"])
    out = codes(df)
    assert out["CLM70000001"] == ["E401"] and out["CLM70000002"] == ["E403"] and out["CLM70000003"] == []


def test_duplicates_quarantined_first_kept(spark, contracts_dir):
    c = contract(contracts_dir, "claims")
    df, _ = C.apply_contract(bronze(spark, [GOOD, GOOD, GOOD[:1] + ("2",) + GOOD[2:]], CLAIM_COLS), c)
    df = C.flag_duplicates(df, ["claim_id", "line_no"], "first", "quarantine")
    valid, bad = C.split_valid_invalid(df)
    assert valid.count() == 2 and bad.count() == 1          # line 2 of same claim is NOT a duplicate
    assert bad.first()["_errors"][0]["code"] == "E201"


def test_valid_copy_beats_invalid_copy(spark, contracts_dir):
    c = contract(contracts_dir, "claims")
    bad_first = list(GOOD); bad_first[9] = "-1"
    df, _ = C.apply_contract(bronze(spark, [tuple(bad_first), GOOD], CLAIM_COLS), c)
    df = C.flag_duplicates(df, ["claim_id", "line_no"], "first", "quarantine")
    valid, _ = C.split_valid_invalid(df)
    assert valid.count() == 1


def test_orphan_member_E301(spark, contracts_dir):
    c = contract(contracts_dir, "claims")
    df, _ = C.apply_contract(bronze(spark, [GOOD], CLAIM_COLS), c)
    ref = spark.createDataFrame([("MBR9999999",)], ["member_id"])
    df = C.flag_orphans(df, "member_id", ref, "member_id", "E301")
    assert codes(df)["CLM70000001"] == ["E301"]


def test_orphan_not_double_reported_when_format_bad(spark, contracts_dir):
    c = contract(contracts_dir, "claims")
    row = list(GOOD); row[3] = "100300222"
    df, _ = C.apply_contract(bronze(spark, [tuple(row)], CLAIM_COLS), c)
    ref = spark.createDataFrame([("1003000000",)], ["provider_npi"])
    df = C.flag_orphans(df, "provider_npi", ref, "provider_npi", "E302")
    assert codes(df)["CLM70000001"] == ["E103"]


# ---------------------------------------------------------------- schema drift
def test_header_variations_and_alias(spark, contracts_dir):
    cols = ["Claim ID", "LINE_NO", "memberId", "NPI", "ICD10", "CPT", "Service Date", "submission-date",
            "Settlement_Date", "Billed", "Status"]
    df, rep = run_claims(spark, contracts_dir, [GOOD], cols)
    assert df.first()["_errors"] == [] and rep["missing_optional"] == []


def test_extra_column_reported_not_fatal(spark, contracts_dir):
    df, rep = run_claims(spark, contracts_dir, [GOOD + ("x",)], CLAIM_COLS + ["new_field"])
    assert rep["unknown_columns"] == ["new_field"] and df.first()["_errors"] == []


def test_missing_required_column_is_fatal_E002(spark, contracts_dir):
    with pytest.raises(ContractError) as ex:
        run_claims(spark, contracts_dir, [GOOD[:6] + GOOD[7:]], CLAIM_COLS[:6] + CLAIM_COLS[7:])
    assert ex.value.code == "E002" and "service_date" in str(ex.value)


def test_missing_optional_column_is_warning_only(spark, contracts_dir):
    cols = [c for c in CLAIM_COLS if c != "settlement_date"]
    row = tuple(v for c, v in zip(CLAIM_COLS, GOOD) if c != "settlement_date")
    _, rep = run_claims(spark, contracts_dir, [row], cols)
    assert rep["missing_optional"] == ["settlement_date"]


# ---------------------------------------------------------------- JSON
PROV = ['{"provider_npi": "1003000000", "provider_name": "A Hospital", "network": "gold", "address": {"city": "pune", "state": "MH", "pincode": "411001"}, "specialities": ["X"]}',
        '{"provider_npi": "1003000037", "provider_name": "B", "provider_type": "CLINIC"}',
        '{"provider_npi": "1003004440", "provider_name": "Care Clinic Pune", "network": "SILVER", "address": ',
        'NULL', '', '   ']


def test_json_lines_corrupt_and_blank(spark, contracts_dir):
    c = contract(contracts_dir, "providers")
    df = bronze(spark, [(x,) for x in PROV], ["raw_line"])
    out, _ = C.apply_contract(df, c)
    assert out.count() == 4                                  # blank lines are not records
    bad = out.filter(F.size("_errors") > 0).collect()
    assert len(bad) == 2 and all("E501" in [e["code"] for e in r["_errors"]] for r in bad)


def test_json_nested_path_and_missing_optional_key(spark, contracts_dir):
    c = contract(contracts_dir, "providers")
    out, _ = C.apply_contract(bronze(spark, [(PROV[0],), (PROV[1],)], ["raw_line"]), c)
    rows = {r["provider_npi"]: r for r in out.collect()}
    assert rows["1003000000"]["city"] == "Pune" and rows["1003000000"]["network"] == "GOLD"
    assert rows["1003000037"]["network"] is None and rows["1003000037"]["_errors"] == []   # missing key is fine


def test_unknown_network_is_warning_not_error(spark, contracts_dir):
    c = contract(contracts_dir, "providers")
    line = '{"provider_npi": "1003000000", "provider_name": "A", "network": "PLATINUM"}'
    out, _ = C.apply_contract(bronze(spark, [(line,)], ["raw_line"]), c)
    r = out.first()
    assert r["_errors"] == [] and [w["code"] for w in r["_warnings"]] == ["W105"]


# ---------------------------------------------------------------- catalogue
def test_every_code_used_in_contracts_exists(contracts_dir):
    import glob, json
    for f in glob.glob(f"{contracts_dir}/*.json"):
        c = json.load(open(f))
        for r in c.get("row_rules", []) + c.get("references", []):
            assert r["code"] in CATALOG


def test_bad_contract_is_E003(tmp_path):
    p = tmp_path / "x.json"; p.write_text('{"dataset": "x"}')
    with pytest.raises(ContractError) as ex:
        C.load_contract(str(p))
    assert ex.value.code == "E003"


def test_reconciliation_and_threshold(rules):
    from claims_pipeline.errors import PipelineError
    assert P.check_reconciliation("members", 10, 8, 1, "drop") == 1
    with pytest.raises(PipelineError) as ex:
        P.check_reconciliation("claims", 10, 8, 1, "quarantine")
    assert ex.value.code == "E902"
    with pytest.raises(PipelineError) as ex:
        P.check_reject_threshold("claims", 100, 50, rules)
    assert ex.value.code == "E901"
    assert P.check_reject_threshold("claims", 100, 5, rules) == 5.0


def test_dependency_order_from_contracts(contracts_dir):
    order = P.dependency_order(P.load_contracts(contracts_dir))
    assert order.index("plans") < order.index("members") < order.index("claims")
    assert order.index("providers") < order.index("claims") and order.index("fee_schedule") < order.index("claims")


def test_circular_dependency_is_E003():
    from claims_pipeline.errors import PipelineError
    with pytest.raises(PipelineError) as ex:
        P.dependency_order({"a": {"references": [{"dataset": "b"}]}, "b": {"depends_on": ["a"]}})
    assert ex.value.code == "E003"
