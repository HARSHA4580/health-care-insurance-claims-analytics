"""Error / warning code catalogue. Single source of truth.

The same catalogue is loaded into Azure SQL (etl.ErrorCodeCatalog) by
tools/gen_error_catalog_sql.py so dashboards can explain every code.
Severity:  ERROR   -> record is quarantined (never reaches silver)
           WARNING -> record continues, flag is stored with the record
           FATAL   -> the batch stops, ADF run fails
"""

CATALOG = {
    # --- file / schema level -------------------------------------------------
    "E001": ("FATAL", "Required dataset has no files", "Check the source folder and the ADF copy log"),
    "E002": ("FATAL", "Required column missing from source (schema drift)", "Fix the source export or add an alias in the contract"),
    "E003": ("FATAL", "Contract or configuration invalid / missing", "Fix contracts/*.json or config/business_rules.json"),
    "E004": ("FATAL", "Required notebook parameter missing", "Pass the parameter from the ADF pipeline"),
    "E005": ("FATAL", "File copy from source to the lake failed", "See etl.PipelineRunLog for the file and message"),
    # --- column level --------------------------------------------------------
    "E101": ("ERROR", "Required value is null or blank", "Ask the source system to supply the value"),
    "E102": ("ERROR", "Data type mismatch (cannot cast value)", "Source sent text where a number/boolean was expected"),
    "E103": ("ERROR", "Value does not match the required format", "e.g. truncated NPI, malformed code"),
    "E104": ("ERROR", "Date cannot be parsed with any accepted format", "Add the format to the contract or fix the source"),
    "E105": ("ERROR", "Value is not in the allowed list", "New code value: extend the contract if legitimate"),
    "E106": ("ERROR", "Value outside the allowed range", "e.g. negative or zero billed amount"),
    # --- keys ----------------------------------------------------------------
    "E201": ("ERROR", "Duplicate key (repeat submission)", "Later copies are quarantined, first is kept"),
    # --- referential ---------------------------------------------------------
    "E301": ("ERROR", "Orphan member_id: not in enrolment", "Enrolment file is missing the member"),
    "E302": ("ERROR", "Orphan provider_npi: not in provider directory", "Provider directory is missing the provider"),
    "E303": ("ERROR", "Orphan plan_id: not in plans reference", "Plans reference is missing the plan"),
    # --- business row rules --------------------------------------------------
    "E401": ("ERROR", "settlement_date earlier than submission_date", "Date capture error at source"),
    "E402": ("ERROR", "submission_date earlier than service_date", "Date capture error at source"),
    "E403": ("ERROR", "settlement_date missing for a non-PENDING claim", "Settled claim without a settlement date"),
    "E404": ("ERROR", "policy_end_date earlier than policy_start_date", "Enrolment data error"),
    # --- JSON ----------------------------------------------------------------
    "E501": ("ERROR", "Corrupt / unparseable JSON line", "Truncated or non-JSON line in provider file"),
    # --- run level -----------------------------------------------------------
    "E901": ("FATAL", "Reject-rate threshold breached", "Too many bad records: investigate before publishing"),
    "E902": ("FATAL", "Reconciliation failed: bronze != valid + quarantined + superseded", "Records were lost: do not publish"),
    "E903": ("FATAL", "Azure SQL load reconciliation failed", "Row counts in staging and target differ"),
    "E904": ("FATAL", "Unexpected processing failure", "See the run log for the stack trace"),
    # --- warnings ------------------------------------------------------------
    "W001": ("WARNING", "Optional column missing from source", "Column is filled with null"),
    "W002": ("WARNING", "New unknown column found in source (schema evolution)", "Add it to the contract if needed"),
    "W101": ("WARNING", "Optional value is blank", "Kept as null"),
    "W102": ("WARNING", "Optional value has wrong type", "Kept as null"),
    "W103": ("WARNING", "Optional value has unexpected format", "Kept as null"),
    "W105": ("WARNING", "Optional value not in allowed list", "Kept as null"),
    "W301": ("WARNING", "No contracted fee found for provider network + CPT", "Claim sent to MANUAL_REVIEW, paid 0"),
    "W302": ("WARNING", "Provider has no network (cannot price claim)", "Fix provider directory"),
    "W303": ("WARNING", "Our adjudication differs from the source claim_status", "Reconciliation insight, not an error"),
    "W304": ("WARNING", "No coverage rule for plan + CPT", "Treated per config unknown_coverage_action"),
}


class PipelineError(Exception):
    """Raised for FATAL conditions. The message always starts with the code."""

    def __init__(self, code: str, detail: str):
        if code not in CATALOG:
            raise ValueError(f"unknown error code {code}")
        self.code = code
        self.detail = detail
        super().__init__(f"[{code}] {CATALOG[code][1]}: {detail}")


class ContractError(PipelineError):
    pass


def severity(code: str) -> str:
    return CATALOG[code][0]
