# Healthcare Insurance Claims Analytics Platform
An end-to-end, metadata-driven cloud data engineering platform built on **Azure Data Factory**, 
**Azure Data Lake Storage Gen2**, **Azure Databricks (Unity Catalog + Delta Lake)**, **Azure SQL Database**, **Azure Key Vault**, and **Power BI**.

The platform ingests multi-format healthcare claims, member enrolment, provider directory, and contracted fee schedules, enforces strict contract-based data quality and quarantine rules, adjudicates claims against policy coverage and 15-day SLA rules, and serves reconciled executive KPIs to Power BI.

## 1. Architecture Overview

┌──────────────────────┐      ┌──────────────────────────────────────────┐
│  Azure Blob Storage  │      │        Azure Data Factory (ADF)          │
│     (rawdata/)       │─────▶│  pl_master_claims                        │
│  CSV & JSONL Files   │      │   ├─ pl_ingest_all (etl.DatasetControl)  │
└──────────────────────┘      │   └─ pl_ingest_dataset (Skip-if-exists)  │
                              └────────────────────┬─────────────────────┘
                                                   │ Binary Copy (Unchanged)
                                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                    Azure Data Lake Storage Gen2 (ADLS)                 │
│                                                                        │
│   landing/  ──▶  bronze/ (Delta, String-typed + Lineage)               │
│                     │                                                  │
│                     ├──▶ silver/ (Delta, Typed, Adjudicated, SLA)      │
│                     ├──▶ quarantine/ (Delta + Error Codes E101–E501)   │
│                     └──▶ gold/ (Delta Monthly Financial & SLA KPIs)    │
└──────────────────────────────────────────────────┬─────────────────────┘
                                                   │ JDBC + RunManifest
                                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                     Azure SQL Database (sqldb-healthcare-claims-p5)    │
│                                                                        │
│   stg.* (Staging) ──▶ [etl.usp_MergeGold] ──▶ dbo.* (Serving Layer)    │
│   etl.DatasetControl | etl.ErrorCodeCatalog | dbo.PipelineAuditLog     │
└──────────────────────────────────────────────────┬─────────────────────┘
                                                   │ Import Mode
                                                   ▼
                                      ┌─────────────────────────┐
                                      │    Power BI Desktop     │
                                      │  Executive Claims & SLA │
                                      └─────────────────────────┘

## Key Architectural Choices

Metadata-Driven & Idempotent Ingestion: etl.DatasetControl drives pl_ingest_all → pl_ingest_dataset. Each file is checked via Get Metadata (exists) before copying; already-landed files are logged as Skipped in etl.PipelineRunLog so timestamps remain untouched and Databricks Auto Loader never re-ingests duplicate batches.

Contract-Driven Medallion Architecture: All 6 datasets (fee_schedule, plans, providers, members, plan_coverage, claims) are governed by JSON schemas in contracts/*.json and configurable business rules in config/business_rules.json (overridable at runtime via ADF parameters).

Zero-Secret-Leak Security: Credentials (sql-user, sql-password, databricks-token) are stored in Azure Key Vault (kv-healthcare-claims-p5) and accessed via Managed Identity and Databricks Secret Scope (kv-claims-scope).

Atomic Serving & Circuit Breakers: Reject-rate thresholds ([E901]), reconciliation checks ([E902]), and SQL manifest verification ([E903]) prevent corrupt or partial data from ever reaching dbo.*.
 
 
## 2. Repository Structure
Show Code
 
 
Download diagram SVG
 
## 3. Data Reconciliation & Verified Pipeline Metrics

Every pipeline run enforces strict row conservation:
$$\text{Bronze Rows} = \text{Silver Valid} + \text{Quarantined} + \text{Superseded}$$
 
Dataset	Bronze Rows	Silver Valid	Quarantined	Superseded	Reject %

plans	4	4	0	0	0.00%

plan_coverage	120	120	0	0	0.00%

fee_schedule	87	87	0	0	0.00%

members	45,000	45,000	0	0	0.00%

providers	652	650	2	0	0.31%

claims	102,214	100,295	1,919	0	1.88%
 
## Claims Adjudication & Financial Totals (dbo.InsuranceClaimsSummary)

Total Valid Claim Lines: 100,295 across 53,217 distinct claims

## Adjudication Breakdown:

APPROVED (settled, paid at contract less copay): 82,355 lines

AUTO_DENIED (outside policy period or uncovered CPT): 7,885 lines

PENDING_SETTLEMENT (awaiting settlement date): 7,141 lines,

MANUAL_REVIEW (out-of-network provider or unpriced CPT): 2,914 lines

15-Day SLA Tracking: 12,082 settled lines breached SLA (> 15 days); 7,954 open lines aged > 15 days

## Financial Totals (INR):

Gross Billed Amount: ₹646,246,530.00

Contracted Allowed Amount: ₹388,168,310.00

Total Denied Amount: ₹78,841,350.00

Member Copay Amount: ₹34,164,886.00

Net Paid Amount: ₹325,443,468.50

Expected Pending Payout: ₹28,559,955.50
 
 
## 4. Error Handling & Observability
- All pipeline failures and record-level rejections map to etl.ErrorCodeCatalog (34 codes) and log automatically to dbo.PipelineAuditLog:
 
- Fatal Pipeline Circuit Breakers (E001–E005, E901–E904): Halt execution immediately and trigger stage-specific ADF failure branches (act_log_<stage>_fail → fail_<stage>), surfacing exact error codes in both ADF Monitor and SQL.

- Record-Level Quarantine (E101–E501): Bad records (e.g., E301 orphan member_id, E201 duplicate claim lines, E103 truncated NPI, E401 settlement before submission, E106 non-positive billed amount) are isolated into quarantine.* Delta tables without blocking valid claims.
 
 
## 5. Running Locally & CI Verification
Install dependencies and run the full pytest unit test suite:
 
bash:

pip install -r requirements.txt

python -m pytest -v

Use code with caution.
 
Every Pull Request into main automatically runs GitHub Actions CI (.github/workflows/ci.yml) to verify unit tests, notebook Python compilation, and contract consistency before merge.
