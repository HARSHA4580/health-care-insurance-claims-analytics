/* =====================================================================
   01 · Azure SQL schema.  Run once, as the Entra admin, in the target database.
   Idempotent: safe to re-run.
   ===================================================================== */
IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl');
IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
GO

/* ---------- control: what ADF ingests (add a row = add a dataset, no pipeline change) ---------- */
IF OBJECT_ID('etl.DatasetControl') IS NULL
CREATE TABLE etl.DatasetControl (
    dataset_name      varchar(64)  NOT NULL PRIMARY KEY,   -- must equal contracts/<dataset>.json "dataset"
    source_container  varchar(63)  NOT NULL,
    source_folder     varchar(200) NOT NULL,
    target_container  varchar(63)  NOT NULL,
    target_folder     varchar(200) NOT NULL,
    file_extension    varchar(10)  NOT NULL,               -- e.g. .csv  .json
    is_required       bit          NOT NULL DEFAULT 1,
    is_enabled        bit          NOT NULL DEFAULT 1,
    load_order        int          NOT NULL DEFAULT 100,
    notes             nvarchar(400) NULL
);
GO
IF OBJECT_ID('etl.ErrorCodeCatalog') IS NULL
CREATE TABLE etl.ErrorCodeCatalog (
    error_code   varchar(10)  NOT NULL PRIMARY KEY,
    severity     varchar(10)  NOT NULL,
    description  nvarchar(300) NOT NULL,
    action_hint  nvarchar(300) NULL
);
GO
/* ---------- operations: per-file copy log + audit ---------- */
IF OBJECT_ID('etl.PipelineRunLog') IS NULL
CREATE TABLE etl.PipelineRunLog (
    log_id        bigint IDENTITY(1,1) PRIMARY KEY,
    run_id        varchar(64)  NOT NULL,
    pipeline_name varchar(128) NOT NULL,
    activity_name nvarchar(260) NOT NULL,
    status        varchar(20)  NOT NULL,
    files_copied  int NULL,
    bytes_copied  bigint NULL,
    message       nvarchar(2000) NULL,
    logged_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('dbo.PipelineAuditLog') IS NULL
CREATE TABLE dbo.PipelineAuditLog (
    audit_id         bigint IDENTITY(1,1) PRIMARY KEY,
    run_id           varchar(64)  NOT NULL,
    batch_id         varchar(64)  NOT NULL,
    pipeline_name    varchar(128) NOT NULL,
    stage            varchar(40)  NOT NULL,          -- START | BRONZE | SILVER | GOLD | SERVE | END
    dataset          varchar(64)  NULL,
    rows_in          bigint NULL,                    -- bronze rows
    rows_valid       bigint NULL,                    -- silver rows
    rows_quarantined bigint NULL,
    rows_superseded  bigint NULL,
    status           varchar(20)  NOT NULL,          -- STARTED | SUCCEEDED | FAILED
    error_code       varchar(10)  NULL,
    message          nvarchar(2000) NULL,
    logged_at_utc    datetime2 NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
/* ---------- reporting (what Power BI reads) ---------- */
IF OBJECT_ID('dbo.InsuranceClaimsSummary') IS NULL
CREATE TABLE dbo.InsuranceClaimsSummary (
    report_month varchar(7) NOT NULL, plan_type varchar(30) NOT NULL, plan_name nvarchar(100) NULL,
    total_claims bigint, total_claim_lines bigint, denied_claim_lines bigint, denial_rate decimal(7,4),
    pending_claim_lines bigint, manual_review_lines bigint, settled_claim_lines bigint,
    sla_breached_lines bigint, open_breach_lines bigint, sla_breach_rate decimal(7,4), avg_settlement_days decimal(7,2),
    gross_billed_amount decimal(18,2), contracted_allowed_amount decimal(18,2), total_denied_amount decimal(18,2),
    member_copay_amount decimal(18,2), net_paid_amount decimal(18,2), pending_expected_payout decimal(18,2),
    run_id varchar(64) NOT NULL, loaded_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_InsuranceClaimsSummary PRIMARY KEY (report_month, plan_type));
GO
IF OBJECT_ID('dbo.ProviderPerformance') IS NULL
CREATE TABLE dbo.ProviderPerformance (
    report_month varchar(7) NOT NULL, provider_npi varchar(10) NOT NULL, provider_name nvarchar(200), provider_network varchar(20),
    provider_city nvarchar(100), provider_state nvarchar(100),
    total_claim_lines bigint, denied_claim_lines bigint, denial_rate decimal(7,4), settled_claim_lines bigint,
    sla_breached_lines bigint, sla_breach_rate decimal(7,4), avg_settlement_days decimal(7,2),
    gross_billed_amount decimal(18,2), contracted_allowed_amount decimal(18,2), total_denied_amount decimal(18,2),
    billed_above_contract_amount decimal(18,2), net_paid_amount decimal(18,2),
    run_id varchar(64) NOT NULL, loaded_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_ProviderPerformance PRIMARY KEY (report_month, provider_npi));
GO
IF OBJECT_ID('dbo.DenialReasonSummary') IS NULL
CREATE TABLE dbo.DenialReasonSummary (
    report_month varchar(7) NOT NULL, plan_type varchar(30) NOT NULL, denial_reason varchar(40) NOT NULL,
    denied_claim_lines bigint, denied_amount decimal(18,2),
    run_id varchar(64) NOT NULL, loaded_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT PK_DenialReasonSummary PRIMARY KEY (report_month, plan_type, denial_reason));
GO
IF OBJECT_ID('dbo.DataQualitySummary') IS NULL
CREATE TABLE dbo.DataQualitySummary (
    run_id varchar(64) NOT NULL, dataset varchar(64) NOT NULL, severity varchar(10) NOT NULL,
    error_code varchar(10) NOT NULL, error_column nvarchar(100) NULL, record_count bigint NOT NULL,
    loaded_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
GO
IF OBJECT_ID('dbo.RejectedRecordSample') IS NULL
CREATE TABLE dbo.RejectedRecordSample (
    run_id varchar(64) NOT NULL, dataset varchar(64) NOT NULL, source_file nvarchar(500) NULL,
    error_code varchar(10) NOT NULL, error_column nvarchar(100) NULL, raw_record nvarchar(1000) NULL,
    loaded_at_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
GO
/* ---------- staging: Databricks overwrites these (TRUNCATE + insert), the merge proc moves them ---------- */
IF OBJECT_ID('stg.InsuranceClaimsSummary') IS NULL
CREATE TABLE stg.InsuranceClaimsSummary (
    report_month varchar(7), plan_type varchar(30), plan_name nvarchar(100),
    total_claims bigint, total_claim_lines bigint, denied_claim_lines bigint, denial_rate decimal(7,4),
    pending_claim_lines bigint, manual_review_lines bigint, settled_claim_lines bigint,
    sla_breached_lines bigint, open_breach_lines bigint, sla_breach_rate decimal(7,4), avg_settlement_days decimal(7,2),
    gross_billed_amount decimal(18,2), contracted_allowed_amount decimal(18,2), total_denied_amount decimal(18,2),
    member_copay_amount decimal(18,2), net_paid_amount decimal(18,2), pending_expected_payout decimal(18,2), run_id varchar(64));
GO
IF OBJECT_ID('stg.ProviderPerformance') IS NULL
CREATE TABLE stg.ProviderPerformance (
    report_month varchar(7), provider_npi varchar(10), provider_name nvarchar(200), provider_network varchar(20),
    provider_city nvarchar(100), provider_state nvarchar(100),
    total_claim_lines bigint, denied_claim_lines bigint, denial_rate decimal(7,4), settled_claim_lines bigint,
    sla_breached_lines bigint, sla_breach_rate decimal(7,4), avg_settlement_days decimal(7,2),
    gross_billed_amount decimal(18,2), contracted_allowed_amount decimal(18,2), total_denied_amount decimal(18,2),
    billed_above_contract_amount decimal(18,2), net_paid_amount decimal(18,2), run_id varchar(64));
GO
IF OBJECT_ID('stg.DenialReasonSummary') IS NULL
CREATE TABLE stg.DenialReasonSummary (
    report_month varchar(7), plan_type varchar(30), denial_reason varchar(40),
    denied_claim_lines bigint, denied_amount decimal(18,2), run_id varchar(64));
GO
IF OBJECT_ID('stg.DataQualitySummary') IS NULL
CREATE TABLE stg.DataQualitySummary (run_id varchar(64), dataset varchar(64), severity varchar(10), error_code varchar(10), error_column nvarchar(100), record_count bigint);
GO
IF OBJECT_ID('stg.RejectedRecordSample') IS NULL
CREATE TABLE stg.RejectedRecordSample (dataset varchar(64), source_file nvarchar(500), error_code varchar(10), error_column nvarchar(100), raw_record nvarchar(1000), run_id varchar(64));
GO
IF OBJECT_ID('stg.RunManifest') IS NULL
CREATE TABLE stg.RunManifest (table_name varchar(100), row_count bigint, run_id varchar(64));
GO
