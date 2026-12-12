/* =====================================================================
   02 · Stored procedures used by ADF.  Idempotent (CREATE OR ALTER).
   ===================================================================== */
GO
CREATE OR ALTER PROCEDURE etl.usp_LogPipelineRun
    @run_id varchar(64), @pipeline_name varchar(128), @activity_name nvarchar(260), @status varchar(20),
    @files_copied int = NULL, @bytes_copied bigint = NULL, @message nvarchar(2000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    INSERT etl.PipelineRunLog (run_id, pipeline_name, activity_name, status, files_copied, bytes_copied, message)
    VALUES (@run_id, @pipeline_name, @activity_name, @status, @files_copied, @bytes_copied, LEFT(@message, 2000));
END
GO
/* One audit row for the stage, plus one per dataset when the notebook's JSON output is supplied.
   The error code is read from the message ("[E901] ...") so ADF does not need to know codes. */
CREATE OR ALTER PROCEDURE etl.usp_LogAudit
    @run_id varchar(64), @batch_id varchar(64), @pipeline_name varchar(128), @stage varchar(40),
    @status varchar(20), @message nvarchar(2000) = NULL, @payload nvarchar(max) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @code varchar(10) = NULL, @pos int = PATINDEX('%[[]E[0-9][0-9][0-9]]%', ISNULL(@message, ''));
    IF @pos > 0 SET @code = SUBSTRING(@message, @pos + 1, 4);
    INSERT dbo.PipelineAuditLog (run_id, batch_id, pipeline_name, stage, status, error_code, message)
    VALUES (@run_id, @batch_id, @pipeline_name, @stage, @status, @code, LEFT(@message, 2000));
    IF @payload IS NOT NULL AND ISJSON(@payload) = 1 AND JSON_QUERY(@payload, '$.datasets') IS NOT NULL
        INSERT dbo.PipelineAuditLog (run_id, batch_id, pipeline_name, stage, dataset, rows_in, rows_valid, rows_quarantined, rows_superseded, status)
        SELECT @run_id, @batch_id, @pipeline_name, @stage, d.dataset,
               COALESCE(d.bronze_rows, d.new_rows), d.valid_rows, d.quarantined_rows, d.superseded_rows, @status
        FROM OPENJSON(@payload, '$.datasets') WITH (
            dataset varchar(64) '$.dataset', bronze_rows bigint '$.bronze_rows', new_rows bigint '$.new_rows',
            valid_rows bigint '$.valid_rows', quarantined_rows bigint '$.quarantined_rows', superseded_rows bigint '$.superseded_rows') d;
END
GO
/* Replace-by-key load from staging into the reporting tables, in ONE transaction.
   1) every staging table must contain exactly the row count Databricks says it sent (else E903)
   2) months present in staging are replaced; other months are untouched
   Running it twice gives the same result. */
CREATE OR ALTER PROCEDURE etl.usp_MergeGold @run_id varchar(64)
AS
BEGIN
    SET NOCOUNT ON; SET XACT_ABORT ON;
    DECLARE @bad nvarchar(1000) = NULL;
    SELECT @bad = STRING_AGG(CONCAT(m.table_name, ' sent=', m.row_count, ' got=', x.n), '; ')
    FROM stg.RunManifest m
    CROSS APPLY (SELECT CASE m.table_name
        WHEN 'stg.InsuranceClaimsSummary' THEN (SELECT COUNT_BIG(*) FROM stg.InsuranceClaimsSummary WHERE run_id = @run_id)
        WHEN 'stg.ProviderPerformance'    THEN (SELECT COUNT_BIG(*) FROM stg.ProviderPerformance WHERE run_id = @run_id)
        WHEN 'stg.DenialReasonSummary'    THEN (SELECT COUNT_BIG(*) FROM stg.DenialReasonSummary WHERE run_id = @run_id)
        WHEN 'stg.DataQualitySummary'     THEN (SELECT COUNT_BIG(*) FROM stg.DataQualitySummary WHERE run_id = @run_id)
        WHEN 'stg.RejectedRecordSample'   THEN (SELECT COUNT_BIG(*) FROM stg.RejectedRecordSample WHERE run_id = @run_id)
        END AS n) x
    WHERE m.run_id = @run_id AND x.n <> m.row_count;
    IF @bad IS NOT NULL OR NOT EXISTS (SELECT 1 FROM stg.RunManifest WHERE run_id = @run_id)
    BEGIN
        DECLARE @msg nvarchar(2000) = CONCAT('[E903] SQL load reconciliation failed for run ', @run_id, ': ', ISNULL(@bad, 'no manifest rows'));
        THROW 50903, @msg, 1;
    END

    BEGIN TRAN;
        DELETE t FROM dbo.InsuranceClaimsSummary t WHERE t.report_month IN (SELECT DISTINCT report_month FROM stg.InsuranceClaimsSummary WHERE run_id = @run_id);
        INSERT dbo.InsuranceClaimsSummary (report_month, plan_type, plan_name, total_claims, total_claim_lines, denied_claim_lines, denial_rate,
            pending_claim_lines, manual_review_lines, settled_claim_lines, sla_breached_lines, open_breach_lines, sla_breach_rate, avg_settlement_days,
            gross_billed_amount, contracted_allowed_amount, total_denied_amount, member_copay_amount, net_paid_amount, pending_expected_payout, run_id)
        SELECT report_month, plan_type, plan_name, total_claims, total_claim_lines, denied_claim_lines, denial_rate,
            pending_claim_lines, manual_review_lines, settled_claim_lines, sla_breached_lines, open_breach_lines, sla_breach_rate, avg_settlement_days,
            gross_billed_amount, contracted_allowed_amount, total_denied_amount, member_copay_amount, net_paid_amount, pending_expected_payout, run_id
        FROM stg.InsuranceClaimsSummary WHERE run_id = @run_id;

        DELETE t FROM dbo.ProviderPerformance t WHERE t.report_month IN (SELECT DISTINCT report_month FROM stg.ProviderPerformance WHERE run_id = @run_id);
        INSERT dbo.ProviderPerformance (report_month, provider_npi, provider_name, provider_network, provider_city, provider_state, total_claim_lines,
            denied_claim_lines, denial_rate, settled_claim_lines, sla_breached_lines, sla_breach_rate, avg_settlement_days, gross_billed_amount,
            contracted_allowed_amount, total_denied_amount, billed_above_contract_amount, net_paid_amount, run_id)
        SELECT report_month, provider_npi, provider_name, provider_network, provider_city, provider_state, total_claim_lines,
            denied_claim_lines, denial_rate, settled_claim_lines, sla_breached_lines, sla_breach_rate, avg_settlement_days, gross_billed_amount,
            contracted_allowed_amount, total_denied_amount, billed_above_contract_amount, net_paid_amount, run_id
        FROM stg.ProviderPerformance WHERE run_id = @run_id;

        DELETE t FROM dbo.DenialReasonSummary t WHERE t.report_month IN (SELECT DISTINCT report_month FROM stg.DenialReasonSummary WHERE run_id = @run_id);
        INSERT dbo.DenialReasonSummary (report_month, plan_type, denial_reason, denied_claim_lines, denied_amount, run_id)
        SELECT report_month, plan_type, denial_reason, denied_claim_lines, denied_amount, run_id FROM stg.DenialReasonSummary WHERE run_id = @run_id;

        DELETE FROM dbo.DataQualitySummary WHERE run_id = @run_id;
        INSERT dbo.DataQualitySummary (run_id, dataset, severity, error_code, error_column, record_count)
        SELECT run_id, dataset, severity, error_code, error_column, record_count FROM stg.DataQualitySummary WHERE run_id = @run_id;

        DELETE FROM dbo.RejectedRecordSample WHERE run_id = @run_id;
        INSERT dbo.RejectedRecordSample (run_id, dataset, source_file, error_code, error_column, raw_record)
        SELECT run_id, dataset, source_file, error_code, error_column, raw_record FROM stg.RejectedRecordSample WHERE run_id = @run_id;
    COMMIT;
    SELECT 'ok' AS result, (SELECT COUNT(*) FROM dbo.InsuranceClaimsSummary) AS summary_rows;
END
GO
/* ---------- views for the dashboard ---------- */
CREATE OR ALTER VIEW dbo.vw_DataQualityLatest AS
SELECT q.*, c.description, c.action_hint
FROM dbo.DataQualitySummary q
LEFT JOIN etl.ErrorCodeCatalog c ON c.error_code = q.error_code
WHERE q.run_id = (SELECT TOP 1 run_id FROM dbo.DataQualitySummary ORDER BY loaded_at_utc DESC);
GO
CREATE OR ALTER VIEW dbo.vw_RunHistory AS
SELECT run_id, batch_id, stage, dataset, rows_in, rows_valid, rows_quarantined, rows_superseded, status, error_code, message, logged_at_utc
FROM dbo.PipelineAuditLog;
GO
