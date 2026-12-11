/* =====================================================================
   03 · Control table seed (Option B: preserves rawdata/landing & rawdata/reference layout)
   ===================================================================== */
ALTER TABLE etl.DatasetControl ALTER COLUMN file_extension varchar(64) NOT NULL;
GO

MERGE etl.DatasetControl AS t
USING (VALUES
 ('plans',         'rawdata', 'reference',         'landing', 'plans',         'plans.csv',         1, 1, 10),
 ('plan_coverage', 'rawdata', 'reference',         'landing', 'plan_coverage', 'plan_coverage.csv', 1, 1, 10),
 ('fee_schedule',  'rawdata', 'reference',         'landing', 'fee_schedule',  'fee_schedule.csv',  1, 1, 10),
 ('members',       'rawdata', 'landing/members',   'landing', 'members',       '*.csv',             1, 1, 20),
 ('providers',     'rawdata', 'landing/providers', 'landing', 'providers',     '*.json',            1, 1, 20),
 ('claims',        'rawdata', 'landing/claims',    'landing', 'claims',        '*.csv',             1, 1, 30)
) AS s (dataset_name, source_container, source_folder, target_container, target_folder, file_extension, is_required, is_enabled, load_order)
ON t.dataset_name = s.dataset_name
WHEN MATCHED THEN UPDATE SET source_container = s.source_container, source_folder = s.source_folder, target_container = s.target_container,
     target_folder = s.target_folder, file_extension = s.file_extension, is_required = s.is_required, is_enabled = s.is_enabled, load_order = s.load_order
WHEN NOT MATCHED THEN INSERT (dataset_name, source_container, source_folder, target_container, target_folder, file_extension, is_required, is_enabled, load_order)
     VALUES (s.dataset_name, s.source_container, s.source_folder, s.target_container, s.target_folder, s.file_extension, s.is_required, s.is_enabled, s.load_order);

SELECT * FROM etl.DatasetControl ORDER BY load_order;
