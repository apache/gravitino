--
-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--  http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.
--


-- Preserve retired registrations while keeping each external ID unique among active rows.
ALTER TABLE schema_meta
    DROP CONSTRAINT IF EXISTS schema_meta_pkey,
    ADD CONSTRAINT schema_meta_pkey PRIMARY KEY (schema_id, deleted_at);

ALTER TABLE table_meta
    DROP CONSTRAINT IF EXISTS table_meta_pkey,
    ADD CONSTRAINT table_meta_pkey PRIMARY KEY (table_id, deleted_at);

ALTER TABLE topic_meta
    DROP CONSTRAINT IF EXISTS topic_meta_pkey,
    ADD CONSTRAINT topic_meta_pkey PRIMARY KEY (topic_id, deleted_at);

ALTER TABLE view_meta
    DROP CONSTRAINT IF EXISTS view_meta_pkey,
    ADD CONSTRAINT view_meta_pkey PRIMARY KEY (view_id, deleted_at);






-- Preserve policy_relation_meta from pre-2.0 installations, including its existing data.
-- The 2.0 server no longer reads direct object-policy assignments from this table.

ALTER TABLE table_column_version_info
    ALTER COLUMN column_comment TYPE VARCHAR(4096);

-- Support external column names up to 300 characters (including BigQuery).
ALTER TABLE table_column_version_info ALTER COLUMN column_name TYPE VARCHAR(300);

ALTER TABLE model_meta ADD COLUMN IF NOT EXISTS current_version INT NOT NULL DEFAULT 1;
ALTER TABLE model_meta ADD COLUMN IF NOT EXISTS last_version INT NOT NULL DEFAULT 1;
COMMENT ON COLUMN model_meta.current_version IS 'model current version';
COMMENT ON COLUMN model_meta.last_version IS 'model last allocated version';

ALTER TABLE tag_meta ADD COLUMN IF NOT EXISTS allowed_values TEXT DEFAULT NULL;
COMMENT ON COLUMN tag_meta.allowed_values IS 'tag allowed values as a JSON string array, NULL allows any value, [] allows no value';

ALTER TABLE tag_relation_meta ADD COLUMN IF NOT EXISTS tag_value VARCHAR(256) NOT NULL DEFAULT '';
COMMENT ON COLUMN tag_relation_meta.tag_value IS 'tag assignment value, empty string means no value';

ALTER TABLE idp_user_meta ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT TRUE;
COMMENT ON COLUMN idp_user_meta.enabled IS 'whether the user is enabled, 0 is disabled, 1 is enabled';

ALTER TABLE idp_group_meta ADD COLUMN IF NOT EXISTS group_comment VARCHAR(1024) DEFAULT '';
COMMENT ON COLUMN idp_group_meta.group_comment IS 'idp group comment';

ALTER TABLE idp_user_meta ADD COLUMN IF NOT EXISTS audit_info TEXT NOT NULL DEFAULT '{}';
COMMENT ON COLUMN idp_user_meta.audit_info IS 'idp user audit info';

ALTER TABLE idp_group_meta ADD COLUMN IF NOT EXISTS audit_info TEXT NOT NULL DEFAULT '{}';
COMMENT ON COLUMN idp_group_meta.audit_info IS 'idp group audit info';

ALTER TABLE idp_user_group_rel ADD COLUMN IF NOT EXISTS audit_info TEXT NOT NULL DEFAULT '{}';
COMMENT ON COLUMN idp_user_group_rel.audit_info IS 'idp user group relation audit info';

ALTER TABLE tag_relation_meta DROP CONSTRAINT IF EXISTS tag_relation_meta_tag_id_metadata_object_id_metadata_object_key;

CREATE UNIQUE INDEX IF NOT EXISTS uk_ti_mi_mo_tv_del ON tag_relation_meta (tag_id, metadata_object_id, metadata_object_type, tag_value, deleted_at);
CREATE INDEX IF NOT EXISTS tag_relation_meta_idx_tag_id_value ON tag_relation_meta (tag_id, tag_value);

ALTER TABLE job_run_meta ADD COLUMN IF NOT EXISTS job_started_at BIGINT NOT NULL DEFAULT 0;
COMMENT ON COLUMN job_run_meta.job_started_at IS 'job run started at';

CREATE TABLE IF NOT EXISTS policy_tag_relation_meta (
    id BIGSERIAL NOT NULL,
    policy_id BIGINT NOT NULL,
    tag_id BIGINT NOT NULL,
    selector TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (policy_id, tag_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS policy_tag_relation_meta_idx_tag_id ON policy_tag_relation_meta (tag_id);
COMMENT ON TABLE policy_tag_relation_meta IS 'policy tag relation';
COMMENT ON COLUMN policy_tag_relation_meta.id IS 'auto increment id';
COMMENT ON COLUMN policy_tag_relation_meta.policy_id IS 'policy id';
COMMENT ON COLUMN policy_tag_relation_meta.tag_id IS 'tag id';
COMMENT ON COLUMN policy_tag_relation_meta.selector IS 'policy tag selector JSON, NULL matches tag presence';
COMMENT ON COLUMN policy_tag_relation_meta.audit_info IS 'policy tag relation audit info';
COMMENT ON COLUMN policy_tag_relation_meta.current_version IS 'policy tag relation current version';
COMMENT ON COLUMN policy_tag_relation_meta.last_version IS 'policy tag relation last version';
COMMENT ON COLUMN policy_tag_relation_meta.deleted_at IS 'policy tag relation deleted at';

CREATE TABLE IF NOT EXISTS policy_role_relation_meta (
    id BIGSERIAL NOT NULL,
    policy_id BIGINT NOT NULL,
    role_name VARCHAR(128) NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (policy_id, role_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS policy_role_relation_meta_idx_role_name ON policy_role_relation_meta (role_name);
COMMENT ON TABLE policy_role_relation_meta IS 'policy role relation';
COMMENT ON COLUMN policy_role_relation_meta.id IS 'auto increment id';
COMMENT ON COLUMN policy_role_relation_meta.policy_id IS 'policy id';
COMMENT ON COLUMN policy_role_relation_meta.role_name IS 'role name referenced by the policy content';
COMMENT ON COLUMN policy_role_relation_meta.current_version IS 'policy role relation current version';
COMMENT ON COLUMN policy_role_relation_meta.last_version IS 'policy role relation last version';
COMMENT ON COLUMN policy_role_relation_meta.deleted_at IS 'policy role relation deleted at';

ALTER TABLE job_run_meta ADD COLUMN IF NOT EXISTS runtime_job_template TEXT DEFAULT NULL;
COMMENT ON COLUMN job_run_meta.runtime_job_template IS 'job run runtime job template';

CREATE TABLE IF NOT EXISTS semantic_model_meta (
    semantic_model_id BIGINT NOT NULL,
    semantic_model_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    active_version INT NOT NULL DEFAULT 0,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (semantic_model_id),
    UNIQUE (schema_id, semantic_model_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS semantic_model_meta_idx_metalake_id ON semantic_model_meta (metalake_id);
CREATE INDEX IF NOT EXISTS semantic_model_meta_idx_catalog_id ON semantic_model_meta (catalog_id);
COMMENT ON TABLE semantic_model_meta IS 'semantic model metadata';

COMMENT ON COLUMN semantic_model_meta.semantic_model_id IS 'semantic model id';
COMMENT ON COLUMN semantic_model_meta.semantic_model_name IS 'semantic model name';
COMMENT ON COLUMN semantic_model_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN semantic_model_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN semantic_model_meta.schema_id IS 'schema id';
COMMENT ON COLUMN semantic_model_meta.audit_info IS 'semantic model identity audit info';
COMMENT ON COLUMN semantic_model_meta.current_version IS 'current version';
COMMENT ON COLUMN semantic_model_meta.active_version IS 'published revision, 0 if none';
COMMENT ON COLUMN semantic_model_meta.last_version IS 'last allocated version';
COMMENT ON COLUMN semantic_model_meta.deleted_at IS 'semantic model deleted at';

CREATE TABLE IF NOT EXISTS semantic_model_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    semantic_model_id BIGINT NOT NULL,
    version INT NOT NULL,
    publication_status VARCHAR(32) NOT NULL DEFAULT 'DRAFT',
    published_by VARCHAR(128) NOT NULL DEFAULT '',
    published_at BIGINT NOT NULL DEFAULT 0,
    semantic_model_comment TEXT DEFAULT NULL,
    datasets TEXT NOT NULL,
    relationships TEXT DEFAULT NULL,
    metrics TEXT DEFAULT NULL,
    ai_context TEXT DEFAULT NULL,
    custom_extensions TEXT DEFAULT NULL,
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (semantic_model_id, version, deleted_at)
);

CREATE INDEX IF NOT EXISTS semantic_model_version_info_idx_metalake_id ON semantic_model_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS semantic_model_version_info_idx_catalog_id ON semantic_model_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS semantic_model_version_info_idx_schema_id ON semantic_model_version_info (schema_id);
COMMENT ON TABLE semantic_model_version_info IS 'semantic model version information';

COMMENT ON COLUMN semantic_model_version_info.id IS 'auto increment id';
COMMENT ON COLUMN semantic_model_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN semantic_model_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN semantic_model_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN semantic_model_version_info.semantic_model_id IS 'semantic model id';
COMMENT ON COLUMN semantic_model_version_info.version IS 'semantic model version';
COMMENT ON COLUMN semantic_model_version_info.publication_status IS 'publication status of the revision';
COMMENT ON COLUMN semantic_model_version_info.published_by IS 'publishing principal, empty for a draft';
COMMENT ON COLUMN semantic_model_version_info.published_at IS 'publication time in epoch millis, 0 for a draft';
COMMENT ON COLUMN semantic_model_version_info.semantic_model_comment IS 'semantic model comment snapshot';
COMMENT ON COLUMN semantic_model_version_info.datasets IS 'dataset definitions snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.relationships IS 'relationship definitions snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.metrics IS 'metric definitions snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.ai_context IS 'model AI context snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.custom_extensions IS 'model custom extensions snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.properties IS 'semantic model properties snapshot (JSON)';
COMMENT ON COLUMN semantic_model_version_info.audit_info IS 'semantic model version audit info';
COMMENT ON COLUMN semantic_model_version_info.deleted_at IS 'version deleted at';

CREATE TABLE IF NOT EXISTS semantic_model_metric_meta (
    metric_id BIGINT NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    semantic_model_id BIGINT NOT NULL,
    metric_name TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (metric_id)
);
CREATE INDEX IF NOT EXISTS semantic_model_metric_meta_idx_model_live ON semantic_model_metric_meta (semantic_model_id, deleted_at);
CREATE INDEX IF NOT EXISTS semantic_model_metric_meta_idx_metalake_id ON semantic_model_metric_meta (metalake_id);
CREATE INDEX IF NOT EXISTS semantic_model_metric_meta_idx_catalog_id ON semantic_model_metric_meta (catalog_id);
CREATE INDEX IF NOT EXISTS semantic_model_metric_meta_idx_schema_id ON semantic_model_metric_meta (schema_id);
COMMENT ON TABLE semantic_model_metric_meta IS 'semantic model metric identities';
COMMENT ON COLUMN semantic_model_metric_meta.metric_id IS 'stable internal metric id';
COMMENT ON COLUMN semantic_model_metric_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN semantic_model_metric_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN semantic_model_metric_meta.schema_id IS 'schema id';
COMMENT ON COLUMN semantic_model_metric_meta.semantic_model_id IS 'containing semantic model id';
COMMENT ON COLUMN semantic_model_metric_meta.metric_name IS 'metric name';
COMMENT ON COLUMN semantic_model_metric_meta.deleted_at IS 'metric retired at';

CREATE TABLE IF NOT EXISTS scheduled_expand_tasks (
    task_name VARCHAR(100) NOT NULL,
    task_instance VARCHAR(100) NOT NULL,
    task_data BYTEA,
    execution_time TIMESTAMP WITH TIME ZONE NOT NULL,
    picked BOOLEAN NOT NULL,
    picked_by VARCHAR(50),
    last_heartbeat TIMESTAMP WITH TIME ZONE,
    version BIGINT NOT NULL,
    consecutive_failures INT,
    last_success TIMESTAMP WITH TIME ZONE,
    last_failure TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (task_name, task_instance)
);
CREATE INDEX IF NOT EXISTS scheduled_expand_tasks_execution_time_idx ON scheduled_expand_tasks (execution_time);
CREATE INDEX IF NOT EXISTS scheduled_expand_tasks_last_heartbeat_idx ON scheduled_expand_tasks (last_heartbeat);
COMMENT ON TABLE scheduled_expand_tasks IS 'table maintenance expand schedule metadata';
COMMENT ON COLUMN scheduled_expand_tasks.task_name IS 'task name';
COMMENT ON COLUMN scheduled_expand_tasks.task_instance IS 'task instance';
COMMENT ON COLUMN scheduled_expand_tasks.task_data IS 'serialized task data';
COMMENT ON COLUMN scheduled_expand_tasks.execution_time IS 'next execution time';
COMMENT ON COLUMN scheduled_expand_tasks.picked IS 'whether the task is currently picked';
COMMENT ON COLUMN scheduled_expand_tasks.picked_by IS 'scheduler instance that picked the task';
COMMENT ON COLUMN scheduled_expand_tasks.last_heartbeat IS 'last heartbeat from the picker';
COMMENT ON COLUMN scheduled_expand_tasks.version IS 'optimistic lock version';
COMMENT ON COLUMN scheduled_expand_tasks.consecutive_failures IS 'consecutive failure count';
COMMENT ON COLUMN scheduled_expand_tasks.last_success IS 'last successful execution time';
COMMENT ON COLUMN scheduled_expand_tasks.last_failure IS 'last failed execution time';

CREATE TABLE IF NOT EXISTS scheduled_cron_tasks (
    task_name VARCHAR(100) NOT NULL,
    task_instance VARCHAR(100) NOT NULL,
    task_data BYTEA,
    execution_time TIMESTAMP WITH TIME ZONE NOT NULL,
    picked BOOLEAN NOT NULL,
    picked_by VARCHAR(50),
    last_heartbeat TIMESTAMP WITH TIME ZONE,
    version BIGINT NOT NULL,
    consecutive_failures INT,
    last_success TIMESTAMP WITH TIME ZONE,
    last_failure TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (task_name, task_instance)
);
CREATE INDEX IF NOT EXISTS scheduled_cron_tasks_execution_time_idx ON scheduled_cron_tasks (execution_time);
CREATE INDEX IF NOT EXISTS scheduled_cron_tasks_last_heartbeat_idx ON scheduled_cron_tasks (last_heartbeat);
COMMENT ON TABLE scheduled_cron_tasks IS 'table maintenance cron schedule metadata';
COMMENT ON COLUMN scheduled_cron_tasks.task_name IS 'task name';
COMMENT ON COLUMN scheduled_cron_tasks.task_instance IS 'task instance';
COMMENT ON COLUMN scheduled_cron_tasks.task_data IS 'serialized task data';
COMMENT ON COLUMN scheduled_cron_tasks.execution_time IS 'next execution time';
COMMENT ON COLUMN scheduled_cron_tasks.picked IS 'whether the task is currently picked';
COMMENT ON COLUMN scheduled_cron_tasks.picked_by IS 'scheduler instance that picked the task';
COMMENT ON COLUMN scheduled_cron_tasks.last_heartbeat IS 'last heartbeat from the picker';
COMMENT ON COLUMN scheduled_cron_tasks.version IS 'optimistic lock version';
COMMENT ON COLUMN scheduled_cron_tasks.consecutive_failures IS 'consecutive failure count';
COMMENT ON COLUMN scheduled_cron_tasks.last_success IS 'last successful execution time';
COMMENT ON COLUMN scheduled_cron_tasks.last_failure IS 'last failed execution time';

CREATE TABLE IF NOT EXISTS scheduled_commit_tasks (
    task_name VARCHAR(100) NOT NULL,
    task_instance VARCHAR(100) NOT NULL,
    task_data BYTEA,
    execution_time TIMESTAMP WITH TIME ZONE NOT NULL,
    picked BOOLEAN NOT NULL,
    picked_by VARCHAR(50),
    last_heartbeat TIMESTAMP WITH TIME ZONE,
    version BIGINT NOT NULL,
    consecutive_failures INT,
    last_success TIMESTAMP WITH TIME ZONE,
    last_failure TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (task_name, task_instance)
);
CREATE INDEX IF NOT EXISTS scheduled_commit_tasks_execution_time_idx ON scheduled_commit_tasks (execution_time);
CREATE INDEX IF NOT EXISTS scheduled_commit_tasks_last_heartbeat_idx ON scheduled_commit_tasks (last_heartbeat);
COMMENT ON TABLE scheduled_commit_tasks IS 'table maintenance commit schedule metadata';
COMMENT ON COLUMN scheduled_commit_tasks.task_name IS 'task name';
COMMENT ON COLUMN scheduled_commit_tasks.task_instance IS 'task instance';
COMMENT ON COLUMN scheduled_commit_tasks.task_data IS 'serialized task data';
COMMENT ON COLUMN scheduled_commit_tasks.execution_time IS 'next execution time';
COMMENT ON COLUMN scheduled_commit_tasks.picked IS 'whether the task is currently picked';
COMMENT ON COLUMN scheduled_commit_tasks.picked_by IS 'scheduler instance that picked the task';
COMMENT ON COLUMN scheduled_commit_tasks.last_heartbeat IS 'last heartbeat from the picker';
COMMENT ON COLUMN scheduled_commit_tasks.version IS 'optimistic lock version';
COMMENT ON COLUMN scheduled_commit_tasks.consecutive_failures IS 'consecutive failure count';
COMMENT ON COLUMN scheduled_commit_tasks.last_success IS 'last successful execution time';
COMMENT ON COLUMN scheduled_commit_tasks.last_failure IS 'last failed execution time';

CREATE TABLE IF NOT EXISTS table_maintenance_action (
    action_id BIGSERIAL PRIMARY KEY,
    job_id BIGINT,
    table_id BIGINT NOT NULL,
    policy_id BIGINT NOT NULL,
    policy_type VARCHAR(64) NOT NULL,
    before_metrics_id BIGINT,
    after_metrics_id BIGINT,
    created_at BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_tma_job_id ON table_maintenance_action (job_id);
-- Soft slot: finished_at=0 is exclusive per table/policy type (one in-flight finish).
CREATE UNIQUE INDEX IF NOT EXISTS uk_tma_table_policy_finished ON table_maintenance_action (table_id, policy_id, finished_at);
CREATE INDEX IF NOT EXISTS idx_tma_before_metrics ON table_maintenance_action (before_metrics_id);
CREATE INDEX IF NOT EXISTS idx_tma_after_metrics ON table_maintenance_action (after_metrics_id);
CREATE INDEX IF NOT EXISTS idx_tma_created_at ON table_maintenance_action (created_at);
COMMENT ON TABLE table_maintenance_action IS 'table maintenance action metadata';
COMMENT ON COLUMN table_maintenance_action.action_id IS 'maintenance action id';
COMMENT ON COLUMN table_maintenance_action.job_id IS 'job run id, maps to job_run_meta.job_run_id';
COMMENT ON COLUMN table_maintenance_action.table_id IS 'table id from table_meta';
COMMENT ON COLUMN table_maintenance_action.policy_id IS 'policy id from policy_meta';
COMMENT ON COLUMN table_maintenance_action.before_metrics_id IS 'table_snapshot_metrics.metrics_id for S0 sample';
COMMENT ON COLUMN table_maintenance_action.after_metrics_id IS 'table_snapshot_metrics.metrics_id for S1 sample';
COMMENT ON COLUMN table_maintenance_action.created_at IS 'creation timestamp in milliseconds';
COMMENT ON COLUMN table_maintenance_action.finished_at IS 'finish millis, 0 = soft in-flight slot (one per table/policy type)';

CREATE TABLE IF NOT EXISTS table_snapshot_metrics (
    metrics_id BIGSERIAL PRIMARY KEY,
    table_id BIGINT NOT NULL,
    policy_id BIGINT NOT NULL,
    policy_type VARCHAR(64) NOT NULL,
    snapshot_id BIGINT NOT NULL,
    metrics_value TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tsm_tid_pid_sid ON table_snapshot_metrics (table_id, policy_id, snapshot_id);
CREATE INDEX IF NOT EXISTS idx_tsm_created_at ON table_snapshot_metrics (created_at);
COMMENT ON TABLE table_snapshot_metrics IS 'table snapshot metrics metadata';
COMMENT ON COLUMN table_snapshot_metrics.metrics_id IS 'metrics row id';
COMMENT ON COLUMN table_snapshot_metrics.table_id IS 'table id from table_meta';
COMMENT ON COLUMN table_snapshot_metrics.policy_id IS 'policy id from policy_meta';
COMMENT ON COLUMN table_snapshot_metrics.snapshot_id IS 'Iceberg snapshot id';
COMMENT ON COLUMN table_snapshot_metrics.metrics_value IS 'metrics value as JSON';
COMMENT ON COLUMN table_snapshot_metrics.created_at IS 'creation timestamp in milliseconds';

-- Merge duplicate live owners left by concurrent assignments: the newest live row
-- (largest id) wins, and older ones are soft-deleted.
UPDATE owner_meta
    SET deleted_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT),
        updated_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)
    WHERE deleted_at = 0
      AND id < (
        SELECT MAX(d.id) FROM owner_meta d
        WHERE d.deleted_at = 0
          AND d.metadata_object_id = owner_meta.metadata_object_id
          AND d.metadata_object_type = owner_meta.metadata_object_type
      );

-- Separate the optimistic-concurrency token from the history version for fileset and policy.
-- Until now current_version served as both: it is the join key into *_version_info and the value
-- the CAS compares, so every alter had to advance it and write a snapshot even when nothing in
-- that snapshot changed. occ_version takes over the CAS; current_version again advances only when
-- the stored snapshot changes. The default is the whole backfill, because occ_version is only ever
-- compared against itself on the same row.
ALTER TABLE fileset_meta ADD COLUMN IF NOT EXISTS occ_version INT NOT NULL DEFAULT 1;
COMMENT ON COLUMN fileset_meta.occ_version IS 'fileset optimistic concurrency version';

ALTER TABLE policy_meta ADD COLUMN IF NOT EXISTS occ_version INT NOT NULL DEFAULT 1;
COMMENT ON COLUMN policy_meta.occ_version IS 'policy optimistic concurrency version';

-- Role deletion soft-deletes relation rows by role_id.
CREATE INDEX IF NOT EXISTS user_role_rel_idx_role_id ON user_role_rel (role_id);
CREATE INDEX IF NOT EXISTS group_role_rel_idx_role_id ON group_role_rel (role_id);

CREATE TABLE IF NOT EXISTS semantic_model_source_rel (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    semantic_model_id BIGINT NOT NULL,
    dataset_name TEXT NOT NULL,
    source_type VARCHAR(64) NOT NULL,
    source_id BIGINT NOT NULL,
    from_version INT NOT NULL,
    to_version INT NOT NULL DEFAULT 0,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_smsr_model ON semantic_model_source_rel (semantic_model_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_smsr_source ON semantic_model_source_rel (metalake_id, source_type, source_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_smsr_deleted_at ON semantic_model_source_rel (deleted_at);
COMMENT ON TABLE semantic_model_source_rel IS 'versioned semantic model dataset source associations';
COMMENT ON COLUMN semantic_model_source_rel.id IS 'auto increment id';
COMMENT ON COLUMN semantic_model_source_rel.metalake_id IS 'containing metalake id';
COMMENT ON COLUMN semantic_model_source_rel.semantic_model_id IS 'containing semantic model id';
COMMENT ON COLUMN semantic_model_source_rel.dataset_name IS 'exact dataset name in the associated revisions';
COMMENT ON COLUMN semantic_model_source_rel.source_type IS 'TABLE or VIEW';
COMMENT ON COLUMN semantic_model_source_rel.source_id IS 'resolved source object id';
COMMENT ON COLUMN semantic_model_source_rel.from_version IS 'first revision containing this association';
COMMENT ON COLUMN semantic_model_source_rel.to_version IS 'first revision without it, 0 if open';
COMMENT ON COLUMN semantic_model_source_rel.deleted_at IS 'association retired at';

-- Clear governance attached to retired external registrations before their IDs can be reused.
-- A retry must preserve relationships attached to a new active registration of the same ID.
UPDATE owner_meta r
SET deleted_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT),
    updated_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)
WHERE r.deleted_at = 0 AND EXISTS (
    SELECT 1 FROM schema_meta retired
    WHERE r.metadata_object_type = 'SCHEMA' AND retired.schema_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM schema_meta live
                      WHERE live.schema_id = retired.schema_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM table_meta retired
    WHERE r.metadata_object_type = 'TABLE' AND retired.table_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM table_meta live
                      WHERE live.table_id = retired.table_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM topic_meta retired
    WHERE r.metadata_object_type = 'TOPIC' AND retired.topic_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM topic_meta live
                      WHERE live.topic_id = retired.topic_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM view_meta retired
    WHERE r.metadata_object_type = 'VIEW' AND retired.view_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM view_meta live
                      WHERE live.view_id = retired.view_id AND live.deleted_at = 0)
);

UPDATE role_meta_securable_object r
SET deleted_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)
WHERE r.deleted_at = 0 AND EXISTS (
    SELECT 1 FROM schema_meta retired
    WHERE r.type = 'SCHEMA' AND retired.schema_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM schema_meta live
                      WHERE live.schema_id = retired.schema_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM table_meta retired
    WHERE r.type = 'TABLE' AND retired.table_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM table_meta live
                      WHERE live.table_id = retired.table_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM topic_meta retired
    WHERE r.type = 'TOPIC' AND retired.topic_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM topic_meta live
                      WHERE live.topic_id = retired.topic_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM view_meta retired
    WHERE r.type = 'VIEW' AND retired.view_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM view_meta live
                      WHERE live.view_id = retired.view_id AND live.deleted_at = 0)
);

UPDATE tag_relation_meta r
SET deleted_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)
WHERE r.deleted_at = 0 AND EXISTS (
    SELECT 1 FROM schema_meta retired
    WHERE r.metadata_object_type = 'SCHEMA' AND retired.schema_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM schema_meta live
                      WHERE live.schema_id = retired.schema_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM table_meta retired
    WHERE r.metadata_object_type = 'TABLE' AND retired.table_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM table_meta live
                      WHERE live.table_id = retired.table_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM topic_meta retired
    WHERE r.metadata_object_type = 'TOPIC' AND retired.topic_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM topic_meta live
                      WHERE live.topic_id = retired.topic_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM view_meta retired
    WHERE r.metadata_object_type = 'VIEW' AND retired.view_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM view_meta live
                      WHERE live.view_id = retired.view_id AND live.deleted_at = 0)
);

UPDATE statistic_meta r
SET deleted_at = CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)
WHERE r.deleted_at = 0 AND EXISTS (
    SELECT 1 FROM schema_meta retired
    WHERE r.metadata_object_type = 'SCHEMA' AND retired.schema_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM schema_meta live
                      WHERE live.schema_id = retired.schema_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM table_meta retired
    WHERE r.metadata_object_type = 'TABLE' AND retired.table_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM table_meta live
                      WHERE live.table_id = retired.table_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM topic_meta retired
    WHERE r.metadata_object_type = 'TOPIC' AND retired.topic_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM topic_meta live
                      WHERE live.topic_id = retired.topic_id AND live.deleted_at = 0)
    UNION ALL
    SELECT 1 FROM view_meta retired
    WHERE r.metadata_object_type = 'VIEW' AND retired.view_id = r.metadata_object_id
      AND retired.deleted_at > 0
      AND NOT EXISTS (SELECT 1 FROM view_meta live
                      WHERE live.view_id = retired.view_id AND live.deleted_at = 0)
);

CREATE TABLE IF NOT EXISTS domain_meta (
    domain_id BIGINT NOT NULL,
    domain_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    domain_comment VARCHAR(256) DEFAULT '',
    domain_status VARCHAR(16) NOT NULL DEFAULT 'DRAFT',
    backing_tag_id BIGINT DEFAULT NULL,
    backing_tag_value VARCHAR(256) DEFAULT NULL,
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (domain_id),
    UNIQUE (metalake_id, domain_name, deleted_at)
);
CREATE INDEX IF NOT EXISTS domain_meta_idx_backing_tag ON domain_meta (metalake_id, backing_tag_id, backing_tag_value, deleted_at);
COMMENT ON TABLE domain_meta IS 'domain metadata';
COMMENT ON COLUMN domain_meta.domain_id IS 'domain id';
COMMENT ON COLUMN domain_meta.domain_name IS 'domain name';
COMMENT ON COLUMN domain_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN domain_meta.domain_comment IS 'domain comment';
COMMENT ON COLUMN domain_meta.domain_status IS 'domain status, DRAFT or PUBLISHED';
COMMENT ON COLUMN domain_meta.backing_tag_id IS 'id of the backing tag, NULL if the domain has none';
COMMENT ON COLUMN domain_meta.backing_tag_value IS 'value of the backing tag, NULL binds the tag without a value';
COMMENT ON COLUMN domain_meta.properties IS 'domain properties';
COMMENT ON COLUMN domain_meta.audit_info IS 'domain audit info';
COMMENT ON COLUMN domain_meta.current_version IS 'domain current version';
COMMENT ON COLUMN domain_meta.last_version IS 'domain last version';
COMMENT ON COLUMN domain_meta.deleted_at IS 'domain deleted at';

CREATE TABLE IF NOT EXISTS domain_rel (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    parent_id BIGINT NOT NULL,
    child_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    CONSTRAINT uk_dr_ci_del UNIQUE (child_id, deleted_at)
);
CREATE INDEX IF NOT EXISTS domain_rel_idx_parent ON domain_rel (parent_id, deleted_at);
CREATE INDEX IF NOT EXISTS domain_rel_idx_metalake ON domain_rel (metalake_id, deleted_at);
COMMENT ON TABLE domain_rel IS 'domain parent relation';
COMMENT ON COLUMN domain_rel.id IS 'auto increment id';
COMMENT ON COLUMN domain_rel.metalake_id IS 'metalake id';
COMMENT ON COLUMN domain_rel.parent_id IS 'parent domain id';
COMMENT ON COLUMN domain_rel.child_id IS 'sub-domain id';
COMMENT ON COLUMN domain_rel.audit_info IS 'domain relation audit info';
COMMENT ON COLUMN domain_rel.current_version IS 'domain relation current version';
COMMENT ON COLUMN domain_rel.last_version IS 'domain relation last version';
COMMENT ON COLUMN domain_rel.deleted_at IS 'domain relation deleted at';

CREATE TABLE IF NOT EXISTS iceberg_idempotency_meta (
  idempotency_key  VARCHAR(36) NOT NULL PRIMARY KEY,
  http_method      VARCHAR(16) NOT NULL,
  request_uri      TEXT        NOT NULL,
  http_status      INT,
  response_summary TEXT,
  audit_info       TEXT        NOT NULL,
  created_at       BIGINT      NOT NULL,
  expires_at       BIGINT      NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_iim_expires ON iceberg_idempotency_meta (expires_at);
COMMENT ON TABLE iceberg_idempotency_meta IS 'Iceberg REST idempotency records';
COMMENT ON COLUMN iceberg_idempotency_meta.idempotency_key IS 'client-provided UUIDv7 idempotency key';
COMMENT ON COLUMN iceberg_idempotency_meta.http_method IS 'HTTP method of the request';
COMMENT ON COLUMN iceberg_idempotency_meta.request_uri IS 'encoded request path and sorted query string';
COMMENT ON COLUMN iceberg_idempotency_meta.http_status IS 'HTTP status of finalized response, NULL while reserved';
COMMENT ON COLUMN iceberg_idempotency_meta.response_summary IS 'serialized response body (JSON) for replay';
COMMENT ON COLUMN iceberg_idempotency_meta.audit_info IS 'idempotency record audit info';
COMMENT ON COLUMN iceberg_idempotency_meta.created_at IS 'record created at (unix epoch millis)';
COMMENT ON COLUMN iceberg_idempotency_meta.expires_at IS 'record expires at (unix epoch millis)';

-- Keep retained deletions out of live metadata lists and relationship cleanup scans.
CREATE INDEX IF NOT EXISTS idx_tag_meta_live ON tag_meta (metalake_id) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_policy_meta_live ON policy_meta (metalake_id) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_role_meta_live ON role_meta (metalake_id) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_user_meta_live ON user_meta (metalake_id) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_tag_relation_meta_live ON tag_relation_meta (metadata_object_id, metadata_object_type) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_role_meta_securable_object_live ON role_meta_securable_object (metadata_object_id, type) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_user_role_rel_live ON user_role_rel (role_id) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_policy_tag_relation_meta_live ON policy_tag_relation_meta (tag_id) WHERE deleted_at = 0;

CREATE TABLE IF NOT EXISTS ontology_meta (
    ontology_id BIGINT NOT NULL,
    ontology_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (ontology_id),
    CONSTRAINT uk_onm_mid_name_del UNIQUE (metalake_id, ontology_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_onm_deleted ON ontology_meta (deleted_at);
COMMENT ON TABLE ontology_meta IS 'ontology identity';
COMMENT ON COLUMN ontology_meta.ontology_id IS 'ontology id';
COMMENT ON COLUMN ontology_meta.ontology_name IS 'ontology name';
COMMENT ON COLUMN ontology_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN ontology_meta.audit_info IS 'ontology identity audit info';
COMMENT ON COLUMN ontology_meta.current_version IS 'current version';
COMMENT ON COLUMN ontology_meta.last_version IS 'last allocated version';
COMMENT ON COLUMN ontology_meta.deleted_at IS 'ontology deleted at';

CREATE TABLE IF NOT EXISTS ontology_version_info (
    id BIGSERIAL,
    metalake_id BIGINT NOT NULL,
    ontology_id BIGINT NOT NULL,
    version INT NOT NULL,
    ontology_comment TEXT DEFAULT NULL,
    definition TEXT NOT NULL,
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    CONSTRAINT uk_onvi_oid_ver_del UNIQUE (ontology_id, version, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_onvi_mid ON ontology_version_info (metalake_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onvi_deleted ON ontology_version_info (deleted_at);
COMMENT ON TABLE ontology_version_info IS 'ontology versions';
COMMENT ON COLUMN ontology_version_info.id IS 'auto increment id';
COMMENT ON COLUMN ontology_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN ontology_version_info.ontology_id IS 'ontology id';
COMMENT ON COLUMN ontology_version_info.version IS 'version';
COMMENT ON COLUMN ontology_version_info.ontology_comment IS 'comment snapshot';
COMMENT ON COLUMN ontology_version_info.definition IS 'normalized OntologyDefinition (JSON)';
COMMENT ON COLUMN ontology_version_info.properties IS 'properties snapshot (JSON)';
COMMENT ON COLUMN ontology_version_info.audit_info IS 'version audit info';
COMMENT ON COLUMN ontology_version_info.deleted_at IS 'version deleted at';

CREATE TABLE IF NOT EXISTS ontology_mapping_meta (
    mapping_id BIGINT NOT NULL,
    mapping_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    semantic_model_id BIGINT NOT NULL,
    ontology_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (mapping_id),
    CONSTRAINT uk_onmm_smid_name_del UNIQUE (semantic_model_id, mapping_name, deleted_at),
    CONSTRAINT uk_onmm_smid_oid_del UNIQUE (semantic_model_id, ontology_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_onmm_oid ON ontology_mapping_meta (ontology_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmm_mid ON ontology_mapping_meta (metalake_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmm_cid ON ontology_mapping_meta (catalog_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmm_sid ON ontology_mapping_meta (schema_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmm_deleted ON ontology_mapping_meta (deleted_at);
COMMENT ON TABLE ontology_mapping_meta IS 'ontology mapping identity';
COMMENT ON COLUMN ontology_mapping_meta.mapping_id IS 'mapping id';
COMMENT ON COLUMN ontology_mapping_meta.mapping_name IS 'mapping name';
COMMENT ON COLUMN ontology_mapping_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN ontology_mapping_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN ontology_mapping_meta.schema_id IS 'schema id';
COMMENT ON COLUMN ontology_mapping_meta.semantic_model_id IS 'parent semantic model id';
COMMENT ON COLUMN ontology_mapping_meta.ontology_id IS 'referenced ontology id, fixed for life';
COMMENT ON COLUMN ontology_mapping_meta.audit_info IS 'mapping identity audit info';
COMMENT ON COLUMN ontology_mapping_meta.current_version IS 'current version';
COMMENT ON COLUMN ontology_mapping_meta.last_version IS 'last allocated version';
COMMENT ON COLUMN ontology_mapping_meta.deleted_at IS 'mapping deleted at';

CREATE TABLE IF NOT EXISTS ontology_mapping_version_info (
    id BIGSERIAL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    mapping_id BIGINT NOT NULL,
    version INT NOT NULL,
    mapping_comment TEXT DEFAULT NULL,
    definition TEXT NOT NULL,
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    CONSTRAINT uk_onmvi_mpid_ver_del UNIQUE (mapping_id, version, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_onmvi_mid ON ontology_mapping_version_info (metalake_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmvi_cid ON ontology_mapping_version_info (catalog_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmvi_sid ON ontology_mapping_version_info (schema_id) WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS idx_onmvi_deleted ON ontology_mapping_version_info (deleted_at);
COMMENT ON TABLE ontology_mapping_version_info IS 'ontology mapping versions';
COMMENT ON COLUMN ontology_mapping_version_info.id IS 'auto increment id';
COMMENT ON COLUMN ontology_mapping_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN ontology_mapping_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN ontology_mapping_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN ontology_mapping_version_info.mapping_id IS 'mapping id';
COMMENT ON COLUMN ontology_mapping_version_info.version IS 'version';
COMMENT ON COLUMN ontology_mapping_version_info.mapping_comment IS 'comment snapshot';
COMMENT ON COLUMN ontology_mapping_version_info.definition IS 'normalized OntologyMappingDefinition (JSON)';
COMMENT ON COLUMN ontology_mapping_version_info.properties IS 'properties snapshot (JSON)';
COMMENT ON COLUMN ontology_mapping_version_info.audit_info IS 'version audit info';
COMMENT ON COLUMN ontology_mapping_version_info.deleted_at IS 'version deleted at';

CREATE TABLE IF NOT EXISTS glossary_term_revision_head (
    term_id BIGINT PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    last_revision BIGINT NOT NULL,
    published_revision BIGINT,
    candidate_revision BIGINT,
    reserved_name VARCHAR(384) COLLATE "C",
    CONSTRAINT uk_glossary_candidate_name UNIQUE (metalake_id, reserved_name)
);
COMMENT ON TABLE glossary_term_revision_head IS 'Business revision pointers (referencing glossary_term_revision_info.revision_id) and pending name reservation for one glossary term';
COMMENT ON COLUMN glossary_term_revision_head.term_id IS 'Stable term ID shared by all revisions, including candidates created before first publication';
COMMENT ON COLUMN glossary_term_revision_head.metalake_id IS 'Metalake that owns the term and scopes its reserved name';
COMMENT ON COLUMN glossary_term_revision_head.last_revision IS 'Highest business revision_id allocated in glossary_term_revision_info for this term (independent of glossary_term_meta.current_version)';
COMMENT ON COLUMN glossary_term_revision_head.published_revision IS 'References glossary_term_revision_info.revision_id for the live snapshot in glossary_term_meta, NULL before first publication';
COMMENT ON COLUMN glossary_term_revision_head.candidate_revision IS 'References glossary_term_revision_info.revision_id for the active DRAFT or SUBMITTED snapshot, NULL when no pending change exists';
COMMENT ON COLUMN glossary_term_revision_head.reserved_name IS 'Normalized term name held by an unpublished candidate, released on publication or rejection';

CREATE TABLE IF NOT EXISTS glossary_term_revision_info (
    term_id BIGINT NOT NULL,
    revision_id BIGINT NOT NULL,
    base_meta_version BIGINT NOT NULL,
    lifecycle VARCHAR(16) NOT NULL,
    snapshot TEXT NOT NULL,
    PRIMARY KEY (term_id, revision_id)
);
COMMENT ON TABLE glossary_term_revision_info IS 'Immutable business revision snapshots where revision_id is referenced by glossary_term_revision_head and base_meta_version tracks glossary_term_meta.current_version';
COMMENT ON COLUMN glossary_term_revision_info.term_id IS 'Stable term ID to which this snapshot belongs';
COMMENT ON COLUMN glossary_term_revision_info.revision_id IS 'Business revision number within this term, referenced by glossary_term_revision_head.(last_revision, published_revision, candidate_revision), independent of glossary_term_meta.current_version';
COMMENT ON COLUMN glossary_term_revision_info.base_meta_version IS 'Snapshot of glossary_term_meta.current_version when this revision was created (0 before first publication), checked on publication to prevent overwriting concurrent live updates';
COMMENT ON COLUMN glossary_term_revision_info.lifecycle IS 'Publication state of this revision: DRAFT, SUBMITTED, PUBLISHED, REJECTED or SUPERSEDED';
COMMENT ON COLUMN glossary_term_revision_info.snapshot IS 'JSON containing the definition, audit fields, synonyms, domain membership and term relationships at capture time';

CREATE TABLE IF NOT EXISTS glossary_term_meta (
    term_id BIGINT NOT NULL PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    name VARCHAR(128) COLLATE "C" NOT NULL,
    name_key VARCHAR(384) COLLATE "C" NOT NULL,
    definition TEXT,
    status VARCHAR(16) NOT NULL,
    links TEXT NOT NULL,
    source_ref VARCHAR(128) COLLATE "C",
    properties TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version BIGINT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
-- Only live rows reserve names and source references. Deletion times remain available for GC.
CREATE UNIQUE INDEX IF NOT EXISTS uk_glossary_name ON glossary_term_meta (metalake_id, name_key) WHERE deleted_at = 0;
CREATE UNIQUE INDEX IF NOT EXISTS uk_glossary_source ON glossary_term_meta (metalake_id, source_ref) WHERE deleted_at = 0;

CREATE TABLE IF NOT EXISTS glossary_term_synonym (
    term_id BIGINT NOT NULL,
    metalake_id BIGINT NOT NULL,
    synonym VARCHAR(128) COLLATE "C" NOT NULL,
    synonym_key VARCHAR(384) COLLATE "C" NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (term_id, synonym_key, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_glossary_synonym ON glossary_term_synonym (metalake_id, synonym_key, deleted_at);

COMMENT ON TABLE glossary_term_meta IS 'Live published glossary term definitions where row concurrency is tracked by current_version (independent of glossary_term_revision_info.revision_id)';
COMMENT ON COLUMN glossary_term_meta.term_id IS 'globally unique glossary term id';
COMMENT ON COLUMN glossary_term_meta.metalake_id IS 'owning metalake id';
COMMENT ON COLUMN glossary_term_meta.name IS 'glossary term display name, preserving case and internal whitespace';
COMMENT ON COLUMN glossary_term_meta.name_key IS 'lookup and uniqueness key: trimmed, whitespace-collapsed and lowercased name, e.g. " Active   Customer " -> "active customer"';
COMMENT ON COLUMN glossary_term_meta.definition IS 'optional glossary term definition';
COMMENT ON COLUMN glossary_term_meta.status IS 'glossary term status: DRAFT, APPROVED or DEPRECATED';
COMMENT ON COLUMN glossary_term_meta.links IS 'documentation links as a JSON array of label and URL pairs';
COMMENT ON COLUMN glossary_term_meta.source_ref IS 'optional external source identifier, e.g. "crm:123", case and trailing spaces are significant';
COMMENT ON COLUMN glossary_term_meta.properties IS 'glossary term properties as a JSON object';
COMMENT ON COLUMN glossary_term_meta.audit_info IS 'glossary term audit info as a JSON object';
COMMENT ON COLUMN glossary_term_meta.current_version IS 'Live row concurrency version starting at 1 and incremented on each live update, referenced by glossary_term_revision_info.base_meta_version and independent of business revision_id';
COMMENT ON COLUMN glossary_term_meta.deleted_at IS 'soft deletion time in epoch milliseconds, 0 means live';

COMMENT ON TABLE glossary_term_synonym IS 'glossary term synonyms, different terms may share the same synonym';
COMMENT ON COLUMN glossary_term_synonym.term_id IS 'globally unique glossary term id';
COMMENT ON COLUMN glossary_term_synonym.metalake_id IS 'owning metalake id';
COMMENT ON COLUMN glossary_term_synonym.synonym IS 'glossary term synonym display name';
COMMENT ON COLUMN glossary_term_synonym.synonym_key IS 'synonym lookup key: trimmed, whitespace-collapsed and lowercased synonym, e.g. " ACTIVE   USER " -> "active user"';
COMMENT ON COLUMN glossary_term_synonym.deleted_at IS 'soft deletion time in epoch milliseconds, 0 means live';

CREATE TABLE IF NOT EXISTS glossary_term_rel (
    metalake_id BIGINT NOT NULL,
    from_term_id BIGINT NOT NULL,
    to_term_id BIGINT NOT NULL,
    rel_type VARCHAR(16) NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (from_term_id, to_term_id, rel_type, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_glossary_rel_to ON glossary_term_rel (to_term_id, rel_type, deleted_at);
CREATE INDEX IF NOT EXISTS idx_glossary_rel_metalake ON glossary_term_rel (metalake_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_glossary_rel_deleted ON glossary_term_rel (deleted_at, from_term_id, to_term_id, rel_type);
COMMENT ON TABLE glossary_term_rel IS 'glossary directed broader and canonical related edges';
COMMENT ON COLUMN glossary_term_rel.metalake_id IS 'owning metalake id';
COMMENT ON COLUMN glossary_term_rel.from_term_id IS 'child id for BROADER, smaller endpoint id for RELATED';
COMMENT ON COLUMN glossary_term_rel.to_term_id IS 'parent id for BROADER, larger endpoint id for RELATED';
COMMENT ON COLUMN glossary_term_rel.rel_type IS 'BROADER, RELATED, CONTAINS or REPLACED_BY (only RELATED is symmetric)';
COMMENT ON COLUMN glossary_term_rel.deleted_at IS 'retirement time in epoch milliseconds, advanced past retained generations to avoid collisions, 0 means live';

CREATE TABLE IF NOT EXISTS glossary_hierarchy_lock (
    metalake_id BIGINT NOT NULL PRIMARY KEY
);
COMMENT ON TABLE glossary_hierarchy_lock IS 'serializes glossary hierarchy and name checks within a metalake';
COMMENT ON COLUMN glossary_hierarchy_lock.metalake_id IS 'owning metalake id, one database mutex row per metalake';

CREATE TABLE IF NOT EXISTS domain_member_rel (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    domain_id BIGINT NOT NULL,
    member_type VARCHAR(64) NOT NULL,
    member_id BIGINT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS uk_domain_member ON domain_member_rel (member_type, member_id, domain_id, deleted_at);
COMMENT ON TABLE domain_member_rel IS 'Explicit Domain memberships';
COMMENT ON COLUMN domain_member_rel.id IS 'Membership row ID';
COMMENT ON COLUMN domain_member_rel.metalake_id IS 'Owning metalake ID';
COMMENT ON COLUMN domain_member_rel.domain_id IS 'Domain ID';
COMMENT ON COLUMN domain_member_rel.member_type IS 'GLOSSARY_TERM or KNOWLEDGE_BASE_ARTICLE';
COMMENT ON COLUMN domain_member_rel.member_id IS 'Stable member ID';
COMMENT ON COLUMN domain_member_rel.current_version IS 'Current membership row version, initialized to 1 on each attachment';
COMMENT ON COLUMN domain_member_rel.last_version IS 'Last membership row version, initialized to 1 on each attachment';
COMMENT ON COLUMN domain_member_rel.audit_info IS 'Audit information';
COMMENT ON COLUMN domain_member_rel.deleted_at IS 'Soft deletion time in milliseconds, zero for live rows';
CREATE INDEX IF NOT EXISTS idx_domain_members ON domain_member_rel (domain_id, deleted_at, member_type, member_id);
CREATE INDEX IF NOT EXISTS idx_domain_member_metalake ON domain_member_rel (metalake_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_domain_member_deleted ON domain_member_rel (deleted_at, id);

CREATE TABLE IF NOT EXISTS glossary_term_binding (
    metalake_id BIGINT NOT NULL,
    term_id BIGINT NOT NULL,
    target_type VARCHAR(64) NOT NULL,
    target_id BIGINT NOT NULL,
    view_column_name VARCHAR(300) NOT NULL DEFAULT '',
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (term_id, target_type, target_id, view_column_name, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_glossary_binding_target ON glossary_term_binding (target_type, target_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_glossary_binding_metalake ON glossary_term_binding (metalake_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_glossary_binding_deleted ON glossary_term_binding (deleted_at, term_id, target_type, target_id);
COMMENT ON TABLE glossary_term_binding IS 'glossary term bindings to metadata objects and semantic-model metrics';
COMMENT ON COLUMN glossary_term_binding.metalake_id IS 'owning metalake id';
COMMENT ON COLUMN glossary_term_binding.term_id IS 'bound glossary term id';
COMMENT ON COLUMN glossary_term_binding.target_type IS 'binding target type (CATALOG, SCHEMA, TABLE, VIEW, COLUMN, VIEW_COLUMN, FILESET, TOPIC, MODEL, SEMANTIC_MODEL, or METRIC)';
COMMENT ON COLUMN glossary_term_binding.target_id IS 'stable id of the bound metadata object, table column, or semantic-model metric';
COMMENT ON COLUMN glossary_term_binding.view_column_name IS 'view output name for VIEW_COLUMN targets, empty for all other targets';
COMMENT ON COLUMN glossary_term_binding.deleted_at IS 'retirement time in epoch milliseconds, advanced past retained generations to avoid collisions, 0 means live';

CREATE INDEX IF NOT EXISTS idx_column_id_live_version ON table_column_version_info (column_id, table_id, table_version) WHERE deleted_at = 0;

CREATE TABLE IF NOT EXISTS kb_article_meta (
    article_id BIGINT PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    article_name VARCHAR(128) NOT NULL,
    title VARCHAR(512) NOT NULL,
    body_format VARCHAR(32) NOT NULL,
    body_content TEXT NOT NULL,
    status VARCHAR(32) NOT NULL,
    article_comment VARCHAR(256),
    synonyms TEXT NOT NULL,
    source_reference VARCHAR(1024),
    properties TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS uk_kba_name ON kb_article_meta (metalake_id, article_name) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS idx_kba_deleted ON kb_article_meta (deleted_at, article_id);
COMMENT ON TABLE kb_article_meta IS 'Current Knowledge Base Article';
COMMENT ON COLUMN kb_article_meta.article_id IS 'Stable Article ID';
COMMENT ON COLUMN kb_article_meta.metalake_id IS 'Owning metalake ID';
COMMENT ON COLUMN kb_article_meta.article_name IS 'Immutable NFC Article name';
COMMENT ON COLUMN kb_article_meta.title IS 'Display title';
COMMENT ON COLUMN kb_article_meta.body_format IS 'MARKDOWN or HTML';
COMMENT ON COLUMN kb_article_meta.body_content IS 'Current body';
COMMENT ON COLUMN kb_article_meta.status IS 'Article status';
COMMENT ON COLUMN kb_article_meta.article_comment IS 'Optional short comment';
COMMENT ON COLUMN kb_article_meta.synonyms IS 'JSON list of synonyms';
COMMENT ON COLUMN kb_article_meta.source_reference IS 'Optional source reference';
COMMENT ON COLUMN kb_article_meta.properties IS 'JSON properties';
COMMENT ON COLUMN kb_article_meta.revision IS 'Current editing revision';
COMMENT ON COLUMN kb_article_meta.audit_info IS 'Audit information';
COMMENT ON COLUMN kb_article_meta.deleted_at IS 'Soft deletion time in milliseconds, zero for live rows';

CREATE TABLE IF NOT EXISTS kb_article_relation_meta (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    metalake_id BIGINT NOT NULL,
    article_id BIGINT NOT NULL,
    target_type VARCHAR(64) NOT NULL,
    target_id BIGINT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS uk_kba_binding ON kb_article_relation_meta (article_id, target_id, target_type) WHERE deleted_at = 0;
COMMENT ON TABLE kb_article_relation_meta IS 'Current Article bindings';
COMMENT ON COLUMN kb_article_relation_meta.id IS 'Binding row ID';
COMMENT ON COLUMN kb_article_relation_meta.metalake_id IS 'Owning metalake ID';
COMMENT ON COLUMN kb_article_relation_meta.article_id IS 'Owning Article ID';
COMMENT ON COLUMN kb_article_relation_meta.target_type IS 'Bound object type';
COMMENT ON COLUMN kb_article_relation_meta.target_id IS 'Stable bound object ID';
COMMENT ON COLUMN kb_article_relation_meta.current_version IS 'Current row version';
COMMENT ON COLUMN kb_article_relation_meta.last_version IS 'Last row version';
COMMENT ON COLUMN kb_article_relation_meta.audit_info IS 'Audit information';
COMMENT ON COLUMN kb_article_relation_meta.deleted_at IS 'Soft deletion time in milliseconds, zero for live rows';
CREATE INDEX IF NOT EXISTS idx_kba_target ON kb_article_relation_meta (target_id, target_type, deleted_at);
CREATE INDEX IF NOT EXISTS idx_kba_relation_metalake ON kb_article_relation_meta (metalake_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_kba_relation_deleted ON kb_article_relation_meta (deleted_at, id);

CREATE INDEX IF NOT EXISTS idx_owner_meta_metalake ON owner_meta (metalake_id, deleted_at);

CREATE INDEX IF NOT EXISTS idx_kba_binding_scan ON kb_article_relation_meta (target_type, deleted_at, id);

ALTER TABLE domain_meta ADD COLUMN IF NOT EXISTS is_general BOOLEAN NOT NULL DEFAULT FALSE;
COMMENT ON COLUMN domain_meta.is_general IS 'whether this is the built-in General domain of the metalake';

-- Existing metalakes receive the same published General domain as newly created metalakes.
-- A pre-existing user domain named General causes a unique-key conflict, preserving its grants.
INSERT INTO domain_meta (domain_id, domain_name, metalake_id, domain_status, properties, audit_info, is_general)
SELECT FLOOR(RANDOM() * 9007199254740991), 'General', m.metalake_id, 'PUBLISHED', '{}', m.audit_info, TRUE
FROM metalake_meta m
WHERE m.deleted_at = 0
  AND NOT EXISTS (
      SELECT 1 FROM domain_meta d
      WHERE d.metalake_id = m.metalake_id AND d.is_general = TRUE AND d.deleted_at = 0
  );

INSERT INTO domain_member_rel (metalake_id, domain_id, member_type, member_id, audit_info)
SELECT t.metalake_id, d.domain_id, 'GLOSSARY_TERM', t.term_id, t.audit_info
FROM glossary_term_meta t
JOIN domain_meta d ON d.metalake_id = t.metalake_id AND d.is_general = TRUE AND d.deleted_at = 0
WHERE t.deleted_at = 0
  AND NOT EXISTS (
      SELECT 1 FROM domain_member_rel r
      WHERE r.metalake_id = t.metalake_id AND r.member_type = 'GLOSSARY_TERM'
        AND r.member_id = t.term_id AND r.deleted_at = 0
  );

INSERT INTO domain_member_rel (metalake_id, domain_id, member_type, member_id, audit_info)
SELECT a.metalake_id, d.domain_id, 'KNOWLEDGE_BASE_ARTICLE', a.article_id, a.audit_info
FROM kb_article_meta a
JOIN domain_meta d ON d.metalake_id = a.metalake_id AND d.is_general = TRUE AND d.deleted_at = 0
WHERE a.deleted_at = 0
  AND NOT EXISTS (
      SELECT 1 FROM domain_member_rel r
      WHERE r.metalake_id = a.metalake_id AND r.member_type = 'KNOWLEDGE_BASE_ARTICLE'
        AND r.member_id = a.article_id AND r.deleted_at = 0
  );

-- Snapshot policy type onto maintenance history so metrics stay interpretable after policy deletion.
ALTER TABLE table_maintenance_action ADD COLUMN IF NOT EXISTS policy_type VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE table_snapshot_metrics ADD COLUMN IF NOT EXISTS policy_type VARCHAR(64) NOT NULL DEFAULT '';
COMMENT ON COLUMN table_maintenance_action.policy_type IS 'policy type snapshot, kept after the policy is deleted';
COMMENT ON COLUMN table_snapshot_metrics.policy_type IS 'policy type snapshot, kept after the policy is deleted';

UPDATE table_maintenance_action a
SET policy_type = p.policy_type
FROM policy_meta p
WHERE a.policy_id = p.policy_id
  AND a.policy_type = '';

UPDATE table_snapshot_metrics m
SET policy_type = p.policy_type
FROM policy_meta p
WHERE m.policy_id = p.policy_id
  AND m.policy_type = '';

CREATE UNIQUE INDEX IF NOT EXISTS uk_tma_table_type_finished ON table_maintenance_action (table_id, policy_type, finished_at);

-- Record the result of each maintenance action, separate from the result of its job.
ALTER TABLE table_maintenance_action ADD COLUMN IF NOT EXISTS status VARCHAR(64);
ALTER TABLE table_maintenance_action ADD COLUMN IF NOT EXISTS error VARCHAR(2048);
COMMENT ON COLUMN table_maintenance_action.status IS 'maintenance result, SUCCEEDED, FAILED or SKIPPED, NULL if not reported';
COMMENT ON COLUMN table_maintenance_action.error IS 'truncated one-line failure reason, NULL unless status is FAILED';
