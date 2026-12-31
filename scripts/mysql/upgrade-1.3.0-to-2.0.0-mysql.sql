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
SET @ddl = IF((SELECT COUNT(*) = 2 AND SUM(
        (seq_in_index = 1 AND column_name = 'schema_id') OR
        (seq_in_index = 2 AND column_name = 'deleted_at')) = 2
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'schema_meta' AND index_name = 'PRIMARY'),
    'SELECT 1',
    IF((SELECT COUNT(*) = 1 AND MAX(column_name) = 'schema_id'
        FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = 'schema_meta' AND index_name = 'PRIMARY'),
        'ALTER TABLE `schema_meta` DROP PRIMARY KEY, ADD PRIMARY KEY (`schema_id`, `deleted_at`)',
        'ALTER TABLE `schema_meta` ADD PRIMARY KEY (`schema_id`, `deleted_at`)'));
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF((SELECT COUNT(*) = 2 AND SUM(
        (seq_in_index = 1 AND column_name = 'table_id') OR
        (seq_in_index = 2 AND column_name = 'deleted_at')) = 2
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'PRIMARY'),
    'SELECT 1',
    IF((SELECT COUNT(*) = 1 AND MAX(column_name) = 'table_id'
        FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'PRIMARY'),
        'ALTER TABLE `table_meta` DROP PRIMARY KEY, ADD PRIMARY KEY (`table_id`, `deleted_at`)',
        'ALTER TABLE `table_meta` ADD PRIMARY KEY (`table_id`, `deleted_at`)'));
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF((SELECT COUNT(*) = 2 AND SUM(
        (seq_in_index = 1 AND column_name = 'topic_id') OR
        (seq_in_index = 2 AND column_name = 'deleted_at')) = 2
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'PRIMARY'),
    'SELECT 1',
    IF((SELECT COUNT(*) = 1 AND MAX(column_name) = 'topic_id'
        FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'PRIMARY'),
        'ALTER TABLE `topic_meta` DROP PRIMARY KEY, ADD PRIMARY KEY (`topic_id`, `deleted_at`)',
        'ALTER TABLE `topic_meta` ADD PRIMARY KEY (`topic_id`, `deleted_at`)'));
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF((SELECT COUNT(*) = 2 AND SUM(
        (seq_in_index = 1 AND column_name = 'view_id') OR
        (seq_in_index = 2 AND column_name = 'deleted_at')) = 2
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'view_meta' AND index_name = 'PRIMARY'),
    'SELECT 1',
    IF((SELECT COUNT(*) = 1 AND MAX(column_name) = 'view_id'
        FROM information_schema.statistics
        WHERE table_schema = DATABASE() AND table_name = 'view_meta' AND index_name = 'PRIMARY'),
        'ALTER TABLE `view_meta` DROP PRIMARY KEY, ADD PRIMARY KEY (`view_id`, `deleted_at`)',
        'ALTER TABLE `view_meta` ADD PRIMARY KEY (`view_id`, `deleted_at`)'));
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;


-- MySQL has no ADD COLUMN / CREATE INDEX IF NOT EXISTS. Guard completed DDL
-- so a failed upgrade can be restarted from the beginning without --force.
-- Keep each operation in this session; no stored routines or extra privileges are required.

-- Preserve policy_relation_meta from pre-2.0 installations, including its existing data.
-- The 2.0 server no longer reads direct object-policy assignments from this table.

ALTER TABLE `table_column_version_info`
    MODIFY COLUMN `column_comment` VARCHAR(4096) DEFAULT '' COMMENT 'column comment';

-- Support external column names up to 300 characters (including BigQuery).
ALTER TABLE `table_column_version_info` MODIFY COLUMN `column_name` VARCHAR(300) NOT NULL COMMENT 'column name';

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'tag_meta' AND column_name = 'allowed_values'),
    'SELECT 1',
    'ALTER TABLE `tag_meta` ADD COLUMN `allowed_values` MEDIUMTEXT DEFAULT NULL COMMENT ''tag allowed values as a JSON string array, NULL allows any value, [] allows no value'' AFTER `properties`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'uk_ti_mi_mo_del'),
    'SELECT 1',
    'ALTER TABLE `tag_relation_meta` DROP INDEX `uk_ti_mi_mo_del`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND column_name = 'tag_value'),
    'SELECT 1',
    'ALTER TABLE `tag_relation_meta` ADD COLUMN `tag_value` VARCHAR(256) NOT NULL DEFAULT '''' COMMENT ''tag assignment value, empty string means no value'' AFTER `metadata_object_type`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'idp_user_meta' AND column_name = 'enabled'),
    'SELECT 1',
    'ALTER TABLE `idp_user_meta` ADD COLUMN `enabled` TINYINT(1) NOT NULL DEFAULT 1 COMMENT ''whether the user is enabled, 0 is disabled, 1 is enabled'' AFTER `password_hash`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'idp_group_meta' AND column_name = 'group_comment'),
    'SELECT 1',
    'ALTER TABLE `idp_group_meta` ADD COLUMN `group_comment` VARCHAR(1024) DEFAULT '''' COMMENT ''idp group comment'' AFTER `group_name`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- add audit_info as nullable first for MySQL 5.7 compatibility (TEXT cannot have defaults)
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'idp_user_meta' AND column_name = 'audit_info'),
    'SELECT 1',
    'ALTER TABLE `idp_user_meta` ADD COLUMN `audit_info` MEDIUMTEXT COMMENT ''idp user audit info'' AFTER `enabled`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE `idp_user_meta`
    SET `audit_info` = '{}'
    WHERE `audit_info` IS NULL;

ALTER TABLE `idp_user_meta`
    MODIFY COLUMN `audit_info` MEDIUMTEXT NOT NULL COMMENT 'idp user audit info' AFTER `enabled`;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'idp_group_meta' AND column_name = 'audit_info'),
    'SELECT 1',
    'ALTER TABLE `idp_group_meta` ADD COLUMN `audit_info` MEDIUMTEXT COMMENT ''idp group audit info'' AFTER `group_comment`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE `idp_group_meta`
    SET `audit_info` = '{}'
    WHERE `audit_info` IS NULL;

ALTER TABLE `idp_group_meta`
    MODIFY COLUMN `audit_info` MEDIUMTEXT NOT NULL COMMENT 'idp group audit info' AFTER `group_comment`;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'idp_user_group_rel' AND column_name = 'audit_info'),
    'SELECT 1',
    'ALTER TABLE `idp_user_group_rel` ADD COLUMN `audit_info` MEDIUMTEXT COMMENT ''idp user group relation audit info'' AFTER `group_id`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE `idp_user_group_rel`
    SET `audit_info` = '{}'
    WHERE `audit_info` IS NULL;

ALTER TABLE `idp_user_group_rel`
    MODIFY COLUMN `audit_info` MEDIUMTEXT NOT NULL COMMENT 'idp user group relation audit info' AFTER `group_id`;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'uk_ti_mi_mo_tv_del'),
    'SELECT 1',
    'CREATE UNIQUE INDEX `uk_ti_mi_mo_tv_del` ON `tag_relation_meta` (`tag_id`, `metadata_object_id`, `metadata_object_type`, `tag_value`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'idx_tid_value'),
    'SELECT 1',
    'CREATE INDEX `idx_tid_value` ON `tag_relation_meta` (`tag_id`, `tag_value`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- Index names are only scoped per-table in MySQL, so the same name could be
-- reused across tables. Prefix each reused name with its table name so that
-- every index name is unique across the whole schema. A database upgraded
-- from 1.3.0 ends up with the same index names as a fresh 2.0.0 install.
SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'schema_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'schema_meta' AND index_name = 'schema_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `schema_meta` RENAME INDEX `idx_mid` TO `schema_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'uk_sid_tn_del')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'table_meta_uk_sid_tn_del'),
    'SELECT 1',
    'ALTER TABLE `table_meta` RENAME INDEX `uk_sid_tn_del` TO `table_meta_uk_sid_tn_del`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'table_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `table_meta` RENAME INDEX `idx_mid` TO `table_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_meta' AND index_name = 'table_meta_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `table_meta` RENAME INDEX `idx_cid` TO `table_meta_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'table_column_version_info_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `table_column_version_info` RENAME INDEX `idx_mid` TO `table_column_version_info_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'table_column_version_info_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `table_column_version_info` RENAME INDEX `idx_cid` TO `table_column_version_info_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'idx_sid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'table_column_version_info_idx_sid'),
    'SELECT 1',
    'ALTER TABLE `table_column_version_info` RENAME INDEX `idx_sid` TO `table_column_version_info_idx_sid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'uk_sid_fn_del')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'fileset_meta_uk_sid_fn_del'),
    'SELECT 1',
    'ALTER TABLE `fileset_meta` RENAME INDEX `uk_sid_fn_del` TO `fileset_meta_uk_sid_fn_del`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'fileset_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `fileset_meta` RENAME INDEX `idx_mid` TO `fileset_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND index_name = 'fileset_meta_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `fileset_meta` RENAME INDEX `idx_cid` TO `fileset_meta_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'fileset_version_info_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `fileset_version_info` RENAME INDEX `idx_mid` TO `fileset_version_info_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'fileset_version_info_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `fileset_version_info` RENAME INDEX `idx_cid` TO `fileset_version_info_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'idx_sid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'fileset_version_info' AND index_name = 'fileset_version_info_idx_sid'),
    'SELECT 1',
    'ALTER TABLE `fileset_version_info` RENAME INDEX `idx_sid` TO `fileset_version_info_idx_sid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'uk_sid_tn_del')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'topic_meta_uk_sid_tn_del'),
    'SELECT 1',
    'ALTER TABLE `topic_meta` RENAME INDEX `uk_sid_tn_del` TO `topic_meta_uk_sid_tn_del`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'topic_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `topic_meta` RENAME INDEX `idx_mid` TO `topic_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'topic_meta' AND index_name = 'topic_meta_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `topic_meta` RENAME INDEX `idx_cid` TO `topic_meta_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'user_role_rel' AND index_name = 'idx_rid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'user_role_rel' AND index_name = 'user_role_rel_idx_rid'),
    'SELECT 1',
    'ALTER TABLE `user_role_rel` RENAME INDEX `idx_rid` TO `user_role_rel_idx_rid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'group_role_rel' AND index_name = 'idx_rid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'group_role_rel' AND index_name = 'group_role_rel_idx_rid'),
    'SELECT 1',
    'ALTER TABLE `group_role_rel` RENAME INDEX `idx_rid` TO `group_role_rel_idx_rid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'tag_relation_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `tag_relation_meta` RENAME INDEX `idx_mid` TO `tag_relation_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND index_name = 'model_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `model_meta` RENAME INDEX `idx_mid` TO `model_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND index_name = 'model_meta_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `model_meta` RENAME INDEX `idx_cid` TO `model_meta_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND column_name = 'current_version'),
    'SELECT 1',
    'ALTER TABLE `model_meta` ADD COLUMN `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT ''model current version'' AFTER `model_latest_version`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'model_meta' AND column_name = 'last_version'),
    'SELECT 1',
    'ALTER TABLE `model_meta` ADD COLUMN `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT ''model last allocated version'' AFTER `current_version`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'model_version_info_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `model_version_info` RENAME INDEX `idx_mid` TO `model_version_info_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'model_version_info_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `model_version_info` RENAME INDEX `idx_cid` TO `model_version_info_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'idx_sid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'model_version_info' AND index_name = 'model_version_info_idx_sid'),
    'SELECT 1',
    'ALTER TABLE `model_version_info` RENAME INDEX `idx_sid` TO `model_version_info_idx_sid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'policy_version_info' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'policy_version_info' AND index_name = 'policy_version_info_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `policy_version_info` RENAME INDEX `idx_mid` TO `policy_version_info_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'uk_sid_fn_del')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'function_meta_uk_sid_fn_del'),
    'SELECT 1',
    'ALTER TABLE `function_meta` RENAME INDEX `uk_sid_fn_del` TO `function_meta_uk_sid_fn_del`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'function_meta_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `function_meta` RENAME INDEX `idx_mid` TO `function_meta_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_meta' AND index_name = 'function_meta_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `function_meta` RENAME INDEX `idx_cid` TO `function_meta_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'idx_mid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'function_version_info_idx_mid'),
    'SELECT 1',
    'ALTER TABLE `function_version_info` RENAME INDEX `idx_mid` TO `function_version_info_idx_mid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'idx_cid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'function_version_info_idx_cid'),
    'SELECT 1',
    'ALTER TABLE `function_version_info` RENAME INDEX `idx_cid` TO `function_version_info_idx_cid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'idx_sid')
    AND EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'function_version_info' AND index_name = 'function_version_info_idx_sid'),
    'SELECT 1',
    'ALTER TABLE `function_version_info` RENAME INDEX `idx_sid` TO `function_version_info_idx_sid`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- `table_version_info` had no primary key. `version` and `deleted_at` become
-- NOT NULL and the existing unique key is promoted to the primary key, which
-- also makes it the InnoDB clustered index.
--
-- Both columns are always supplied on insert by TableVersionBaseSQLProvider,
-- so no row should hold NULL. Verify before running if you are unsure:
--   SELECT COUNT(*) FROM `table_version_info`
--    WHERE `version` IS NULL OR `deleted_at` IS NULL;
-- The statement below fails rather than silently coercing NULL to 0.
-- Skip only the exact completed conversion; unexpected keys must fail the ALTER.
SET @ddl = IF((SELECT COUNT(*) = 3 AND SUM(
        (seq_in_index = 1 AND column_name = 'table_id') OR
        (seq_in_index = 2 AND column_name = 'version') OR
        (seq_in_index = 3 AND column_name = 'deleted_at')) = 3
    FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_version_info' AND index_name = 'PRIMARY')
    AND NOT EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_version_info' AND index_name = 'uk_table_id_version_deleted_at'),
    'SELECT 1',
    'ALTER TABLE `table_version_info` MODIFY COLUMN `version` BIGINT(20) UNSIGNED NOT NULL COMMENT ''table current version'', MODIFY COLUMN `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT ''table deletion timestamp, 0 means not deleted'', DROP INDEX `uk_table_id_version_deleted_at`, ADD PRIMARY KEY (`table_id`, `version`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'job_run_meta' AND column_name = 'job_started_at'),
    'SELECT 1',
    'ALTER TABLE `job_run_meta` ADD COLUMN `job_started_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT ''job started at'' AFTER `job_run_status`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `policy_tag_relation_meta` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `policy_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'policy id',
    `tag_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'tag id',
    `selector` MEDIUMTEXT DEFAULT NULL COMMENT 'policy tag selector JSON, NULL matches tag presence',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'policy tag relation audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'policy tag relation current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'policy tag relation last version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'policy tag relation deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `policy_tag_relation_meta_uk_pid_tid_del` (`policy_id`, `tag_id`, `deleted_at`),
    KEY `policy_tag_relation_meta_idx_tag_id` (`tag_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'policy tag relation';

CREATE TABLE IF NOT EXISTS `policy_role_relation_meta` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `policy_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'policy id',
    `role_name` VARCHAR(128) NOT NULL COMMENT 'role name referenced by the policy content',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'policy role relation current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'policy role relation last version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'policy role relation deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `policy_role_relation_meta_uk_pid_rn_del` (`policy_id`, `role_name`, `deleted_at`),
    KEY `policy_role_relation_meta_idx_role_name` (`role_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'policy role relation';

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'job_run_meta' AND column_name = 'runtime_job_template'),
    'SELECT 1',
    'ALTER TABLE `job_run_meta` ADD COLUMN `runtime_job_template` MEDIUMTEXT DEFAULT NULL COMMENT ''job run runtime job template'' AFTER `job_finished_at`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `semantic_model_meta` (
    `semantic_model_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'semantic model id',
    `semantic_model_name` VARCHAR(128) NOT NULL COMMENT 'semantic model name',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `catalog_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'catalog id',
    `schema_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'schema id',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'semantic model identity audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'current version',
    `active_version` INT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'published revision, 0 if none',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'last allocated version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'semantic model deleted at',
    PRIMARY KEY (`semantic_model_id`),
    UNIQUE KEY `uk_sid_smn_del` (`schema_id`, `semantic_model_name`, `deleted_at`),
    KEY `idx_smm_mid` (`metalake_id`),
    KEY `idx_smm_cid` (`catalog_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'semantic model metadata';

CREATE TABLE IF NOT EXISTS `semantic_model_version_info` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `catalog_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'catalog id',
    `schema_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'schema id',
    `semantic_model_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'semantic model id',
    `version` INT UNSIGNED NOT NULL COMMENT 'semantic model version',
    `publication_status` VARCHAR(32) NOT NULL DEFAULT 'DRAFT' COMMENT 'publication status of the revision',
    `published_by` VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'publishing principal, empty for a draft',
    `published_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'publication time in epoch millis, 0 for a draft',
    `semantic_model_comment` TEXT DEFAULT NULL COMMENT 'semantic model comment snapshot',
    `datasets` MEDIUMTEXT NOT NULL COMMENT 'dataset definitions snapshot (JSON)',
    `relationships` MEDIUMTEXT DEFAULT NULL COMMENT 'relationship definitions snapshot (JSON)',
    `metrics` MEDIUMTEXT DEFAULT NULL COMMENT 'metric definitions snapshot (JSON)',
    `ai_context` MEDIUMTEXT DEFAULT NULL COMMENT 'model AI context snapshot (JSON)',
    `custom_extensions` MEDIUMTEXT DEFAULT NULL COMMENT 'model custom extensions snapshot (JSON)',
    `properties` MEDIUMTEXT DEFAULT NULL COMMENT 'semantic model properties snapshot (JSON)',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'semantic model version audit info',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'version deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_smid_ver_del` (`semantic_model_id`, `version`, `deleted_at`),
    KEY `idx_smvi_mid` (`metalake_id`),
    KEY `idx_smvi_cid` (`catalog_id`),
    KEY `idx_smvi_sid` (`schema_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'semantic model version information';

CREATE TABLE IF NOT EXISTS `semantic_model_metric_meta` (
    `metric_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'stable internal metric id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `catalog_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'catalog id',
    `schema_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'schema id',
    `semantic_model_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'containing semantic model id',
    `metric_name` MEDIUMTEXT NOT NULL COMMENT 'metric name',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'metric retired at',
    PRIMARY KEY (`metric_id`),
    KEY `idx_smmm_model_live` (`semantic_model_id`, `deleted_at`),
    KEY `idx_smmm_mid` (`metalake_id`),
    KEY `idx_smmm_cid` (`catalog_id`),
    KEY `idx_smmm_sid` (`schema_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'semantic model metric identities';

CREATE TABLE IF NOT EXISTS `scheduled_expand_tasks` (
    `task_name` VARCHAR(100) NOT NULL COMMENT 'task name',
    `task_instance` VARCHAR(100) NOT NULL COMMENT 'task instance',
    `task_data` BLOB COMMENT 'serialized task data',
    `execution_time` DATETIME(6) NOT NULL COMMENT 'next execution time',
    `picked` BOOLEAN NOT NULL COMMENT 'whether the task is currently picked',
    `picked_by` VARCHAR(50) COMMENT 'scheduler instance that picked the task',
    `last_heartbeat` DATETIME(6) NULL COMMENT 'last heartbeat from the picker',
    `version` BIGINT NOT NULL COMMENT 'optimistic lock version',
    `consecutive_failures` INT COMMENT 'consecutive failure count',
    `last_success` DATETIME(6) NULL COMMENT 'last successful execution time',
    `last_failure` DATETIME(6) NULL COMMENT 'last failed execution time',
    PRIMARY KEY (`task_name`, `task_instance`),
    KEY `execution_time_idx` (`execution_time`),
    KEY `last_heartbeat_idx` (`last_heartbeat`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'table maintenance expand schedule metadata';

CREATE TABLE IF NOT EXISTS `scheduled_cron_tasks` (
    `task_name` VARCHAR(100) NOT NULL COMMENT 'task name',
    `task_instance` VARCHAR(100) NOT NULL COMMENT 'task instance',
    `task_data` BLOB COMMENT 'serialized task data',
    `execution_time` DATETIME(6) NOT NULL COMMENT 'next execution time',
    `picked` BOOLEAN NOT NULL COMMENT 'whether the task is currently picked',
    `picked_by` VARCHAR(50) COMMENT 'scheduler instance that picked the task',
    `last_heartbeat` DATETIME(6) NULL COMMENT 'last heartbeat from the picker',
    `version` BIGINT NOT NULL COMMENT 'optimistic lock version',
    `consecutive_failures` INT COMMENT 'consecutive failure count',
    `last_success` DATETIME(6) NULL COMMENT 'last successful execution time',
    `last_failure` DATETIME(6) NULL COMMENT 'last failed execution time',
    PRIMARY KEY (`task_name`, `task_instance`),
    KEY `execution_time_idx` (`execution_time`),
    KEY `last_heartbeat_idx` (`last_heartbeat`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'table maintenance cron schedule metadata';

CREATE TABLE IF NOT EXISTS `scheduled_commit_tasks` (
    `task_name` VARCHAR(100) NOT NULL COMMENT 'task name',
    `task_instance` VARCHAR(100) NOT NULL COMMENT 'task instance',
    `task_data` BLOB COMMENT 'serialized task data',
    `execution_time` DATETIME(6) NOT NULL COMMENT 'next execution time',
    `picked` BOOLEAN NOT NULL COMMENT 'whether the task is currently picked',
    `picked_by` VARCHAR(50) COMMENT 'scheduler instance that picked the task',
    `last_heartbeat` DATETIME(6) NULL COMMENT 'last heartbeat from the picker',
    `version` BIGINT NOT NULL COMMENT 'optimistic lock version',
    `consecutive_failures` INT COMMENT 'consecutive failure count',
    `last_success` DATETIME(6) NULL COMMENT 'last successful execution time',
    `last_failure` DATETIME(6) NULL COMMENT 'last failed execution time',
    PRIMARY KEY (`task_name`, `task_instance`),
    KEY `execution_time_idx` (`execution_time`),
    KEY `last_heartbeat_idx` (`last_heartbeat`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'table maintenance commit schedule metadata';

CREATE TABLE IF NOT EXISTS `table_maintenance_action` (
    `action_id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'maintenance action id',
    `job_id` BIGINT(20) UNSIGNED NULL COMMENT 'job run id, maps to job_run_meta.job_run_id',
    `table_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'table id from table_meta',
    `policy_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'policy id from policy_meta',
    `policy_type` VARCHAR(64) NOT NULL COMMENT 'policy type snapshot, kept after the policy is deleted',
    `before_metrics_id` BIGINT(20) UNSIGNED NULL COMMENT 'table_snapshot_metrics.metrics_id for S0 sample',
    `after_metrics_id` BIGINT(20) UNSIGNED NULL COMMENT 'table_snapshot_metrics.metrics_id for S1 sample',
    `created_at` BIGINT(20) UNSIGNED NOT NULL COMMENT 'creation timestamp in milliseconds',
    `finished_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'finish millis, 0 = soft in-flight slot (one per table/policy type)',
    PRIMARY KEY (`action_id`),
    KEY `idx_tma_job_id` (`job_id`),
    -- Soft slot: finished_at=0 is exclusive per table/policy type (one in-flight finish).
    UNIQUE KEY `uk_tma_table_policy_finished` (`table_id`, `policy_id`, `finished_at`),
    KEY `idx_tma_before_metrics` (`before_metrics_id`),
    KEY `idx_tma_after_metrics` (`after_metrics_id`),
    KEY `idx_tma_created_at` (`created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'table maintenance action metadata';

CREATE TABLE IF NOT EXISTS `table_snapshot_metrics` (
    `metrics_id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'metrics row id',
    `table_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'table id from table_meta',
    `policy_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'policy id from policy_meta',
    `policy_type` VARCHAR(64) NOT NULL COMMENT 'policy type snapshot, kept after the policy is deleted',
    `snapshot_id` BIGINT(20) NOT NULL COMMENT 'Iceberg snapshot id',
    `metrics_value` MEDIUMTEXT NOT NULL COMMENT 'metrics value as JSON',
    `created_at` BIGINT(20) UNSIGNED NOT NULL COMMENT 'creation timestamp in milliseconds',
    PRIMARY KEY (`metrics_id`),
    KEY `idx_tsm_tid_pid_sid` (`table_id`, `policy_id`, `snapshot_id`),
    KEY `idx_tsm_created_at` (`created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'table snapshot metrics metadata';

-- Merge duplicate live owners left by concurrent assignments: the newest live row
-- (largest id) wins, and older ones are soft-deleted.
UPDATE `owner_meta` o
    JOIN (
        SELECT `metadata_object_id`, `metadata_object_type`, MAX(`id`) AS keep_id
        FROM `owner_meta`
        WHERE `deleted_at` = 0
        GROUP BY `metadata_object_id`, `metadata_object_type`
        HAVING COUNT(*) > 1
    ) d ON o.`metadata_object_id` = d.`metadata_object_id`
       AND o.`metadata_object_type` = d.`metadata_object_type`
    SET o.`deleted_at` = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000),
        o.`updated_at` = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000)
    WHERE o.`deleted_at` = 0 AND o.`id` <> d.keep_id;

-- Separate the optimistic-concurrency token from the history version for fileset and policy.
-- Until now `current_version` served as both: it is the join key into `*_version_info` and the
-- value the CAS compares, so every alter had to advance it and write a snapshot even when nothing
-- in that snapshot changed. `occ_version` takes over the CAS; `current_version` again advances
-- only when the stored snapshot changes. The default is the whole backfill, because `occ_version`
-- is only ever compared against itself on the same row.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'fileset_meta' AND column_name = 'occ_version'),
    'SELECT 1',
    'ALTER TABLE `fileset_meta` ADD COLUMN `occ_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT ''fileset optimistic concurrency version'' AFTER `last_version`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'policy_meta' AND column_name = 'occ_version'),
    'SELECT 1',
    'ALTER TABLE `policy_meta` ADD COLUMN `occ_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT ''policy optimistic concurrency version'' AFTER `last_version`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- Role deletion soft-deletes relation rows by role_id.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'group_role_rel' AND column_name = 'role_id' AND seq_in_index = 1),
    'SELECT 1',
    'ALTER TABLE `group_role_rel` ADD INDEX `group_role_rel_idx_role_id` (`role_id`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `semantic_model_source_rel` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'containing metalake id',
    `semantic_model_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'containing semantic model id',
    `dataset_name` MEDIUMTEXT NOT NULL COMMENT 'exact dataset name in the associated revisions',
    `source_type` VARCHAR(64) NOT NULL COMMENT 'TABLE or VIEW',
    `source_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'resolved source object id',
    `from_version` INT UNSIGNED NOT NULL COMMENT 'first revision containing this association',
    `to_version` INT UNSIGNED NOT NULL DEFAULT 0 COMMENT 'first revision without it, 0 if open',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'association retired at',
    PRIMARY KEY (`id`),
    KEY `idx_smsr_model` (`semantic_model_id`, `deleted_at`),
    KEY `idx_smsr_source` (`metalake_id`, `source_type`, `source_id`, `deleted_at`),
    KEY `idx_smsr_deleted_at` (`deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
  COMMENT 'versioned semantic model dataset source associations';

-- Clear governance attached to retired external registrations before their IDs can be reused.
-- A retry must preserve relationships attached to a new active registration of the same ID.
UPDATE owner_meta r
SET deleted_at = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000),
    updated_at = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000)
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
SET deleted_at = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000)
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
SET deleted_at = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000)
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
SET deleted_at = ((UNIX_TIMESTAMP() * 1000.0) + EXTRACT(MICROSECOND FROM CURRENT_TIMESTAMP(3)) / 1000)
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

CREATE TABLE IF NOT EXISTS `domain_meta` (
    `domain_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'domain id',
    `domain_name` VARCHAR(128) NOT NULL COMMENT 'domain name',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `domain_comment` VARCHAR(256) DEFAULT '' COMMENT 'domain comment',
    `domain_status` VARCHAR(16) NOT NULL DEFAULT 'DRAFT' COMMENT 'domain status, DRAFT or PUBLISHED',
    `backing_tag_id` BIGINT(20) UNSIGNED DEFAULT NULL COMMENT 'id of the backing tag, NULL if the domain has none',
    `backing_tag_value` VARCHAR(256) DEFAULT NULL COMMENT 'value of the backing tag, NULL binds the tag without a value',
    `properties` MEDIUMTEXT DEFAULT NULL COMMENT 'domain properties',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'domain audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'domain current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'domain last version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'domain deleted at',
    PRIMARY KEY (`domain_id`),
    UNIQUE KEY `uk_mi_dn_del` (`metalake_id`, `domain_name`, `deleted_at`),
    KEY `domain_meta_idx_backing_tag` (`metalake_id`, `backing_tag_id`, `backing_tag_value`, `deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'domain metadata';

CREATE TABLE IF NOT EXISTS `domain_rel` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `parent_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'parent domain id',
    `child_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'sub-domain id',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'domain relation audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'domain relation current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'domain relation last version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'domain relation deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_dr_ci_del` (`child_id`, `deleted_at`),
    KEY `domain_rel_idx_parent` (`parent_id`, `deleted_at`),
    KEY `domain_rel_idx_metalake` (`metalake_id`, `deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'domain parent relation';

CREATE TABLE IF NOT EXISTS `iceberg_idempotency_meta` (
  `idempotency_key`  VARCHAR(36)         NOT NULL     COMMENT 'client-provided UUIDv7 idempotency key',
  `http_method`      VARCHAR(16)         NOT NULL     COMMENT 'HTTP method of the request',
  `request_uri`      MEDIUMTEXT          NOT NULL     COMMENT 'encoded request path and sorted query string',
  `http_status`      INT(10) UNSIGNED    DEFAULT NULL COMMENT 'HTTP status of finalized response, NULL while reserved',
  `response_summary` MEDIUMTEXT          DEFAULT NULL COMMENT 'serialized response body (JSON) for replay',
  `audit_info`       MEDIUMTEXT          NOT NULL     COMMENT 'idempotency record audit info',
  `created_at`       BIGINT(20) UNSIGNED NOT NULL     COMMENT 'record created at (unix epoch millis)',
  `expires_at`       BIGINT(20) UNSIGNED NOT NULL     COMMENT 'record expires at (unix epoch millis)',
  PRIMARY KEY (`idempotency_key`),
  KEY `idx_iim_expires` (`expires_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'Iceberg REST idempotency records';

-- Index live metadata lists and relationship cleanup by their lookup keys and deletion status.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_meta' AND index_name = 'idx_tag_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_tag_meta_live` ON `tag_meta` (`metalake_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'policy_meta' AND index_name = 'idx_policy_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_policy_meta_live` ON `policy_meta` (`metalake_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'role_meta' AND index_name = 'idx_role_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_role_meta_live` ON `role_meta` (`metalake_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'user_meta' AND index_name = 'idx_user_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_user_meta_live` ON `user_meta` (`metalake_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'tag_relation_meta' AND index_name = 'idx_tag_relation_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_tag_relation_meta_live` ON `tag_relation_meta` (`metadata_object_id`, `metadata_object_type`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'role_meta_securable_object' AND index_name = 'idx_role_meta_securable_object_live'),
    'SELECT 1',
    'CREATE INDEX `idx_role_meta_securable_object_live` ON `role_meta_securable_object` (`metadata_object_id`, `type`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'user_role_rel' AND index_name = 'idx_user_role_rel_live'),
    'SELECT 1',
    'CREATE INDEX `idx_user_role_rel_live` ON `user_role_rel` (`role_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'policy_tag_relation_meta' AND index_name = 'idx_policy_tag_relation_meta_live'),
    'SELECT 1',
    'CREATE INDEX `idx_policy_tag_relation_meta_live` ON `policy_tag_relation_meta` (`tag_id`, `deleted_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `ontology_meta` (
    `ontology_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'ontology id',
    `ontology_name` VARCHAR(128) NOT NULL COMMENT 'ontology name',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'ontology identity audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'last allocated version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'ontology deleted at',
    PRIMARY KEY (`ontology_id`),
    UNIQUE KEY `uk_onm_mid_name_del` (`metalake_id`, `ontology_name`, `deleted_at`),
    KEY `idx_onm_deleted` (`deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'ontology identity';

CREATE TABLE IF NOT EXISTS `ontology_version_info` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `ontology_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'ontology id',
    `version` INT UNSIGNED NOT NULL COMMENT 'version',
    `ontology_comment` TEXT DEFAULT NULL COMMENT 'comment snapshot',
    `definition` MEDIUMTEXT NOT NULL COMMENT 'normalized OntologyDefinition (JSON)',
    `properties` MEDIUMTEXT DEFAULT NULL COMMENT 'properties snapshot (JSON)',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'version audit info',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'version deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_onvi_oid_ver_del` (`ontology_id`, `version`, `deleted_at`),
    KEY `idx_onvi_mid` (`metalake_id`, `deleted_at`),
    KEY `idx_onvi_deleted` (`deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'ontology versions';

CREATE TABLE IF NOT EXISTS `ontology_mapping_meta` (
    `mapping_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'mapping id',
    `mapping_name` VARCHAR(128) NOT NULL COMMENT 'mapping name',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `catalog_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'catalog id',
    `schema_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'schema id',
    `semantic_model_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'parent semantic model id',
    `ontology_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'referenced ontology id, fixed for life',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'mapping identity audit info',
    `current_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'current version',
    `last_version` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'last allocated version',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'mapping deleted at',
    PRIMARY KEY (`mapping_id`),
    UNIQUE KEY `uk_onmm_smid_name_del` (`semantic_model_id`, `mapping_name`, `deleted_at`),
    UNIQUE KEY `uk_onmm_smid_oid_del` (`semantic_model_id`, `ontology_id`, `deleted_at`),
    KEY `idx_onmm_oid` (`ontology_id`, `deleted_at`),
    KEY `idx_onmm_mid` (`metalake_id`, `deleted_at`),
    KEY `idx_onmm_cid` (`catalog_id`, `deleted_at`),
    KEY `idx_onmm_sid` (`schema_id`, `deleted_at`),
    KEY `idx_onmm_deleted` (`deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'ontology mapping identity';

CREATE TABLE IF NOT EXISTS `ontology_mapping_version_info` (
    `id` BIGINT(20) UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'auto increment id',
    `metalake_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'metalake id',
    `catalog_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'catalog id',
    `schema_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'schema id',
    `mapping_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'mapping id',
    `version` INT UNSIGNED NOT NULL COMMENT 'version',
    `mapping_comment` TEXT DEFAULT NULL COMMENT 'comment snapshot',
    `definition` MEDIUMTEXT NOT NULL COMMENT 'normalized OntologyMappingDefinition (JSON)',
    `properties` MEDIUMTEXT DEFAULT NULL COMMENT 'properties snapshot (JSON)',
    `audit_info` MEDIUMTEXT NOT NULL COMMENT 'version audit info',
    `deleted_at` BIGINT(20) UNSIGNED NOT NULL DEFAULT 0 COMMENT 'version deleted at',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_onmvi_mpid_ver_del` (`mapping_id`, `version`, `deleted_at`),
    KEY `idx_onmvi_mid` (`metalake_id`, `deleted_at`),
    KEY `idx_onmvi_cid` (`catalog_id`, `deleted_at`),
    KEY `idx_onmvi_sid` (`schema_id`, `deleted_at`),
    KEY `idx_onmvi_deleted` (`deleted_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'ontology mapping versions';

CREATE TABLE IF NOT EXISTS glossary_term_revision_head (
    term_id BIGINT PRIMARY KEY COMMENT 'Stable term ID shared by all revisions, including candidates created before first publication',
    metalake_id BIGINT NOT NULL COMMENT 'Metalake that owns the term and scopes its reserved name',
    last_revision BIGINT NOT NULL COMMENT 'Highest business revision_id allocated in glossary_term_revision_info for this term (independent of glossary_term_meta.current_version)',
    published_revision BIGINT COMMENT 'References glossary_term_revision_info.revision_id for the live snapshot in glossary_term_meta, NULL before first publication',
    candidate_revision BIGINT COMMENT 'References glossary_term_revision_info.revision_id for the active DRAFT or SUBMITTED snapshot, NULL when no pending change exists',
    reserved_name VARCHAR(384) COLLATE utf8mb4_bin COMMENT 'Normalized term name held by an unpublished candidate, released on publication or rejection',
    CONSTRAINT uk_glossary_candidate_name UNIQUE (metalake_id, reserved_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Business revision pointers (referencing glossary_term_revision_info.revision_id) and pending name reservation for one glossary term';

CREATE TABLE IF NOT EXISTS glossary_term_revision_info (
    term_id BIGINT NOT NULL COMMENT 'Stable term ID to which this snapshot belongs',
    revision_id BIGINT NOT NULL COMMENT 'Business revision number within this term, referenced by glossary_term_revision_head.(last_revision, published_revision, candidate_revision), independent of glossary_term_meta.current_version',
    base_meta_version BIGINT NOT NULL COMMENT 'Snapshot of glossary_term_meta.current_version when this revision was created (0 before first publication), checked on publication to prevent overwriting concurrent live updates',
    lifecycle VARCHAR(16) NOT NULL COMMENT 'Publication state of this revision: DRAFT, SUBMITTED, PUBLISHED, REJECTED or SUPERSEDED',
    snapshot LONGTEXT NOT NULL COMMENT 'JSON containing the definition, audit fields, synonyms, domain membership and term relationships at capture time',
    PRIMARY KEY (term_id, revision_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Immutable business revision snapshots where revision_id is referenced by glossary_term_revision_head and base_meta_version tracks glossary_term_meta.current_version';

CREATE TABLE IF NOT EXISTS glossary_term_meta (
    term_id BIGINT NOT NULL PRIMARY KEY COMMENT 'globally unique glossary term id',
    metalake_id BIGINT NOT NULL COMMENT 'owning metalake id',
    name VARCHAR(128) COLLATE utf8mb4_bin NOT NULL COMMENT 'glossary term display name, preserving case and internal whitespace',
    name_key VARCHAR(384) COLLATE utf8mb4_bin NOT NULL COMMENT 'lookup and uniqueness key: trimmed, whitespace-collapsed and lowercased name, e.g. " Active   Customer " -> "active customer"',
    definition MEDIUMTEXT COMMENT 'optional glossary term definition',
    status VARCHAR(16) NOT NULL COMMENT 'glossary term status: DRAFT, APPROVED or DEPRECATED',
    links MEDIUMTEXT NOT NULL COMMENT 'documentation links as a JSON array of label and URL pairs',
    source_ref VARCHAR(128) COLLATE utf8mb4_bin COMMENT 'optional external source identifier, e.g. "crm:123", case and trailing spaces are significant',
    -- MySQL 5.7 collations pad spaces. The binary key preserves exact source references.
    source_ref_key VARBINARY(512) GENERATED ALWAYS AS (CAST(source_ref AS BINARY)) STORED COMMENT 'generated binary source reference key for exact uniqueness, e.g. "ref:A" -> 0x7265663A41 but "ref:A " -> 0x7265663A4120',
    properties MEDIUMTEXT NOT NULL COMMENT 'glossary term properties as a JSON object',
    audit_info MEDIUMTEXT NOT NULL COMMENT 'glossary term audit info as a JSON object',
    current_version BIGINT NOT NULL DEFAULT 1 COMMENT 'Live row concurrency version starting at 1 and incremented on each live update, referenced by glossary_term_revision_info.base_meta_version and independent of business revision_id',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'soft deletion time in epoch milliseconds, 0 means live',
    -- NULL exempts deleted generations from uniqueness, even at the same deletion time.
    live_row INT GENERATED ALWAYS AS (CASE WHEN deleted_at = 0 THEN 1 ELSE NULL END) STORED COMMENT 'generated live-row discriminator, only live rows reserve unique keys, e.g. deleted_at=0 -> 1 and deleted_at=1700000000000 -> NULL',
    CONSTRAINT uk_glossary_name UNIQUE (metalake_id, name_key, live_row),
    CONSTRAINT uk_glossary_source UNIQUE (metalake_id, source_ref_key, live_row)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'Live published glossary term definitions where row concurrency is tracked by current_version (independent of glossary_term_revision_info.revision_id)';

CREATE TABLE IF NOT EXISTS glossary_term_synonym (
    term_id BIGINT NOT NULL COMMENT 'globally unique glossary term id',
    metalake_id BIGINT NOT NULL COMMENT 'owning metalake id',
    synonym VARCHAR(128) COLLATE utf8mb4_bin NOT NULL COMMENT 'glossary term synonym display name',
    synonym_key VARCHAR(384) COLLATE utf8mb4_bin NOT NULL COMMENT 'synonym lookup key: trimmed, whitespace-collapsed and lowercased synonym, e.g. " ACTIVE   USER " -> "active user"',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'soft deletion time in epoch milliseconds, 0 means live',
    PRIMARY KEY (term_id, synonym_key, deleted_at),
    KEY idx_glossary_synonym (metalake_id, synonym_key, deleted_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'glossary term synonyms, different terms may share the same synonym';

CREATE TABLE IF NOT EXISTS glossary_term_rel (
    metalake_id BIGINT NOT NULL COMMENT 'owning metalake id',
    from_term_id BIGINT NOT NULL COMMENT 'child id for BROADER, smaller endpoint id for RELATED',
    to_term_id BIGINT NOT NULL COMMENT 'parent id for BROADER, larger endpoint id for RELATED',
    rel_type VARCHAR(16) NOT NULL COMMENT 'BROADER, RELATED, CONTAINS or REPLACED_BY (only RELATED is symmetric)',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'retirement time in epoch milliseconds, advanced past retained generations to avoid collisions, 0 means live',
    PRIMARY KEY (from_term_id, to_term_id, rel_type, deleted_at),
    KEY idx_glossary_rel_to (to_term_id, rel_type, deleted_at),
    KEY idx_glossary_rel_metalake (metalake_id, deleted_at),
    KEY idx_glossary_rel_deleted (deleted_at, from_term_id, to_term_id, rel_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'glossary directed broader and canonical related edges';

CREATE TABLE IF NOT EXISTS glossary_hierarchy_lock (
    metalake_id BIGINT NOT NULL PRIMARY KEY COMMENT 'owning metalake id, one database mutex row per metalake'
) ENGINE=InnoDB COMMENT 'serializes glossary hierarchy and name checks within a metalake';

CREATE TABLE IF NOT EXISTS domain_member_rel (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT 'Membership row ID',
    metalake_id BIGINT NOT NULL COMMENT 'Owning metalake ID',
    domain_id BIGINT NOT NULL COMMENT 'Domain ID',
    member_type VARCHAR(64) NOT NULL COMMENT 'GLOSSARY_TERM or KNOWLEDGE_BASE_ARTICLE',
    member_id BIGINT NOT NULL COMMENT 'Stable member ID',
    current_version INT NOT NULL DEFAULT 1 COMMENT 'Current membership row version, initialized to 1 on each attachment',
    last_version INT NOT NULL DEFAULT 1 COMMENT 'Last membership row version, initialized to 1 on each attachment',
    audit_info MEDIUMTEXT NOT NULL COMMENT 'Audit information',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'Soft deletion time in milliseconds, zero for live rows',
    CONSTRAINT uk_domain_member UNIQUE (member_type, member_id, domain_id, deleted_at),
    INDEX idx_domain_members (domain_id, deleted_at, member_type, member_id),
    INDEX idx_domain_member_metalake (metalake_id, deleted_at),
    INDEX idx_domain_member_deleted (deleted_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Explicit Domain memberships';

CREATE TABLE IF NOT EXISTS glossary_term_binding (
    metalake_id BIGINT NOT NULL COMMENT 'owning metalake id',
    term_id BIGINT NOT NULL COMMENT 'bound glossary term id',
    target_type VARCHAR(64) NOT NULL COMMENT 'binding target type (CATALOG, SCHEMA, TABLE, VIEW, COLUMN, VIEW_COLUMN, FILESET, TOPIC, MODEL, SEMANTIC_MODEL, or METRIC)',
    target_id BIGINT NOT NULL COMMENT 'stable id of the bound metadata object, table column, or semantic-model metric',
    view_column_name VARBINARY(1200) NOT NULL DEFAULT '' COMMENT 'exact UTF-8 view output name including trailing spaces, empty for other targets',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'retirement time in epoch milliseconds, advanced past retained generations to avoid collisions, 0 means live',
    PRIMARY KEY (term_id, target_type, target_id, view_column_name, deleted_at),
    KEY idx_glossary_binding_target (target_type, target_id, deleted_at),
    KEY idx_glossary_binding_metalake (metalake_id, deleted_at),
    KEY idx_glossary_binding_deleted (deleted_at, term_id, target_type, target_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT 'glossary term bindings to metadata objects and semantic-model metrics';

SET @ddl = IF(EXISTS (SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_column_version_info' AND index_name = 'idx_column_id_live_version'),
    'SELECT 1', 'CREATE INDEX idx_column_id_live_version ON table_column_version_info (column_id, deleted_at, table_id, table_version)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS kb_article_meta (
    article_id BIGINT PRIMARY KEY COMMENT 'Stable Article ID',
    metalake_id BIGINT NOT NULL COMMENT 'Owning metalake ID',
    article_name VARCHAR(128) NOT NULL COMMENT 'Immutable NFC Article name',
    title VARCHAR(512) NOT NULL COMMENT 'Display title',
    body_format VARCHAR(32) NOT NULL COMMENT 'MARKDOWN or HTML',
    body_content MEDIUMTEXT NOT NULL COMMENT 'Current body',
    status VARCHAR(32) NOT NULL COMMENT 'Article status',
    article_comment VARCHAR(256) COMMENT 'Optional short comment',
    synonyms TEXT NOT NULL COMMENT 'JSON list of synonyms',
    source_reference VARCHAR(1024) COMMENT 'Optional source reference',
    properties MEDIUMTEXT NOT NULL COMMENT 'JSON properties',
    revision BIGINT NOT NULL DEFAULT 1 COMMENT 'Current editing revision',
    audit_info MEDIUMTEXT NOT NULL COMMENT 'Audit information',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'Soft deletion time in milliseconds, zero for live rows',
    live_key INT GENERATED ALWAYS AS (CASE WHEN deleted_at = 0 THEN 1 ELSE NULL END) STORED COMMENT 'Only live rows reserve the unique key',
    CONSTRAINT uk_kba_name UNIQUE (metalake_id, article_name, live_key),
    INDEX idx_kba_deleted (deleted_at, article_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Current Knowledge Base Article';

CREATE TABLE IF NOT EXISTS kb_article_relation_meta (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT 'Binding row ID',
    metalake_id BIGINT NOT NULL COMMENT 'Owning metalake ID',
    article_id BIGINT NOT NULL COMMENT 'Owning Article ID',
    target_type VARCHAR(64) NOT NULL COMMENT 'Bound object type',
    target_id BIGINT NOT NULL COMMENT 'Stable bound object ID',
    current_version INT NOT NULL DEFAULT 1 COMMENT 'Current row version',
    last_version INT NOT NULL DEFAULT 1 COMMENT 'Last row version',
    audit_info MEDIUMTEXT NOT NULL COMMENT 'Audit information',
    deleted_at BIGINT NOT NULL DEFAULT 0 COMMENT 'Soft deletion time in milliseconds, zero for live rows',
    live_key INT GENERATED ALWAYS AS (CASE WHEN deleted_at = 0 THEN 1 ELSE NULL END) STORED COMMENT 'Only live rows reserve the unique key',
    CONSTRAINT uk_kba_binding UNIQUE (article_id, target_id, target_type, live_key),
    INDEX idx_kba_target (target_id, target_type, deleted_at),
    INDEX idx_kba_relation_metalake (metalake_id, deleted_at),
    INDEX idx_kba_relation_deleted (deleted_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Current Article bindings';

-- Scope cascading owner cleanup to live rows in one metalake. Earlier 2.0 snapshots
-- can already have the single-column index under the same name.
SET @ddl = (SELECT CASE
    WHEN COUNT(*) = 2 AND MIN(non_unique) = 1 AND SUM(
        (seq_in_index = 1 AND column_name = 'metalake_id') OR
        (seq_in_index = 2 AND column_name = 'deleted_at')) = 2 THEN 'SELECT 1'
    WHEN COUNT(*) = 1 AND MIN(non_unique) = 1 AND MAX(column_name) = 'metalake_id' THEN
        'ALTER TABLE owner_meta DROP INDEX idx_owner_meta_metalake, ADD INDEX idx_owner_meta_metalake (metalake_id, deleted_at)'
    ELSE 'ALTER TABLE owner_meta ADD INDEX idx_owner_meta_metalake (metalake_id, deleted_at)'
    END FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'owner_meta' AND index_name = 'idx_owner_meta_metalake');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'kb_article_relation_meta' AND index_name = 'idx_kba_binding_scan'),
    'SELECT 1',
    'CREATE INDEX idx_kba_binding_scan ON kb_article_relation_meta (target_type, deleted_at, id)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = (SELECT CASE
    WHEN COUNT(*) = 0 THEN 'ALTER TABLE `domain_meta` ADD COLUMN `is_general` BOOLEAN NOT NULL DEFAULT FALSE COMMENT ''whether this is the built-in General domain of the metalake'''
    WHEN MAX(column_comment) = '' THEN 'ALTER TABLE `domain_meta` MODIFY COLUMN `is_general` BOOLEAN NOT NULL DEFAULT FALSE COMMENT ''whether this is the built-in General domain of the metalake'''
    ELSE 'SELECT 1' END
    FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'domain_meta' AND column_name = 'is_general');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- Existing metalakes receive the same published General domain as newly created metalakes.
-- A pre-existing user domain named General causes a unique-key conflict, preserving its grants.
INSERT INTO `domain_meta` (`domain_id`, `domain_name`, `metalake_id`, `domain_status`, `properties`, `audit_info`, `is_general`)
SELECT FLOOR(RAND() * 9007199254740991), 'General', m.`metalake_id`, 'PUBLISHED', '{}', m.`audit_info`, TRUE
FROM `metalake_meta` m
WHERE m.`deleted_at` = 0
  AND NOT EXISTS (
      SELECT 1 FROM `domain_meta` d
      WHERE d.`metalake_id` = m.`metalake_id` AND d.`is_general` = TRUE AND d.`deleted_at` = 0
  );

INSERT INTO `domain_member_rel` (`metalake_id`, `domain_id`, `member_type`, `member_id`, `audit_info`)
SELECT t.`metalake_id`, d.`domain_id`, 'GLOSSARY_TERM', t.`term_id`, t.`audit_info`
FROM `glossary_term_meta` t
JOIN `domain_meta` d ON d.`metalake_id` = t.`metalake_id` AND d.`is_general` = TRUE AND d.`deleted_at` = 0
WHERE t.`deleted_at` = 0
  AND NOT EXISTS (
      SELECT 1 FROM `domain_member_rel` r
      WHERE r.`metalake_id` = t.`metalake_id` AND r.`member_type` = 'GLOSSARY_TERM'
        AND r.`member_id` = t.`term_id` AND r.`deleted_at` = 0
  );

INSERT INTO `domain_member_rel` (`metalake_id`, `domain_id`, `member_type`, `member_id`, `audit_info`)
SELECT a.`metalake_id`, d.`domain_id`, 'KNOWLEDGE_BASE_ARTICLE', a.`article_id`, a.`audit_info`
FROM `kb_article_meta` a
JOIN `domain_meta` d ON d.`metalake_id` = a.`metalake_id` AND d.`is_general` = TRUE AND d.`deleted_at` = 0
WHERE a.`deleted_at` = 0
  AND NOT EXISTS (
      SELECT 1 FROM `domain_member_rel` r
      WHERE r.`metalake_id` = a.`metalake_id` AND r.`member_type` = 'KNOWLEDGE_BASE_ARTICLE'
        AND r.`member_id` = a.`article_id` AND r.`deleted_at` = 0
  );

-- Snapshot policy type onto maintenance history so metrics stay interpretable after policy deletion.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'table_maintenance_action' AND column_name = 'policy_type'),
    'SELECT 1',
    'ALTER TABLE `table_maintenance_action` ADD COLUMN `policy_type` VARCHAR(64) NOT NULL DEFAULT '''' COMMENT ''policy type snapshot, kept after the policy is deleted'' AFTER `policy_id`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'table_snapshot_metrics' AND column_name = 'policy_type'),
    'SELECT 1',
    'ALTER TABLE `table_snapshot_metrics` ADD COLUMN `policy_type` VARCHAR(64) NOT NULL DEFAULT '''' COMMENT ''policy type snapshot, kept after the policy is deleted'' AFTER `policy_id`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

UPDATE `table_maintenance_action` a
JOIN `policy_meta` p ON a.`policy_id` = p.`policy_id`
SET a.`policy_type` = p.`policy_type`
WHERE a.`policy_type` = '';

UPDATE `table_snapshot_metrics` m
JOIN `policy_meta` p ON m.`policy_id` = p.`policy_id`
SET m.`policy_type` = p.`policy_type`
WHERE m.`policy_type` = '';

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics
    WHERE table_schema = DATABASE() AND table_name = 'table_maintenance_action' AND index_name = 'uk_tma_table_type_finished'),
    'SELECT 1',
    'CREATE UNIQUE INDEX `uk_tma_table_type_finished` ON `table_maintenance_action` (`table_id`, `policy_type`, `finished_at`)');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- Record the result of each maintenance action, separate from the result of its job.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'table_maintenance_action' AND column_name = 'status'),
    'SELECT 1',
    'ALTER TABLE `table_maintenance_action` ADD COLUMN `status` VARCHAR(64) NULL COMMENT ''maintenance result, SUCCEEDED, FAILED or SKIPPED, NULL if not reported'' AFTER `finished_at`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'table_maintenance_action' AND column_name = 'error'),
    'SELECT 1',
    'ALTER TABLE `table_maintenance_action` ADD COLUMN `error` VARCHAR(2048) NULL COMMENT ''truncated one-line failure reason, NULL unless status is FAILED'' AFTER `status`');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
