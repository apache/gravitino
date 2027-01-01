--
-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"). You may not use this file except in compliance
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

-- Note: Database and schema creation is not included in this script. Please create the database and
-- schema before running this script. for example in psql:
-- CREATE DATABASE example_db;
-- \c example_db
-- CREATE SCHEMA example_schema;
-- set search_path to example_schema;

CREATE TABLE IF NOT EXISTS metalake_meta (
    metalake_id BIGINT NOT NULL,
    metalake_name VARCHAR(128) NOT NULL,
    metalake_comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (metalake_id),
    UNIQUE (metalake_name, deleted_at)
);
COMMENT ON TABLE metalake_meta IS 'metalake metadata';

COMMENT ON COLUMN metalake_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN metalake_meta.metalake_name IS 'metalake name';
COMMENT ON COLUMN metalake_meta.metalake_comment IS 'metalake comment';
COMMENT ON COLUMN metalake_meta.properties IS 'metalake properties';
COMMENT ON COLUMN metalake_meta.audit_info IS 'metalake audit info';
COMMENT ON COLUMN metalake_meta.schema_version IS 'metalake schema version info';
COMMENT ON COLUMN metalake_meta.current_version IS 'metalake current version';
COMMENT ON COLUMN metalake_meta.last_version IS 'metalake last version';
COMMENT ON COLUMN metalake_meta.deleted_at IS 'metalake deleted at';


CREATE TABLE IF NOT EXISTS catalog_meta (
    catalog_id BIGINT NOT NULL,
    catalog_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    type VARCHAR(64) NOT NULL,
    provider VARCHAR(64) NOT NULL,
    catalog_comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (catalog_id),
    UNIQUE (metalake_id, catalog_name, deleted_at)
);

COMMENT ON TABLE catalog_meta IS 'catalog metadata';

COMMENT ON COLUMN catalog_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN catalog_meta.catalog_name IS 'catalog name';
COMMENT ON COLUMN catalog_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN catalog_meta.type IS 'catalog type';
COMMENT ON COLUMN catalog_meta.provider IS 'catalog provider';
COMMENT ON COLUMN catalog_meta.catalog_comment IS 'catalog comment';
COMMENT ON COLUMN catalog_meta.properties IS 'catalog properties';
COMMENT ON COLUMN catalog_meta.audit_info IS 'catalog audit info';
COMMENT ON COLUMN catalog_meta.current_version IS 'catalog current version';
COMMENT ON COLUMN catalog_meta.last_version IS 'catalog last version';
COMMENT ON COLUMN catalog_meta.deleted_at IS 'catalog deleted at';


CREATE TABLE IF NOT EXISTS schema_meta (
    schema_id BIGINT NOT NULL,
    schema_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (schema_id, deleted_at),
    UNIQUE (catalog_id, schema_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS schema_meta_idx_metalake_id ON schema_meta (metalake_id);
COMMENT ON TABLE schema_meta IS 'schema metadata';

COMMENT ON COLUMN schema_meta.schema_id IS 'schema id';
COMMENT ON COLUMN schema_meta.schema_name IS 'schema name';
COMMENT ON COLUMN schema_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN schema_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN schema_meta.schema_comment IS 'schema comment';
COMMENT ON COLUMN schema_meta.properties IS 'schema properties';
COMMENT ON COLUMN schema_meta.audit_info IS 'schema audit info';
COMMENT ON COLUMN schema_meta.current_version IS 'schema current version';
COMMENT ON COLUMN schema_meta.last_version IS 'schema last version';
COMMENT ON COLUMN schema_meta.deleted_at IS 'schema deleted at';


CREATE TABLE IF NOT EXISTS table_meta (
    table_id BIGINT NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (table_id, deleted_at),
    UNIQUE (schema_id, table_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS table_meta_idx_metalake_id ON table_meta (metalake_id);
CREATE INDEX IF NOT EXISTS table_meta_idx_catalog_id ON table_meta (catalog_id);
COMMENT ON TABLE table_meta IS 'table metadata';

COMMENT ON COLUMN table_meta.table_id IS 'table id';
COMMENT ON COLUMN table_meta.table_name IS 'table name';
COMMENT ON COLUMN table_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN table_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN table_meta.schema_id IS 'schema id';
COMMENT ON COLUMN table_meta.audit_info IS 'table audit info';
COMMENT ON COLUMN table_meta.current_version IS 'table current version';
COMMENT ON COLUMN table_meta.last_version IS 'table last version';
COMMENT ON COLUMN table_meta.deleted_at IS 'table deleted at';

CREATE TABLE IF NOT EXISTS table_column_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    table_id BIGINT NOT NULL,
    table_version INT NOT NULL,
    column_id BIGINT NOT NULL,
    column_name VARCHAR(300) NOT NULL,
    column_position INT NOT NULL,
    column_type TEXT NOT NULL,
    column_comment VARCHAR(4096) DEFAULT '',
    column_nullable SMALLINT NOT NULL DEFAULT 1,
    column_auto_increment SMALLINT NOT NULL DEFAULT 0,
    column_default_value TEXT DEFAULT NULL,
    column_op_type SMALLINT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    audit_info TEXT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE (table_id, table_version, column_id, deleted_at)
);
CREATE INDEX IF NOT EXISTS table_column_version_info_idx_mid ON table_column_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS idx_column_id_live_version ON table_column_version_info (column_id, table_id, table_version) WHERE deleted_at = 0;
CREATE INDEX IF NOT EXISTS table_column_version_info_idx_cid ON table_column_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS table_column_version_info_idx_sid ON table_column_version_info (schema_id);
COMMENT ON TABLE table_column_version_info IS 'table column version information';

COMMENT ON COLUMN table_column_version_info.id IS 'auto increment id';
COMMENT ON COLUMN table_column_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN table_column_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN table_column_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN table_column_version_info.table_id IS 'table id';
COMMENT ON COLUMN table_column_version_info.table_version IS 'table version';
COMMENT ON COLUMN table_column_version_info.column_id IS 'column id';
COMMENT ON COLUMN table_column_version_info.column_name IS 'column name';
COMMENT ON COLUMN table_column_version_info.column_position IS 'column position, starting from 0';
COMMENT ON COLUMN table_column_version_info.column_type IS 'column type';
COMMENT ON COLUMN table_column_version_info.column_comment IS 'column comment';
COMMENT ON COLUMN table_column_version_info.column_nullable IS 'column nullable, 0 is not nullable, 1 is nullable';
COMMENT ON COLUMN table_column_version_info.column_auto_increment IS 'column auto increment, 0 is not auto increment, 1 is auto increment';
COMMENT ON COLUMN table_column_version_info.column_default_value IS 'column default value';
COMMENT ON COLUMN table_column_version_info.column_op_type IS 'column operation type, 1 is create, 2 is update, 3 is delete';
COMMENT ON COLUMN table_column_version_info.deleted_at IS 'column deleted at';
COMMENT ON COLUMN table_column_version_info.audit_info IS 'column audit info';


CREATE TABLE IF NOT EXISTS fileset_meta (
    fileset_id BIGINT NOT NULL,
    fileset_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    type VARCHAR(64) NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    occ_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (fileset_id),
    UNIQUE (schema_id, fileset_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS fileset_meta_idx_metalake_id ON fileset_meta (metalake_id);
CREATE INDEX IF NOT EXISTS fileset_meta_idx_catalog_id ON fileset_meta (catalog_id);
COMMENT ON TABLE fileset_meta IS 'fileset metadata';

COMMENT ON COLUMN fileset_meta.fileset_id IS 'fileset id';
COMMENT ON COLUMN fileset_meta.fileset_name IS 'fileset name';
COMMENT ON COLUMN fileset_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN fileset_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN fileset_meta.schema_id IS 'schema id';
COMMENT ON COLUMN fileset_meta.type IS 'fileset type';
COMMENT ON COLUMN fileset_meta.audit_info IS 'fileset audit info';
COMMENT ON COLUMN fileset_meta.current_version IS 'fileset current version';
COMMENT ON COLUMN fileset_meta.last_version IS 'fileset last version';
COMMENT ON COLUMN fileset_meta.occ_version IS 'fileset optimistic concurrency version';
COMMENT ON COLUMN fileset_meta.deleted_at IS 'fileset deleted at';


CREATE TABLE IF NOT EXISTS fileset_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    fileset_id BIGINT NOT NULL,
    version INT NOT NULL,
    fileset_comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    storage_location_name VARCHAR(256) NOT NULL DEFAULT 'default',
    storage_location TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (fileset_id, version, storage_location_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS fileset_version_info_idx_metalake_id ON fileset_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS fileset_version_info_idx_idx_catalog_id ON fileset_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS fileset_version_info_idx_idx_schema_id ON fileset_version_info (schema_id);
COMMENT ON TABLE fileset_version_info IS 'fileset version information';

COMMENT ON COLUMN fileset_version_info.id IS 'auto increment id';
COMMENT ON COLUMN fileset_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN fileset_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN fileset_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN fileset_version_info.fileset_id IS 'fileset id';
COMMENT ON COLUMN fileset_version_info.version IS 'fileset info version';
COMMENT ON COLUMN fileset_version_info.fileset_comment IS 'fileset comment';
COMMENT ON COLUMN fileset_version_info.properties IS 'fileset properties';
COMMENT ON COLUMN fileset_version_info.storage_location_name IS 'fileset storage location name';
COMMENT ON COLUMN fileset_version_info.storage_location IS 'fileset storage location';
COMMENT ON COLUMN fileset_version_info.deleted_at IS 'fileset deleted at';


CREATE TABLE IF NOT EXISTS topic_meta (
    topic_id BIGINT NOT NULL,
    topic_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (topic_id, deleted_at),
    UNIQUE (schema_id, topic_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS topic_meta_idx_metalake_id ON topic_meta (metalake_id);
CREATE INDEX IF NOT EXISTS topic_meta_idx_catalog_id ON topic_meta (catalog_id);
COMMENT ON TABLE topic_meta IS 'topic metadata';

COMMENT ON COLUMN topic_meta.topic_id IS 'topic id';
COMMENT ON COLUMN topic_meta.topic_name IS 'topic name';
COMMENT ON COLUMN topic_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN topic_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN topic_meta.schema_id IS 'schema id';
COMMENT ON COLUMN topic_meta.comment IS 'topic comment';
COMMENT ON COLUMN topic_meta.properties IS 'topic properties';
COMMENT ON COLUMN topic_meta.audit_info IS 'topic audit info';
COMMENT ON COLUMN topic_meta.current_version IS 'topic current version';
COMMENT ON COLUMN topic_meta.last_version IS 'topic last version';
COMMENT ON COLUMN topic_meta.deleted_at IS 'topic deleted at';


CREATE TABLE IF NOT EXISTS user_meta (
    user_id BIGINT NOT NULL,
    user_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id),
    UNIQUE (metalake_id, user_name, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_user_meta_live ON user_meta (metalake_id) WHERE deleted_at = 0;
COMMENT ON TABLE user_meta IS 'user metadata';

COMMENT ON COLUMN user_meta.user_id IS 'user id';
COMMENT ON COLUMN user_meta.user_name IS 'username';
COMMENT ON COLUMN user_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN user_meta.audit_info IS 'user audit info';
COMMENT ON COLUMN user_meta.current_version IS 'user current version';
COMMENT ON COLUMN user_meta.last_version IS 'user last version';
COMMENT ON COLUMN user_meta.deleted_at IS 'user deleted at';
COMMENT ON COLUMN user_meta.updated_at IS 'updated at';

CREATE TABLE IF NOT EXISTS role_meta (
    role_id BIGINT NOT NULL,
    role_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    properties TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (role_id),
    UNIQUE (metalake_id, role_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_role_meta_live ON role_meta (metalake_id) WHERE deleted_at = 0;
COMMENT ON TABLE role_meta IS 'role metadata';

COMMENT ON COLUMN role_meta.role_id IS 'role id';
COMMENT ON COLUMN role_meta.role_name IS 'role name';
COMMENT ON COLUMN role_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN role_meta.properties IS 'role properties';
COMMENT ON COLUMN role_meta.audit_info IS 'role audit info';
COMMENT ON COLUMN role_meta.current_version IS 'role current version';
COMMENT ON COLUMN role_meta.last_version IS 'role last version';
COMMENT ON COLUMN role_meta.deleted_at IS 'role deleted at';
COMMENT ON COLUMN role_meta.updated_at IS 'updated at';


CREATE TABLE IF NOT EXISTS role_meta_securable_object (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    role_id BIGINT NOT NULL,
    metadata_object_id BIGINT NOT NULL,
    type  VARCHAR(128) NOT NULL,
    privilege_names VARCHAR(81920) NOT NULL,
    privilege_conditions VARCHAR(81920) NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS role_meta_securable_object_idx_role_id ON role_meta_securable_object (role_id);
CREATE INDEX IF NOT EXISTS idx_role_meta_securable_object_live ON role_meta_securable_object (metadata_object_id, type) WHERE deleted_at = 0;
COMMENT ON TABLE role_meta_securable_object IS 'role to securable object relation metadata';

COMMENT ON COLUMN role_meta_securable_object.id IS 'auto increment id';
COMMENT ON COLUMN role_meta_securable_object.role_id IS 'role id';
COMMENT ON COLUMN role_meta_securable_object.metadata_object_id IS 'The entity id of securable object';
COMMENT ON COLUMN role_meta_securable_object.type IS 'securable object type';
COMMENT ON COLUMN role_meta_securable_object.privilege_names IS 'securable object privilege names';
COMMENT ON COLUMN role_meta_securable_object.privilege_conditions IS 'securable object privilege conditions';
COMMENT ON COLUMN role_meta_securable_object.current_version IS 'securable object current version';
COMMENT ON COLUMN role_meta_securable_object.last_version IS 'securable object last version';
COMMENT ON COLUMN role_meta_securable_object.deleted_at IS 'securable object deleted at';


CREATE TABLE IF NOT EXISTS user_role_rel (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    user_id BIGINT NOT NULL,
    role_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (user_id, role_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS user_role_rel_idx_user_id ON user_role_rel (user_id);
CREATE INDEX IF NOT EXISTS user_role_rel_idx_role_id ON user_role_rel (role_id);
CREATE INDEX IF NOT EXISTS idx_user_role_rel_live ON user_role_rel (role_id) WHERE deleted_at = 0;
COMMENT ON TABLE user_role_rel IS 'user role relation metadata';

COMMENT ON COLUMN user_role_rel.id IS 'auto increment id';
COMMENT ON COLUMN user_role_rel.user_id IS 'user id';
COMMENT ON COLUMN user_role_rel.role_id IS 'role id';
COMMENT ON COLUMN user_role_rel.audit_info IS 'relation audit info';
COMMENT ON COLUMN user_role_rel.current_version IS 'relation current version';
COMMENT ON COLUMN user_role_rel.last_version IS 'relation last version';
COMMENT ON COLUMN user_role_rel.deleted_at IS 'relation deleted at';


CREATE TABLE IF NOT EXISTS group_meta (
    group_id BIGINT NOT NULL,
    group_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id),
    UNIQUE (metalake_id, group_name, deleted_at)
);
COMMENT ON TABLE group_meta IS 'group metadata';

COMMENT ON COLUMN group_meta.group_id IS 'group id';
COMMENT ON COLUMN group_meta.group_name IS 'group name';
COMMENT ON COLUMN group_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN group_meta.audit_info IS 'group audit info';
COMMENT ON COLUMN group_meta.current_version IS 'group current version';
COMMENT ON COLUMN group_meta.last_version IS 'group last version';
COMMENT ON COLUMN group_meta.deleted_at IS 'group deleted at';
COMMENT ON COLUMN group_meta.updated_at IS 'updated at';


CREATE TABLE IF NOT EXISTS group_role_rel (
    id BIGSERIAL NOT NULL,
    group_id BIGINT NOT NULL,
    role_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (group_id, role_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS group_role_rel_idx_group_id ON group_role_rel (group_id);
CREATE INDEX IF NOT EXISTS group_role_rel_idx_role_id ON group_role_rel (role_id);
COMMENT ON TABLE group_role_rel IS 'relation between group and role';
COMMENT ON COLUMN group_role_rel.id IS 'auto increment id';
COMMENT ON COLUMN group_role_rel.group_id IS 'group id';
COMMENT ON COLUMN group_role_rel.role_id IS 'role id';
COMMENT ON COLUMN group_role_rel.audit_info IS 'relation audit info';
COMMENT ON COLUMN group_role_rel.current_version IS 'relation current version';
COMMENT ON COLUMN group_role_rel.last_version IS 'relation last version';
COMMENT ON COLUMN group_role_rel.deleted_at IS 'relation deleted at';

CREATE TABLE IF NOT EXISTS idp_user_meta (
    user_id BIGINT NOT NULL,
    user_name VARCHAR(128) NOT NULL,
    password_hash VARCHAR(1024) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id),
    UNIQUE (user_name, deleted_at)
);
COMMENT ON TABLE idp_user_meta IS 'local IdP user metadata';

COMMENT ON COLUMN idp_user_meta.user_id IS 'idp user id';
COMMENT ON COLUMN idp_user_meta.user_name IS 'idp username';
COMMENT ON COLUMN idp_user_meta.password_hash IS 'idp user password hash';
COMMENT ON COLUMN idp_user_meta.enabled IS 'whether the user is enabled, 0 is disabled, 1 is enabled';
COMMENT ON COLUMN idp_user_meta.audit_info IS 'idp user audit info';
COMMENT ON COLUMN idp_user_meta.current_version IS 'idp user current version';
COMMENT ON COLUMN idp_user_meta.last_version IS 'idp user last version';
COMMENT ON COLUMN idp_user_meta.deleted_at IS 'idp user deleted at';

CREATE TABLE IF NOT EXISTS idp_group_meta (
    group_id BIGINT NOT NULL,
    group_name VARCHAR(128) NOT NULL,
    group_comment VARCHAR(1024) DEFAULT '',
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id),
    UNIQUE (group_name, deleted_at)
);
COMMENT ON TABLE idp_group_meta IS 'local IdP group metadata';

COMMENT ON COLUMN idp_group_meta.group_id IS 'idp group id';
COMMENT ON COLUMN idp_group_meta.group_name IS 'idp group name';
COMMENT ON COLUMN idp_group_meta.group_comment IS 'idp group comment';
COMMENT ON COLUMN idp_group_meta.audit_info IS 'idp group audit info';
COMMENT ON COLUMN idp_group_meta.current_version IS 'idp group current version';
COMMENT ON COLUMN idp_group_meta.last_version IS 'idp group last version';
COMMENT ON COLUMN idp_group_meta.deleted_at IS 'idp group deleted at';

CREATE TABLE IF NOT EXISTS idp_user_group_rel (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    user_id BIGINT NOT NULL,
    group_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    CONSTRAINT uk_iuig_del UNIQUE (user_id, group_id, deleted_at)
);
CREATE INDEX IF NOT EXISTS idp_user_group_rel_idx_iuig_uid ON idp_user_group_rel (user_id);
CREATE INDEX IF NOT EXISTS idp_user_group_rel_idx_iuig_gid ON idp_user_group_rel (group_id);
COMMENT ON TABLE idp_user_group_rel IS 'local IdP user group relation';

COMMENT ON COLUMN idp_user_group_rel.id IS 'auto increment id';
COMMENT ON COLUMN idp_user_group_rel.user_id IS 'idp user id';
COMMENT ON COLUMN idp_user_group_rel.group_id IS 'idp group id';
COMMENT ON COLUMN idp_user_group_rel.audit_info IS 'idp user group relation audit info';
COMMENT ON COLUMN idp_user_group_rel.current_version IS 'idp relation current version';
COMMENT ON COLUMN idp_user_group_rel.last_version IS 'idp relation last version';
COMMENT ON COLUMN idp_user_group_rel.deleted_at IS 'idp relation deleted at';

CREATE TABLE IF NOT EXISTS tag_meta (
    tag_id BIGINT NOT NULL,
    tag_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    tag_comment VARCHAR(256) DEFAULT '',
    properties TEXT DEFAULT NULL,
    allowed_values TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (tag_id),
    UNIQUE (metalake_id, tag_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_tag_meta_live ON tag_meta (metalake_id) WHERE deleted_at = 0;
COMMENT ON TABLE tag_meta IS 'tag metadata';

COMMENT ON COLUMN tag_meta.tag_id IS 'tag id';
COMMENT ON COLUMN tag_meta.tag_name IS 'tag name';
COMMENT ON COLUMN tag_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN tag_meta.tag_comment IS 'tag comment';
COMMENT ON COLUMN tag_meta.properties IS 'tag properties';
COMMENT ON COLUMN tag_meta.allowed_values IS 'tag allowed values as a JSON string array, NULL allows any value, [] allows no value';
COMMENT ON COLUMN tag_meta.audit_info IS 'tag audit info';


CREATE TABLE IF NOT EXISTS tag_relation_meta (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY,
    tag_id BIGINT NOT NULL,
    metadata_object_id BIGINT NOT NULL,
    metadata_object_type VARCHAR(64) NOT NULL,
    tag_value VARCHAR(256) NOT NULL DEFAULT '',
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    CONSTRAINT uk_ti_mi_mo_tv_del UNIQUE (tag_id, metadata_object_id, metadata_object_type, tag_value, deleted_at)
);

CREATE INDEX IF NOT EXISTS tag_relation_meta_idx_tag_id ON tag_relation_meta (tag_id);
CREATE INDEX IF NOT EXISTS tag_relation_meta_idx_metadata_object_id ON tag_relation_meta (metadata_object_id);
CREATE INDEX IF NOT EXISTS tag_relation_meta_idx_tag_id_value ON tag_relation_meta (tag_id, tag_value);
CREATE INDEX IF NOT EXISTS idx_tag_relation_meta_live ON tag_relation_meta (metadata_object_id, metadata_object_type) WHERE deleted_at = 0;
COMMENT ON TABLE tag_relation_meta IS 'tag metadata object relation';
COMMENT ON COLUMN tag_relation_meta.id IS 'auto increment id';
COMMENT ON COLUMN tag_relation_meta.tag_id IS 'tag id';
COMMENT ON COLUMN tag_relation_meta.metadata_object_id IS 'metadata object id';
COMMENT ON COLUMN tag_relation_meta.metadata_object_type IS 'metadata object type';
COMMENT ON COLUMN tag_relation_meta.tag_value IS 'tag assignment value, empty string means no value';
COMMENT ON COLUMN tag_relation_meta.audit_info IS 'tag relation audit info';
COMMENT ON COLUMN tag_relation_meta.current_version IS 'tag relation current version';
COMMENT ON COLUMN tag_relation_meta.last_version IS 'tag relation last version';
COMMENT ON COLUMN tag_relation_meta.deleted_at IS 'tag relation deleted at';

CREATE TABLE IF NOT EXISTS owner_meta (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    owner_id BIGINT NOT NULL,
    owner_type VARCHAR(64) NOT NULL,
    metadata_object_id BIGINT NOT NULL,
    metadata_object_type VARCHAR(64) NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    updated_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (owner_id, metadata_object_id, metadata_object_type, deleted_at)
);

CREATE INDEX IF NOT EXISTS owner_meta_idx_owner_id ON owner_meta (owner_id);
CREATE INDEX IF NOT EXISTS owner_meta_idx_metadata_object_id ON owner_meta (metadata_object_id);
CREATE INDEX IF NOT EXISTS idx_owner_meta_metalake ON owner_meta (metalake_id, deleted_at);
CREATE INDEX IF NOT EXISTS idx_user_meta_name_del_upd
    ON user_meta (metalake_id, user_name, deleted_at, updated_at);
CREATE INDEX IF NOT EXISTS idx_owner_meta_del_upd_obj
    ON owner_meta (deleted_at, updated_at, metadata_object_id);
CREATE INDEX IF NOT EXISTS idx_group_meta_name_del_upd
    ON group_meta (metalake_id, group_name, deleted_at, updated_at);

COMMENT ON TABLE owner_meta IS 'owner relation';
COMMENT ON COLUMN owner_meta.id IS 'auto increment id';
COMMENT ON COLUMN owner_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN owner_meta.owner_id IS 'owner id';
COMMENT ON COLUMN owner_meta.owner_type IS 'owner type';
COMMENT ON COLUMN owner_meta.metadata_object_id IS 'metadata object id';
COMMENT ON COLUMN owner_meta.metadata_object_type IS 'metadata object type';
COMMENT ON COLUMN owner_meta.audit_info IS 'owner relation audit info';
COMMENT ON COLUMN owner_meta.current_version IS 'owner relation current version';
COMMENT ON COLUMN owner_meta.last_version IS 'owner relation last version';
COMMENT ON COLUMN owner_meta.deleted_at IS 'owner relation deleted at';
COMMENT ON COLUMN owner_meta.updated_at IS 'updated at';


CREATE TABLE IF NOT EXISTS model_meta (
    model_id BIGINT NOT NULL,
    model_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    model_comment VARCHAR(65535) DEFAULT NULL,
    model_properties TEXT DEFAULT NULL,
    model_latest_version INT NOT NULL DEFAULT 0,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (model_id),
    UNIQUE (schema_id, model_name, deleted_at)
);
COMMENT ON COLUMN model_meta.current_version IS 'model current version';
COMMENT ON COLUMN model_meta.last_version IS 'model last allocated version';

CREATE INDEX IF NOT EXISTS model_meta_idx_metalake_id ON model_meta (metalake_id);
CREATE INDEX IF NOT EXISTS model_meta_idx_catalog_id ON model_meta (catalog_id);
COMMENT ON TABLE model_meta IS 'model metadata';

COMMENT ON COLUMN model_meta.model_id IS 'model id';
COMMENT ON COLUMN model_meta.model_name IS 'model name';
COMMENT ON COLUMN model_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN model_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN model_meta.schema_id IS 'schema id';
COMMENT ON COLUMN model_meta.model_comment IS 'model comment';
COMMENT ON COLUMN model_meta.model_properties IS 'model properties';
COMMENT ON COLUMN model_meta.model_latest_version IS 'model max version';
COMMENT ON COLUMN model_meta.audit_info IS 'model audit info';
COMMENT ON COLUMN model_meta.deleted_at IS 'model deleted at';


CREATE TABLE IF NOT EXISTS model_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    model_id BIGINT NOT NULL,
    version INT NOT NULL,
    model_version_comment VARCHAR(65535) DEFAULT NULL,
    model_version_properties TEXT DEFAULT NULL,
    model_version_uri_name VARCHAR(256) NOT NULL,
    model_version_uri TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (model_id, version, model_version_uri_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS model_version_info_idx_metalake_id ON model_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS model_version_info_idx_catalog_id ON model_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS model_version_info_idx_schema_id ON model_version_info (schema_id);
COMMENT ON TABLE model_version_info IS 'model version information';

COMMENT ON COLUMN model_version_info.id IS 'auto increment id';
COMMENT ON COLUMN model_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN model_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN model_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN model_version_info.model_id IS 'model id';
COMMENT ON COLUMN model_version_info.version IS 'model version';
COMMENT ON COLUMN model_version_info.model_version_comment IS 'model version comment';
COMMENT ON COLUMN model_version_info.model_version_properties IS 'model version properties';
COMMENT ON COLUMN model_version_info.model_version_uri_name IS 'model version uri name';
COMMENT ON COLUMN model_version_info.model_version_uri IS 'model storage uri';
COMMENT ON COLUMN model_version_info.audit_info IS 'model version audit info';
COMMENT ON COLUMN model_version_info.deleted_at IS 'model version deleted at';


CREATE TABLE IF NOT EXISTS model_version_alias_rel (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    model_id BIGINT NOT NULL,
    model_version INT NOT NULL,
    model_version_alias VARCHAR(128) NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (model_id, model_version_alias, deleted_at)
);

CREATE INDEX IF NOT EXISTS model_version_alias_rel_idx_model_version_alias on model_version_alias_rel (model_version_alias);
COMMENT ON TABLE model_version_alias_rel IS 'model version alias relation';

COMMENT ON COLUMN model_version_alias_rel.id IS 'auto increment id';
COMMENT ON COLUMN model_version_alias_rel.model_id IS 'model id';
COMMENT ON COLUMN model_version_alias_rel.model_version IS 'model version';
COMMENT ON COLUMN model_version_alias_rel.model_version_alias IS 'model version alias';
COMMENT ON COLUMN model_version_alias_rel.deleted_at IS 'model version alias deleted at';


CREATE TABLE IF NOT EXISTS policy_meta (
    policy_id BIGINT NOT NULL,
    policy_name VARCHAR(128) NOT NULL,
    policy_type VARCHAR(64) NOT NULL,
    metalake_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    occ_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (policy_id),
    UNIQUE (metalake_id, policy_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS idx_policy_meta_live ON policy_meta (metalake_id) WHERE deleted_at = 0;
COMMENT ON TABLE policy_meta IS 'policy metadata';
COMMENT ON COLUMN policy_meta.policy_id IS 'policy id';
COMMENT ON COLUMN policy_meta.policy_name IS 'policy name';
COMMENT ON COLUMN policy_meta.policy_type IS 'policy type';
COMMENT ON COLUMN policy_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN policy_meta.audit_info IS 'policy audit info';
COMMENT ON COLUMN policy_meta.current_version IS 'policy current version';
COMMENT ON COLUMN policy_meta.last_version IS 'policy last version';
COMMENT ON COLUMN policy_meta.occ_version IS 'policy optimistic concurrency version';
COMMENT ON COLUMN policy_meta.deleted_at IS 'policy deleted at';


CREATE TABLE IF NOT EXISTS policy_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    policy_id BIGINT NOT NULL,
    version INT NOT NULL,
    policy_comment TEXT DEFAULT NULL,
    enabled BOOLEAN DEFAULT TRUE,
    content TEXT DEFAULT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (policy_id, version, deleted_at)
);

CREATE INDEX IF NOT EXISTS policy_version_info_idx_metalake_id ON policy_version_info (metalake_id);
COMMENT ON TABLE policy_version_info IS 'policy version info';
COMMENT ON COLUMN policy_version_info.id IS 'auto increment id';
COMMENT ON COLUMN policy_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN policy_version_info.policy_id IS 'policy id';
COMMENT ON COLUMN policy_version_info.version IS 'policy info version';
COMMENT ON COLUMN policy_version_info.policy_comment IS 'policy info comment';
COMMENT ON COLUMN policy_version_info.enabled IS 'whether the policy is enabled, 0 is disabled, 1 is enabled';
COMMENT ON COLUMN policy_version_info.content IS 'policy content';
COMMENT ON COLUMN policy_version_info.deleted_at IS 'policy deleted at';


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
CREATE INDEX IF NOT EXISTS idx_policy_tag_relation_meta_live ON policy_tag_relation_meta (tag_id) WHERE deleted_at = 0;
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

CREATE TABLE IF NOT EXISTS statistic_meta (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    statistic_id BIGINT NOT NULL,
    statistic_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    statistic_value TEXT NOT NULL,
    metadata_object_id BIGINT NOT NULL,
    metadata_object_type VARCHAR(64) NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (statistic_id),
    UNIQUE (statistic_name, metadata_object_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS statistic_meta_idx_stid ON statistic_meta (statistic_id);
CREATE INDEX IF NOT EXISTS statistic_meta_idx_moid ON statistic_meta (metadata_object_id);
COMMENT ON TABLE statistic_meta IS 'statistic metadata';
COMMENT ON COLUMN statistic_meta.id IS 'auto increment id';
COMMENT ON COLUMN statistic_meta.statistic_id IS 'statistic id';
COMMENT ON COLUMN statistic_meta.statistic_name IS 'statistic name';
COMMENT ON COLUMN statistic_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN statistic_meta.statistic_value IS 'statistic value';
COMMENT ON COLUMN statistic_meta.metadata_object_id IS 'metadata object id';
COMMENT ON COLUMN statistic_meta.metadata_object_type IS 'metadata object type';
COMMENT ON COLUMN statistic_meta.audit_info IS 'statistic audit info';
COMMENT ON COLUMN statistic_meta.current_version IS 'statistic current version';
COMMENT ON COLUMN statistic_meta.last_version IS 'statistic last version';
COMMENT ON COLUMN statistic_meta.deleted_at IS 'statistic deleted at';

CREATE TABLE IF NOT EXISTS job_template_meta (
    job_template_id BIGINT NOT NULL,
    job_template_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    job_template_comment TEXT DEFAULT NULL,
    job_template_content TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (job_template_id),
    UNIQUE (metalake_id, job_template_name, deleted_at)
);

COMMENT ON TABLE job_template_meta IS 'job template metadata';
COMMENT ON COLUMN job_template_meta.job_template_id IS 'job template id';
COMMENT ON COLUMN job_template_meta.job_template_name IS 'job template name';
COMMENT ON COLUMN job_template_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN job_template_meta.job_template_comment IS 'job template comment';
COMMENT ON COLUMN job_template_meta.job_template_content IS 'job template content';
COMMENT ON COLUMN job_template_meta.audit_info IS 'job template audit info';
COMMENT ON COLUMN job_template_meta.current_version IS 'job template current version';
COMMENT ON COLUMN job_template_meta.last_version IS 'job template last version';
COMMENT ON COLUMN job_template_meta.deleted_at IS 'job template deleted at';


CREATE TABLE IF NOT EXISTS job_run_meta (
    job_run_id BIGINT NOT NULL,
    job_template_id BIGINT NOT NULL,
    metalake_id BIGINT NOT NULL,
    job_execution_id VARCHAR(256) NOT NULL,
    job_run_status VARCHAR(64) NOT NULL,
    job_started_at BIGINT NOT NULL DEFAULT 0,
    job_finished_at BIGINT NOT NULL DEFAULT 0,
    runtime_job_template TEXT DEFAULT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (job_run_id),
    UNIQUE (metalake_id, job_execution_id, deleted_at)
);

CREATE INDEX IF NOT EXISTS job_run_meta_idx_job_template_id ON job_run_meta (job_template_id);
CREATE INDEX IF NOT EXISTS job_run_meta_idx_job_execution_id ON job_run_meta (job_execution_id);
COMMENT ON TABLE job_run_meta IS 'job run metadata';
COMMENT ON COLUMN job_run_meta.job_run_id IS 'job run id';
COMMENT ON COLUMN job_run_meta.job_template_id IS 'job template id';
COMMENT ON COLUMN job_run_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN job_run_meta.job_execution_id IS 'job execution id';
COMMENT ON COLUMN job_run_meta.job_run_status IS 'job run status';
COMMENT ON COLUMN job_run_meta.job_started_at IS 'job run started at';
COMMENT ON COLUMN job_run_meta.job_finished_at IS 'job run finished at';
COMMENT ON COLUMN job_run_meta.runtime_job_template IS 'job run runtime job template';
COMMENT ON COLUMN job_run_meta.audit_info IS 'job run audit info';
COMMENT ON COLUMN job_run_meta.current_version IS 'job run current version';
COMMENT ON COLUMN job_run_meta.last_version IS 'job run last version';
COMMENT ON COLUMN job_run_meta.deleted_at IS 'job run deleted at';

CREATE TABLE IF NOT EXISTS table_version_info (
    table_id        BIGINT NOT NULL,
    format          VARCHAR(64),
    properties      TEXT,
    partitioning  TEXT,
    distribution TEXT,
    sort_orders TEXT,
    indexes      TEXT,
    "comment"   TEXT,
    version BIGINT,
    deleted_at      BIGINT DEFAULT 0,
    UNIQUE (table_id, version, deleted_at)
);
COMMENT ON TABLE table_version_info                  IS 'table detail information including format, location, properties, partition, distribution, sort order, index and so on';
COMMENT ON COLUMN table_version_info.table_id        IS 'table id';
COMMENT ON COLUMN table_version_info.format          IS 'table format, such as Lance, Iceberg and so on, it will be null if it is not a lakehouse table';
COMMENT ON COLUMN table_version_info.properties      IS 'table properties';
COMMENT ON COLUMN table_version_info.partitioning      IS 'table partition info';
COMMENT on COLUMN table_version_info.distribution    IS 'table distribution info';
COMMENT ON COLUMN table_version_info.sort_orders     IS 'table sort order info';
COMMENT ON COLUMN table_version_info.indexes         IS 'table index info';
COMMENT ON COLUMN table_version_info."comment"       IS 'table comment';
COMMENT ON COLUMN table_version_info.version IS 'table current version';
COMMENT ON COLUMN table_version_info.deleted_at      IS 'table deletion timestamp, 0 means not deleted';

CREATE TABLE IF NOT EXISTS function_meta (
    function_id BIGINT NOT NULL,
    function_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    function_type VARCHAR(64) NOT NULL,
    deterministic SMALLINT DEFAULT 1,
    function_current_version INT DEFAULT 1,
    function_latest_version INT DEFAULT 1,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (function_id),
    UNIQUE (schema_id, function_name, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_function_meta_metalake_id ON function_meta (metalake_id);
CREATE INDEX IF NOT EXISTS idx_function_meta_catalog_id ON function_meta (catalog_id);

COMMENT ON TABLE function_meta IS 'function metadata';
COMMENT ON COLUMN function_meta.function_id IS 'function id';
COMMENT ON COLUMN function_meta.function_name IS 'function name';
COMMENT ON COLUMN function_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN function_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN function_meta.schema_id IS 'schema id';
COMMENT ON COLUMN function_meta.function_type IS 'function type';
COMMENT ON COLUMN function_meta.deterministic IS 'whether the function result is deterministic';
COMMENT ON COLUMN function_meta.function_latest_version IS 'function latest version';
COMMENT ON COLUMN function_meta.audit_info IS 'function audit info';
COMMENT ON COLUMN function_meta.deleted_at IS 'function deleted at';

CREATE TABLE IF NOT EXISTS function_version_info (
    id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    function_id BIGINT NOT NULL,
    version INT NOT NULL,
    function_comment TEXT DEFAULT NULL,
    definitions TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (function_id, version, deleted_at)
);
CREATE INDEX IF NOT EXISTS idx_function_version_metalake_id ON function_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS idx_function_version_catalog_id ON function_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS idx_function_version_schema_id ON function_version_info (schema_id);

COMMENT ON TABLE function_version_info IS 'function version info';
COMMENT ON COLUMN function_version_info.id IS 'auto increment id';
COMMENT ON COLUMN function_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN function_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN function_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN function_version_info.function_id IS 'function id';
COMMENT ON COLUMN function_version_info.version IS 'function version';
COMMENT ON COLUMN function_version_info.function_comment IS 'function version comment';
COMMENT ON COLUMN function_version_info.definitions IS 'function definitions details';
COMMENT ON COLUMN function_version_info.audit_info IS 'function version audit info';
COMMENT ON COLUMN function_version_info.deleted_at IS 'function version deleted at';

CREATE TABLE IF NOT EXISTS view_meta (
    view_id BIGINT NOT NULL,
    view_name VARCHAR(128) NOT NULL,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    audit_info TEXT NOT NULL,
    current_version INT NOT NULL DEFAULT 1,
    last_version INT NOT NULL DEFAULT 1,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (view_id, deleted_at),
    UNIQUE (schema_id, view_name, deleted_at)
);

CREATE INDEX IF NOT EXISTS view_meta_idx_metalake_id ON view_meta (metalake_id);
CREATE INDEX IF NOT EXISTS view_meta_idx_catalog_id ON view_meta (catalog_id);
COMMENT ON TABLE view_meta IS 'view metadata';

COMMENT ON COLUMN view_meta.view_id IS 'view id';
COMMENT ON COLUMN view_meta.view_name IS 'view name';
COMMENT ON COLUMN view_meta.metalake_id IS 'metalake id';
COMMENT ON COLUMN view_meta.catalog_id IS 'catalog id';
COMMENT ON COLUMN view_meta.schema_id IS 'schema id';
COMMENT ON COLUMN view_meta.audit_info IS 'view audit info';
COMMENT ON COLUMN view_meta.current_version IS 'view current version';
COMMENT ON COLUMN view_meta.last_version IS 'view last version';
COMMENT ON COLUMN view_meta.deleted_at IS 'view deleted at';

CREATE TABLE IF NOT EXISTS view_version_info (
    id BIGINT GENERATED BY DEFAULT AS IDENTITY,
    metalake_id BIGINT NOT NULL,
    catalog_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL,
    view_id BIGINT NOT NULL,
    version INT NOT NULL,
    view_comment TEXT,
    columns TEXT NOT NULL,
    properties TEXT,
    default_catalog VARCHAR(128),
    default_schema VARCHAR(128),
    representations TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    deleted_at BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE (view_id, version, deleted_at)
);

CREATE INDEX IF NOT EXISTS view_version_info_idx_metalake_id ON view_version_info (metalake_id);
CREATE INDEX IF NOT EXISTS view_version_info_idx_catalog_id ON view_version_info (catalog_id);
CREATE INDEX IF NOT EXISTS view_version_info_idx_schema_id ON view_version_info (schema_id);
COMMENT ON TABLE view_version_info IS 'view version info';

COMMENT ON COLUMN view_version_info.id IS 'auto increment id';
COMMENT ON COLUMN view_version_info.metalake_id IS 'metalake id';
COMMENT ON COLUMN view_version_info.catalog_id IS 'catalog id';
COMMENT ON COLUMN view_version_info.schema_id IS 'schema id';
COMMENT ON COLUMN view_version_info.view_id IS 'view id';
COMMENT ON COLUMN view_version_info.version IS 'view version';
COMMENT ON COLUMN view_version_info.view_comment IS 'view version comment';
COMMENT ON COLUMN view_version_info.columns IS 'view columns snapshot (JSON)';
COMMENT ON COLUMN view_version_info.properties IS 'view properties (JSON)';
COMMENT ON COLUMN view_version_info.default_catalog IS 'default catalog for view SQL resolution';
COMMENT ON COLUMN view_version_info.default_schema IS 'default schema for view SQL resolution';
COMMENT ON COLUMN view_version_info.representations IS 'view representations (JSON array)';
COMMENT ON COLUMN view_version_info.audit_info IS 'view version audit info';
COMMENT ON COLUMN view_version_info.deleted_at IS 'view version deleted at';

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

-- This schema extends version 1.1.0 with partition statistics storage support
-- The partition_statistic_meta table stores partition-level statistics for tables

CREATE TABLE IF NOT EXISTS partition_statistic_meta (
    table_id BIGINT NOT NULL,
    partition_name VARCHAR(1024) NOT NULL,
    statistic_name VARCHAR(128) NOT NULL,
    statistic_value TEXT NOT NULL,
    audit_info TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (table_id, partition_name, statistic_name)
);

CREATE INDEX IF NOT EXISTS idx_table_partition ON partition_statistic_meta(table_id, partition_name);

COMMENT ON TABLE partition_statistic_meta IS 'partition statistics metadata';
COMMENT ON COLUMN partition_statistic_meta.table_id IS 'table id from table_meta';
COMMENT ON COLUMN partition_statistic_meta.partition_name IS 'partition name';
COMMENT ON COLUMN partition_statistic_meta.statistic_name IS 'statistic name';
COMMENT ON COLUMN partition_statistic_meta.statistic_value IS 'statistic value as JSON';
COMMENT ON COLUMN partition_statistic_meta.audit_info IS 'audit information as JSON';
COMMENT ON COLUMN partition_statistic_meta.created_at IS 'creation timestamp in milliseconds';
COMMENT ON COLUMN partition_statistic_meta.updated_at IS 'last update timestamp in milliseconds';

-- Optimizer metrics schema
CREATE TABLE IF NOT EXISTS table_metrics (
    id BIGSERIAL PRIMARY KEY,
    table_identifier VARCHAR(1024) NOT NULL,
    metric_name VARCHAR(1024) NOT NULL,
    table_partition VARCHAR(1024),
    metric_ts BIGINT NOT NULL,
    metric_value VARCHAR(1024) NOT NULL
);

CREATE TABLE IF NOT EXISTS job_metrics (
    id BIGSERIAL PRIMARY KEY,
    job_identifier VARCHAR(1024) NOT NULL,
    metric_name VARCHAR(1024) NOT NULL,
    metric_ts BIGINT NOT NULL,
    metric_value VARCHAR(1024) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_table_metrics_metric_ts ON table_metrics(metric_ts);
CREATE INDEX IF NOT EXISTS idx_job_metrics_metric_ts ON job_metrics(metric_ts);
CREATE INDEX IF NOT EXISTS idx_table_metrics_composite
  ON table_metrics(table_identifier, table_partition, metric_ts);
CREATE INDEX IF NOT EXISTS idx_job_metrics_identifier_metric_ts
  ON job_metrics(job_identifier, metric_ts);

COMMENT ON TABLE table_metrics IS 'optimizer table metrics';
COMMENT ON TABLE job_metrics IS 'optimizer job metrics';
COMMENT ON COLUMN table_metrics.id IS 'auto increment id';
COMMENT ON COLUMN table_metrics.table_identifier IS 'normalized table identifier';
COMMENT ON COLUMN table_metrics.metric_name IS 'metric name';
COMMENT ON COLUMN table_metrics.table_partition IS 'normalized partition identifier';
COMMENT ON COLUMN table_metrics.metric_ts IS 'metric timestamp in epoch seconds';
COMMENT ON COLUMN table_metrics.metric_value IS 'metric value payload';
COMMENT ON COLUMN job_metrics.id IS 'auto increment id';
COMMENT ON COLUMN job_metrics.job_identifier IS 'normalized job identifier';
COMMENT ON COLUMN job_metrics.metric_name IS 'metric name';
COMMENT ON COLUMN job_metrics.metric_ts IS 'metric timestamp in epoch seconds';
COMMENT ON COLUMN job_metrics.metric_value IS 'metric value payload';

CREATE TABLE IF NOT EXISTS entity_change_log (
    id BIGSERIAL PRIMARY KEY,
    metalake_name VARCHAR(128) NOT NULL,
    entity_type VARCHAR(32) NOT NULL,
    entity_full_name VARCHAR(512) NOT NULL,
    -- Operate type code: 1=ALTER, 2=DROP, 3=INSERT. Codes are stable and never re-used.
    operate_type SMALLINT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ecl_created_at ON entity_change_log(created_at);
COMMENT ON TABLE entity_change_log IS 'Append-only log of entity structural changes for targeted metadataIdCache invalidation';
COMMENT ON COLUMN entity_change_log.id IS 'auto increment id';
COMMENT ON COLUMN entity_change_log.metalake_name IS 'metalake name';
COMMENT ON COLUMN entity_change_log.entity_type IS 'METALAKE | CATALOG | SCHEMA | TABLE | FILESET | TOPIC | MODEL | VIEW';
COMMENT ON COLUMN entity_change_log.entity_full_name IS 'Encoded full name of the affected entity. For ALTER, stores the old name. For DROP, stores the entity name.';
COMMENT ON COLUMN entity_change_log.operate_type IS 'Operate type code: 1=ALTER, 2=DROP, 3=INSERT. Codes are stable and never re-used.';
COMMENT ON COLUMN entity_change_log.created_at IS 'timestamp of the change in millis';

CREATE TABLE IF NOT EXISTS iceberg_cleanup_job (
  id                BIGINT        NOT NULL PRIMARY KEY,
  catalog_id        BIGINT        NOT NULL,
  namespace         VARCHAR(512)  NOT NULL,
  table_name        VARCHAR(256)  NOT NULL,
  metadata_location TEXT          NOT NULL,
  file_io_impl      VARCHAR(256)  NOT NULL,
  file_io_props     TEXT          NOT NULL,
  state             VARCHAR(16)   NOT NULL,
  attempts          INT           NOT NULL DEFAULT 0,
  last_error        VARCHAR(2048),
  heartbeat_at      BIGINT        NOT NULL DEFAULT 0,
  created_by        VARCHAR(128)  NOT NULL,
  updated_at        BIGINT        NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_state_updated ON iceberg_cleanup_job (state, updated_at);
CREATE INDEX IF NOT EXISTS idx_object ON iceberg_cleanup_job (catalog_id, namespace, table_name, state);
COMMENT ON TABLE iceberg_cleanup_job IS 'async Iceberg table cleanup jobs';
COMMENT ON COLUMN iceberg_cleanup_job.id IS 'globally unique cleanup job id';
COMMENT ON COLUMN iceberg_cleanup_job.catalog_id IS 'globally unique id of the owning catalog, stable across catalog rename';
COMMENT ON COLUMN iceberg_cleanup_job.namespace IS 'namespace of the table to be cleaned up';
COMMENT ON COLUMN iceberg_cleanup_job.table_name IS 'name of the table to be cleaned up';
COMMENT ON COLUMN iceberg_cleanup_job.metadata_location IS 'location of the table metadata file to purge';
COMMENT ON COLUMN iceberg_cleanup_job.file_io_impl IS 'FileIO implementation class used to access the table files';
COMMENT ON COLUMN iceberg_cleanup_job.file_io_props IS 'JSON-encoded FileIO properties';
COMMENT ON COLUMN iceberg_cleanup_job.state IS 'PENDING | RUNNING | SUCCEEDED | FAILED';
COMMENT ON COLUMN iceberg_cleanup_job.attempts IS 'number of processing attempts made so far';
COMMENT ON COLUMN iceberg_cleanup_job.last_error IS 'truncated reason for the most recent failure, NULL until a job fails';
COMMENT ON COLUMN iceberg_cleanup_job.heartbeat_at IS 'last heartbeat from the worker, 0 when not running';
COMMENT ON COLUMN iceberg_cleanup_job.created_by IS 'principal that requested the drop (audit)';
COMMENT ON COLUMN iceberg_cleanup_job.updated_at IS 'last state change, drives poll ordering and old finished-job cleanup';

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
    finished_at BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(64),
    error VARCHAR(2048)
);
CREATE INDEX IF NOT EXISTS idx_tma_job_id ON table_maintenance_action (job_id);
-- Soft slot: finished_at=0 is exclusive per table/policy type (one in-flight finish).
CREATE UNIQUE INDEX IF NOT EXISTS uk_tma_table_policy_finished ON table_maintenance_action (table_id, policy_id, finished_at);
CREATE UNIQUE INDEX IF NOT EXISTS uk_tma_table_type_finished ON table_maintenance_action (table_id, policy_type, finished_at);
CREATE INDEX IF NOT EXISTS idx_tma_before_metrics ON table_maintenance_action (before_metrics_id);
CREATE INDEX IF NOT EXISTS idx_tma_after_metrics ON table_maintenance_action (after_metrics_id);
CREATE INDEX IF NOT EXISTS idx_tma_created_at ON table_maintenance_action (created_at);
COMMENT ON TABLE table_maintenance_action IS 'table maintenance action metadata';
COMMENT ON COLUMN table_maintenance_action.action_id IS 'maintenance action id';
COMMENT ON COLUMN table_maintenance_action.job_id IS 'job run id, maps to job_run_meta.job_run_id';
COMMENT ON COLUMN table_maintenance_action.table_id IS 'table id from table_meta';
COMMENT ON COLUMN table_maintenance_action.policy_id IS 'policy id from policy_meta';
COMMENT ON COLUMN table_maintenance_action.policy_type IS 'policy type snapshot, kept after the policy is deleted';
COMMENT ON COLUMN table_maintenance_action.before_metrics_id IS 'table_snapshot_metrics.metrics_id for S0 sample';
COMMENT ON COLUMN table_maintenance_action.after_metrics_id IS 'table_snapshot_metrics.metrics_id for S1 sample';
COMMENT ON COLUMN table_maintenance_action.created_at IS 'creation timestamp in milliseconds';
COMMENT ON COLUMN table_maintenance_action.finished_at IS 'finish millis, 0 = soft in-flight slot (one per table/policy type)';
COMMENT ON COLUMN table_maintenance_action.status IS 'maintenance result, SUCCEEDED, FAILED or SKIPPED, NULL if not reported';
COMMENT ON COLUMN table_maintenance_action.error IS 'truncated one-line failure reason, NULL unless status is FAILED';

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
COMMENT ON COLUMN table_snapshot_metrics.policy_type IS 'policy type snapshot, kept after the policy is deleted';
COMMENT ON COLUMN table_snapshot_metrics.snapshot_id IS 'Iceberg snapshot id';
COMMENT ON COLUMN table_snapshot_metrics.metrics_value IS 'metrics value as JSON';
COMMENT ON COLUMN table_snapshot_metrics.created_at IS 'creation timestamp in milliseconds';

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
    is_general BOOLEAN NOT NULL DEFAULT FALSE,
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
COMMENT ON COLUMN domain_meta.is_general IS 'whether this is the built-in General domain of the metalake';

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

CREATE INDEX IF NOT EXISTS idx_kba_binding_scan ON kb_article_relation_meta (target_type, deleted_at, id);
