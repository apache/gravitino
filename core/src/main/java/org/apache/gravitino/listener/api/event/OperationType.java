/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.listener.api.event;

public enum OperationType {
  // Table operations
  CREATE_TABLE,
  DROP_TABLE,
  PURGE_TABLE,
  LOAD_TABLE,
  LOAD_TABLE_CREDENTIAL,
  PLAN_TABLE_SCAN,
  FETCH_PLANNING_RESULT,
  CANCEL_PLANNING,
  FETCH_SCAN_TASKS,
  LIST_TABLE,
  ALTER_TABLE,
  RENAME_TABLE,
  REGISTER_TABLE,
  TABLE_EXISTS,
  REPORT_TABLE_METRICS,

  /** Lists readable Articles. */
  LIST_ARTICLES,
  /** Loads Article metadata. */
  LOAD_ARTICLE,
  /** Reads Article content. */
  LOAD_ARTICLE_CONTENT,
  /** Lists the visible revisions of an Article. */
  LIST_ARTICLE_REVISIONS,
  /** Loads a numbered Article revision. */
  LOAD_ARTICLE_REVISION,
  /** Lists the Terms bound to an Article. */
  LIST_ARTICLE_TERMS,
  /** Lists the assets bound to an Article. */
  LIST_ARTICLE_ASSETS,
  /** Creates an Article. */
  CREATE_ARTICLE,
  /** Changes an Article. */
  ALTER_ARTICLE,
  /** Deletes an Article. */
  DROP_ARTICLE,
  /** Changes the bindings of an Article. */
  ALTER_ARTICLE_BINDINGS,
  /** Detaches an Article from a Domain. */
  DETACH_ARTICLE_DOMAIN,

  // Domain operations
  /** Domain operation: ListDomains. */
  LIST_DOMAIN,
  /** Domain operation: ListDomainsInfo. */
  LIST_DOMAINS_INFO,
  /** Domain operation: GetDomain. */
  GET_DOMAIN,
  /** Domain operation: CreateDomain. */
  CREATE_DOMAIN,
  /** Domain operation: AlterDomain. */
  ALTER_DOMAIN,
  /** Domain operation: DeleteDomain. */
  DELETE_DOMAIN,
  /** Domain operation: PublishDomain. */
  PUBLISH_DOMAIN,
  /** Domain operation: UnpublishDomain. */
  UNPUBLISH_DOMAIN,
  /** Domain operation: UpdateDomainBackingTag. */
  UPDATE_DOMAIN_BACKING_TAG,
  /** Domain operation: AttachDomain. */
  ATTACH_DOMAIN,
  /** Domain operation: DetachDomain. */
  DETACH_DOMAIN,
  /** Domain operation: ListSubdomains. */
  LIST_SUBDOMAINS,
  /** Domain operation: ListSubdomainsInfo. */
  LIST_SUBDOMAINS_INFO,
  /** Lists the direct definition members of a Domain. */
  LIST_DOMAIN_DEFINITION_MEMBERS,
  /** Domain operation: ListDomainMembers. */
  LIST_DOMAIN_MEMBERS,
  /** Domain operation: ListDomainsForMetadataObject. */
  LIST_DOMAINS_FOR_METADATA_OBJECT,

  // Tag operations
  CREATE_TAG,
  GET_TAG,
  GET_TAG_FOR_METADATA_OBJECT,
  DELETE_TAG,
  ALTER_TAG,
  LIST_TAG,
  ASSOCIATE_TAGS_FOR_METADATA_OBJECT,
  LIST_TAGS_FOR_METADATA_OBJECT,
  LIST_TAGS_INFO_FOR_METADATA_OBJECT,
  LIST_METADATA_OBJECTS_FOR_TAG,
  LIST_TAGS_INFO,
  ADD_POLICY_FOR_TAG,
  REMOVE_POLICY_FROM_TAG,

  // Schema operations
  CREATE_SCHEMA,
  DROP_SCHEMA,
  ALTER_SCHEMA,
  LOAD_SCHEMA,
  LIST_SCHEMA,
  SCHEMA_EXISTS,

  // Fileset operations
  DROP_FILESET,
  ALTER_FILESET,
  CREATE_FILESET,
  LIST_FILESET,
  LIST_FILESET_FILES,
  LOAD_FILESET,
  GET_FILESET_LOCATION,

  // Catalog operations
  CREATE_CATALOG,
  DROP_CATALOG,
  ALTER_CATALOG,
  LOAD_CATALOG,
  LIST_CATALOG,
  ENABLE_CATALOG,
  DISABLE_CATALOG,
  TEST_CONNECTION_CATALOG,

  // Partition event
  ADD_PARTITION,
  DROP_PARTITION,
  PURGE_PARTITION,
  PARTITION_EXISTS,
  LOAD_PARTITION,
  LIST_PARTITION,
  LIST_PARTITION_NAMES,

  // Topic event
  CREATE_TOPIC,
  ALTER_TOPIC,
  DROP_TOPIC,
  LIST_TOPIC,
  LOAD_TOPIC,

  // Metalake event
  CREATE_METALAKE,
  ALTER_METALAKE,
  LIST_METALAKE,
  DROP_METALAKE,
  LOAD_METALAKE,
  ENABLE_METALAKE,
  DISABLE_METALAKE,

  // View event
  CREATE_VIEW,
  REGISTER_VIEW,
  ALTER_VIEW,
  REPLACE_VIEW,
  DROP_VIEW,
  LOAD_VIEW,
  VIEW_EXISTS,
  RENAME_VIEW,
  LIST_VIEW,

  // Model event
  REGISTER_MODEL,
  DELETE_MODEL,
  GET_MODEL,
  LIST_MODEL,
  ALTER_MODEL,

  // Model Version
  LINK_MODEL_VERSION,
  DELETE_MODEL_VERSION,
  GET_MODEL_VERSION,
  GET_MODEL_VERSION_URI,
  LIST_MODEL_VERSIONS,
  LIST_MODEL_VERSION_INFOS,
  REGISTER_AND_LINK_MODEL_VERSION,
  ALTER_MODEL_VERSION,

  // User
  ADD_USER,
  REMOVE_USER,
  GET_USER,
  GET_USER_BY_EXTERNAL_ID,
  REMOVE_USER_BY_EXTERNAL_ID,
  GET_USER_BY_ID,
  REMOVE_USER_BY_ID,
  ALTER_USER,
  ENABLE_USER,
  DISABLE_USER,
  LIST_USERS,
  LIST_USERS_PAGED,
  COUNT_USERS,
  LIST_USER_NAMES,
  GRANT_USER_ROLES,
  REVOKE_USER_ROLES,

  // Group
  ADD_GROUP,
  REMOVE_GROUP,
  GET_GROUP,
  GET_GROUP_BY_EXTERNAL_ID,
  REMOVE_GROUP_BY_EXTERNAL_ID,
  GET_GROUP_BY_ID,
  REMOVE_GROUP_BY_ID,
  ALTER_GROUP,
  LIST_GROUPS,
  LIST_GROUPS_PAGED,
  COUNT_GROUPS,
  LIST_GROUP_NAMES,
  GRANT_GROUP_ROLES,
  REVOKE_GROUP_ROLES,

  CREATE_ROLE,
  DELETE_ROLE,
  GET_ROLE,
  LIST_ROLE_NAMES,
  GRANT_PRIVILEGES,
  REVOKE_PRIVILEGES,
  OVERRIDE_PRIVILEGES,

  // Owner operations
  GET_OWNER,
  SET_OWNER,

  // Job template operations
  LIST_JOB_TEMPLATES,
  REGISTER_JOB_TEMPLATE,
  GET_JOB_TEMPLATE,
  ALTER_JOB_TEMPLATE,
  DELETE_JOB_TEMPLATE,

  // Job operations
  LIST_JOBS,
  RUN_JOB,
  GET_JOB,
  CANCEL_JOB,

  // Statistics operations
  LIST_STATISTICS,
  LIST_PARTITION_STATISTICS,
  DROP_STATISTICS,
  DROP_PARTITION_STATISTICS,
  UPDATE_STATISTICS,
  UPDATE_PARTITION_STATISTICS,

  // Policy operations
  CREATE_POLICY,
  GET_POLICY,
  ALTER_POLICY,
  DELETE_POLICY,
  ENABLE_POLICY,
  DISABLE_POLICY,
  LIST_POLICY,
  LIST_POLICY_INFO,
  LIST_METADATA_OBJECTS_FOR_POLICY,
  LIST_POLICY_INFOS_FOR_METADATA_OBJECT,
  ASSOCIATE_POLICIES_FOR_METADATA_OBJECT,
  GET_POLICY_FOR_METADATA_OBJECT,

  // Semantic Model operations
  CREATE_SEMANTIC_MODEL,
  ALTER_SEMANTIC_MODEL,
  DROP_SEMANTIC_MODEL,
  LOAD_SEMANTIC_MODEL,
  LIST_SEMANTIC_MODEL,
  /** List identifiers of metrics contained in Semantic Models. */
  LIST_SEMANTIC_MODEL_METRIC,
  /** Lists datasets associated with a source table or View. */
  LIST_SEMANTIC_MODEL_DATASETS_BY_SOURCE,
  /** List complete metrics contained in Semantic Models. */
  LIST_SEMANTIC_MODEL_METRIC_INFOS,
  /** Import a Semantic Model from an Ossie document. */
  IMPORT_SEMANTIC_MODEL,
  /** Export a Semantic Model as an Ossie document. */
  EXPORT_SEMANTIC_MODEL,
  /** Publish a saved Semantic Model revision. */
  PUBLISH_SEMANTIC_MODEL_REVISION,
  /** Create an ontology. */
  CREATE_ONTOLOGY,
  /** Load an ontology. */
  LOAD_ONTOLOGY,
  /** Preview an ontology replacement. */
  PREVIEW_ONTOLOGY_REPLACEMENT,
  /** Alter an ontology. */
  ALTER_ONTOLOGY,
  /** Drop an ontology. */
  DROP_ONTOLOGY,
  /** List ontologies. */
  LIST_ONTOLOGY,
  /** Import an ontology. */
  IMPORT_ONTOLOGY,
  /** Export an ontology. */
  EXPORT_ONTOLOGY,
  /** Create a mapping. */
  CREATE_ONTOLOGY_MAPPING,
  /** Load a mapping. */
  LOAD_ONTOLOGY_MAPPING,
  /** Alter a mapping. */
  ALTER_ONTOLOGY_MAPPING,
  /** Drop a mapping. */
  DROP_ONTOLOGY_MAPPING,
  /** List mappings. */
  LIST_ONTOLOGY_MAPPING,
  /** Import a mapping. */
  IMPORT_ONTOLOGY_MAPPING,
  /** Export a mapping. */
  EXPORT_ONTOLOGY_MAPPING,
  /** List mappings of an ontology. */
  LIST_MAPPINGS_BY_ONTOLOGY,

  // Function operations
  REGISTER_FUNCTION,
  GET_FUNCTION,
  ALTER_FUNCTION,
  DROP_FUNCTION,
  LIST_FUNCTION,
  LIST_FUNCTION_INFOS,

  AUTHORIZATION_DENIAL,

  UNKNOWN,
}
