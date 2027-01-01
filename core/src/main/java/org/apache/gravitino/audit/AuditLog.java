/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.audit;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.listener.api.event.AddPolicyForTagEvent;
import org.apache.gravitino.listener.api.event.AddPolicyForTagFailureEvent;
import org.apache.gravitino.listener.api.event.AlterCatalogEvent;
import org.apache.gravitino.listener.api.event.AlterCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.AlterFilesetEvent;
import org.apache.gravitino.listener.api.event.AlterFilesetFailureEvent;
import org.apache.gravitino.listener.api.event.AlterMetalakeEvent;
import org.apache.gravitino.listener.api.event.AlterMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.AlterSchemaEvent;
import org.apache.gravitino.listener.api.event.AlterSchemaFailureEvent;
import org.apache.gravitino.listener.api.event.AlterTableEvent;
import org.apache.gravitino.listener.api.event.AlterTableFailureEvent;
import org.apache.gravitino.listener.api.event.AlterTopicEvent;
import org.apache.gravitino.listener.api.event.AlterTopicFailureEvent;
import org.apache.gravitino.listener.api.event.CreateCatalogEvent;
import org.apache.gravitino.listener.api.event.CreateCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.CreateFilesetEvent;
import org.apache.gravitino.listener.api.event.CreateFilesetFailureEvent;
import org.apache.gravitino.listener.api.event.CreateMetalakeEvent;
import org.apache.gravitino.listener.api.event.CreateMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.CreateSchemaEvent;
import org.apache.gravitino.listener.api.event.CreateSchemaFailureEvent;
import org.apache.gravitino.listener.api.event.CreateTableEvent;
import org.apache.gravitino.listener.api.event.CreateTableFailureEvent;
import org.apache.gravitino.listener.api.event.CreateTopicEvent;
import org.apache.gravitino.listener.api.event.CreateTopicFailureEvent;
import org.apache.gravitino.listener.api.event.DisableCatalogEvent;
import org.apache.gravitino.listener.api.event.DisableCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.DisableMetalakeEvent;
import org.apache.gravitino.listener.api.event.DisableMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.DropCatalogEvent;
import org.apache.gravitino.listener.api.event.DropCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.DropFilesetEvent;
import org.apache.gravitino.listener.api.event.DropFilesetFailureEvent;
import org.apache.gravitino.listener.api.event.DropMetalakeEvent;
import org.apache.gravitino.listener.api.event.DropMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.DropSchemaEvent;
import org.apache.gravitino.listener.api.event.DropSchemaFailureEvent;
import org.apache.gravitino.listener.api.event.DropTableEvent;
import org.apache.gravitino.listener.api.event.DropTableFailureEvent;
import org.apache.gravitino.listener.api.event.DropTopicEvent;
import org.apache.gravitino.listener.api.event.DropTopicFailureEvent;
import org.apache.gravitino.listener.api.event.EnableCatalogEvent;
import org.apache.gravitino.listener.api.event.EnableCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.EnableMetalakeEvent;
import org.apache.gravitino.listener.api.event.EnableMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.Event;
import org.apache.gravitino.listener.api.event.EventSource;
import org.apache.gravitino.listener.api.event.GetFileLocationEvent;
import org.apache.gravitino.listener.api.event.GetFileLocationFailureEvent;
import org.apache.gravitino.listener.api.event.GetPartitionEvent;
import org.apache.gravitino.listener.api.event.GetPartitionFailureEvent;
import org.apache.gravitino.listener.api.event.ListCatalogEvent;
import org.apache.gravitino.listener.api.event.ListCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.ListFilesetEvent;
import org.apache.gravitino.listener.api.event.ListFilesetFailureEvent;
import org.apache.gravitino.listener.api.event.ListMetalakeEvent;
import org.apache.gravitino.listener.api.event.ListMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.ListPartitionEvent;
import org.apache.gravitino.listener.api.event.ListPartitionFailureEvent;
import org.apache.gravitino.listener.api.event.ListSchemaEvent;
import org.apache.gravitino.listener.api.event.ListSchemaFailureEvent;
import org.apache.gravitino.listener.api.event.ListTableEvent;
import org.apache.gravitino.listener.api.event.ListTableFailureEvent;
import org.apache.gravitino.listener.api.event.ListTopicEvent;
import org.apache.gravitino.listener.api.event.ListTopicFailureEvent;
import org.apache.gravitino.listener.api.event.LoadCatalogEvent;
import org.apache.gravitino.listener.api.event.LoadCatalogFailureEvent;
import org.apache.gravitino.listener.api.event.LoadFilesetEvent;
import org.apache.gravitino.listener.api.event.LoadFilesetFailureEvent;
import org.apache.gravitino.listener.api.event.LoadMetalakeEvent;
import org.apache.gravitino.listener.api.event.LoadMetalakeFailureEvent;
import org.apache.gravitino.listener.api.event.LoadSchemaEvent;
import org.apache.gravitino.listener.api.event.LoadSchemaFailureEvent;
import org.apache.gravitino.listener.api.event.LoadTableEvent;
import org.apache.gravitino.listener.api.event.LoadTableFailureEvent;
import org.apache.gravitino.listener.api.event.LoadTopicEvent;
import org.apache.gravitino.listener.api.event.LoadTopicFailureEvent;
import org.apache.gravitino.listener.api.event.OperationStatus;
import org.apache.gravitino.listener.api.event.OperationType;
import org.apache.gravitino.listener.api.event.PartitionExistsEvent;
import org.apache.gravitino.listener.api.event.PartitionExistsFailureEvent;
import org.apache.gravitino.listener.api.event.PurgePartitionEvent;
import org.apache.gravitino.listener.api.event.PurgePartitionFailureEvent;
import org.apache.gravitino.listener.api.event.PurgeTableEvent;
import org.apache.gravitino.listener.api.event.PurgeTableFailureEvent;
import org.apache.gravitino.listener.api.event.RemovePolicyFromTagEvent;
import org.apache.gravitino.listener.api.event.RemovePolicyFromTagFailureEvent;
import org.apache.gravitino.listener.api.event.ReplacePolicySelectorForTagEvent;
import org.apache.gravitino.listener.api.event.ReplacePolicySelectorForTagFailureEvent;
import org.apache.gravitino.listener.api.event.TestConnectionEvent;
import org.apache.gravitino.listener.api.event.TestConnectionFailureEvent;
import org.apache.gravitino.listener.api.event.article.ArticleEvent;
import org.apache.gravitino.listener.api.event.article.ArticleFailureEvent;
import org.apache.gravitino.listener.api.event.domain.DomainEvent;
import org.apache.gravitino.listener.api.event.domain.DomainFailureEvent;
import org.apache.gravitino.listener.api.event.ontology.OntologyEvents;
import org.apache.gravitino.listener.api.event.semantic.AlterSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.AlterSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.CreateSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.CreateSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.DropSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.DropSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelDatasetsBySourceEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelDatasetsBySourceFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricInfosEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricInfosFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.PublishSemanticModelRevisionEvent;
import org.apache.gravitino.listener.api.event.semantic.PublishSemanticModelRevisionFailureEvent;
import org.apache.gravitino.listener.api.event.server.AuthorizationDenialFailureEvent;
import org.apache.gravitino.listener.api.event.view.AlterViewEvent;
import org.apache.gravitino.listener.api.event.view.AlterViewFailureEvent;
import org.apache.gravitino.listener.api.event.view.CreateViewEvent;
import org.apache.gravitino.listener.api.event.view.CreateViewFailureEvent;
import org.apache.gravitino.listener.api.event.view.DropViewEvent;
import org.apache.gravitino.listener.api.event.view.DropViewFailureEvent;
import org.apache.gravitino.listener.api.event.view.ListViewEvent;
import org.apache.gravitino.listener.api.event.view.ListViewFailureEvent;
import org.apache.gravitino.listener.api.event.view.LoadViewEvent;
import org.apache.gravitino.listener.api.event.view.LoadViewFailureEvent;

/** The interface define unified audit log schema. */
public interface AuditLog {
  /**
   * The user who do the operation.
   *
   * @return user name.
   */
  String user();

  /**
   * The operation name.
   *
   * @return operation name.
   * @deprecated use {@code #operationType()} instead.
   */
  @Deprecated
  Operation operation();

  /**
   * The identifier of the resource.
   *
   * @return resource identifier name.
   */
  String identifier();

  /**
   * The timestamp of the operation.
   *
   * @return operation timestamp.
   */
  long timestamp();

  /**
   * The status of the operation.
   *
   * @return operation status.
   * @deprecated use {@link #operationStatus()} instead.
   */
  @Deprecated
  Status status();

  /**
   * The remote address of the operation.
   *
   * @return The remote address string.
   * @since 0.8.0
   */
  default String remoteAddress() {
    return "unknown";
  }

  /**
   * The status of the operation.
   *
   * @return The operation status.
   * @since 0.8.0
   */
  default OperationStatus operationStatus() {
    return OperationStatus.UNKNOWN;
  }

  /**
   * The type of the operation.
   *
   * @return The operation status.
   * @since 0.8.0
   */
  default OperationType operationType() {
    return OperationType.UNKNOWN;
  }

  /**
   * The custom information.
   *
   * @return the custom information.
   * @since 0.8.0
   */
  default Map<String, String> customInfo() {
    return ImmutableMap.of();
  }

  /**
   * The event source.
   *
   * @return the event source.
   * @since 0.8.0
   */
  default EventSource eventSource() {
    return EventSource.GRAVITINO_SERVER;
  }

  /** Define user metadata operation. */
  enum Operation {
    CREATE_METALAKE,

    ALTER_METALAKE,

    DROP_METALAKE,

    LOAD_METALAKE,

    LIST_METALAKE,

    ENABLE_METALAKE,

    DISABLE_METALAKE,

    CREATE_CATALOG,

    LOAD_CATALOG,

    ALTER_CATALOG,

    DROP_CATALOG,

    LIST_CATALOG,

    ENABLE_CATALOG,

    DISABLE_CATALOG,

    TEST_CONNECTION_CATALOG,

    CREATE_SCHEMA,

    ALTER_SCHEMA,

    DROP_SCHEMA,

    LOAD_SCHEMA,

    LIST_SCHEMA,

    SCHEMA_EXISTS,

    CREATE_TABLE,

    ALTER_TABLE,

    DROP_TABLE,

    LOAD_TABLE,

    LOAD_TABLE_CREDENTIAL,

    PLAN_TABLE_SCAN,

    FETCH_PLANNING_RESULT,

    CANCEL_PLANNING,

    FETCH_SCAN_TASKS,

    PURGE_TABLE,

    LIST_TABLE,

    RENAME_TABLE,

    REGISTER_TABLE,

    TABLE_EXISTS,

    REPORT_TABLE_METRICS,

    PARTITION_EXIST,

    ADD_PARTITION,

    DROP_PARTITION,

    PURGE_PARTITION,

    LIST_PARTITION,

    GET_PARTITION,

    CREATE_TOPIC,

    ALTER_TOPIC,

    DROP_TOPIC,

    LOAD_TOPIC,

    LIST_TOPIC,

    GET_FILE_LOCATION,

    CREATE_FILESET,

    ALTER_FILESET,

    DROP_FILESET,

    LOAD_FILESET,

    LIST_FILESET,

    LIST_FILESET_FILES,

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

    REPLACE_POLICY_SELECTOR_FOR_TAG,

    REMOVE_POLICY_FROM_TAG,

    CREATE_VIEW,

    ALTER_VIEW,

    REPLACE_VIEW,

    DROP_VIEW,

    LOAD_VIEW,

    VIEW_EXISTS,

    RENAME_VIEW,

    LIST_VIEW,

    REGISTER_VIEW,

    REGISTER_MODEL,

    DELETE_MODEL,

    GET_MODEL,

    LIST_MODEL,

    ALTER_MODEL,

    LINK_MODEL_VERSION,

    DELETE_MODEL_VERSION,

    GET_MODEL_VERSION,

    GET_MODEL_VERSION_URI,

    LIST_MODEL_VERSIONS,

    LIST_MODEL_VERSION_INFOS,

    REGISTER_AND_LINK_MODEL_VERSION,

    ALTER_MODEL_VERSION,

    ADD_USER,

    REMOVE_USER,

    REMOVE_USER_BY_EXTERNAL_ID,

    GET_USER,

    GET_USER_BY_EXTERNAL_ID,

    GET_USER_BY_ID,

    REMOVE_USER_BY_ID,

    ALTER_USER,

    ENABLE_USER,

    DISABLE_USER,

    LIST_USERS,

    LIST_USER_NAMES,

    GRANT_USER_ROLES,

    REVOKE_USER_ROLES,

    ADD_GROUP,

    REMOVE_GROUP,

    REMOVE_GROUP_BY_EXTERNAL_ID,

    GET_GROUP,

    GET_GROUP_BY_EXTERNAL_ID,

    GET_GROUP_BY_ID,

    REMOVE_GROUP_BY_ID,

    ALTER_GROUP,

    LIST_GROUPS,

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

    GET_OWNER,

    SET_OWNER,

    LIST_JOB_TEMPLATES,

    REGISTER_JOB_TEMPLATE,

    GET_JOB_TEMPLATE,

    ALTER_JOB_TEMPLATE,

    DELETE_JOB_TEMPLATE,

    LIST_JOBS,

    RUN_JOB,

    GET_JOB,

    CANCEL_JOB,

    LIST_STATISTICS,

    LIST_PARTITION_STATISTICS,

    DROP_STATISTICS,

    DROP_PARTITION_STATISTICS,

    UPDATE_STATISTICS,

    UPDATE_PARTITION_STATISTICS,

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

    REGISTER_FUNCTION,

    GET_FUNCTION,

    ALTER_FUNCTION,

    DROP_FUNCTION,

    LIST_FUNCTION,

    LIST_FUNCTION_INFOS,

    AUTHORIZATION_DENIAL,

    UNKNOWN_OPERATION;

    public static Operation fromEvent(Event event) {
      if (event instanceof DomainEvent
          || event instanceof DomainFailureEvent
          || event instanceof OntologyEvents.Success
          || event instanceof OntologyEvents.Failure
          || event instanceof ArticleEvent
          || event instanceof ArticleFailureEvent) {
        try {
          return Operation.valueOf(event.operationType().name());
        } catch (IllegalArgumentException e) {
          return UNKNOWN_OPERATION;
        }
      }
      if (event instanceof CreateMetalakeEvent || event instanceof CreateMetalakeFailureEvent) {
        return CREATE_METALAKE;
      } else if (event instanceof AlterMetalakeEvent
          || event instanceof AlterMetalakeFailureEvent) {
        return ALTER_METALAKE;
      } else if (event instanceof DropMetalakeEvent || event instanceof DropMetalakeFailureEvent) {
        return DROP_METALAKE;
      } else if (event instanceof LoadMetalakeEvent || event instanceof LoadMetalakeFailureEvent) {
        return LOAD_METALAKE;
      } else if (event instanceof ListMetalakeEvent || event instanceof ListMetalakeFailureEvent) {
        return LIST_METALAKE;
      } else if (event instanceof EnableMetalakeEvent
          || event instanceof EnableMetalakeFailureEvent) {
        return ENABLE_METALAKE;
      } else if (event instanceof DisableMetalakeEvent
          || event instanceof DisableMetalakeFailureEvent) {
        return DISABLE_METALAKE;
      } else if (event instanceof CreateCatalogEvent
          || event instanceof CreateCatalogFailureEvent) {
        return CREATE_CATALOG;
      } else if (event instanceof AlterCatalogEvent || event instanceof AlterCatalogFailureEvent) {
        return ALTER_CATALOG;
      } else if (event instanceof DropCatalogEvent || event instanceof DropCatalogFailureEvent) {
        return DROP_CATALOG;
      } else if (event instanceof LoadCatalogEvent || event instanceof LoadCatalogFailureEvent) {
        return LOAD_CATALOG;
      } else if (event instanceof ListCatalogEvent || event instanceof ListCatalogFailureEvent) {
        return LIST_CATALOG;
      } else if (event instanceof EnableCatalogEvent
          || event instanceof EnableCatalogFailureEvent) {
        return ENABLE_CATALOG;
      } else if (event instanceof DisableCatalogEvent
          || event instanceof DisableCatalogFailureEvent) {
        return DISABLE_CATALOG;
      } else if (event instanceof TestConnectionEvent
          || event instanceof TestConnectionFailureEvent) {
        return TEST_CONNECTION_CATALOG;
      } else if (event instanceof CreateSchemaEvent || event instanceof CreateSchemaFailureEvent) {
        return CREATE_SCHEMA;
      } else if (event instanceof AlterSchemaEvent || event instanceof AlterSchemaFailureEvent) {
        return ALTER_SCHEMA;
      } else if (event instanceof DropSchemaEvent || event instanceof DropSchemaFailureEvent) {
        return DROP_SCHEMA;
      } else if (event instanceof LoadSchemaEvent || event instanceof LoadSchemaFailureEvent) {
        return LOAD_SCHEMA;
      } else if (event instanceof ListSchemaEvent || event instanceof ListSchemaFailureEvent) {
        return LIST_SCHEMA;
      } else if (event instanceof CreateTableEvent || event instanceof CreateTableFailureEvent) {
        return CREATE_TABLE;
      } else if (event instanceof AlterTableEvent || event instanceof AlterTableFailureEvent) {
        return ALTER_TABLE;
      } else if (event instanceof DropTableEvent || event instanceof DropTableFailureEvent) {
        return DROP_TABLE;
      } else if (event instanceof LoadTableEvent || event instanceof LoadTableFailureEvent) {
        return LOAD_TABLE;
      } else if (event instanceof PurgeTableEvent || event instanceof PurgeTableFailureEvent) {
        return PURGE_TABLE;
      } else if (event instanceof ListTableEvent || event instanceof ListTableFailureEvent) {
        return LIST_TABLE;
      } else if (event instanceof PartitionExistsEvent
          || event instanceof PartitionExistsFailureEvent) {
        return PARTITION_EXIST;
      } else if (event instanceof PurgePartitionEvent
          || event instanceof PurgePartitionFailureEvent) {
        return PURGE_PARTITION;
      } else if (event instanceof ListPartitionEvent
          || event instanceof ListPartitionFailureEvent) {
        return LIST_PARTITION;
      } else if (event instanceof GetPartitionEvent || event instanceof GetPartitionFailureEvent) {
        return GET_PARTITION;
      } else if (event instanceof CreateTopicEvent || event instanceof CreateTopicFailureEvent) {
        return CREATE_TOPIC;
      } else if (event instanceof AlterTopicEvent || event instanceof AlterTopicFailureEvent) {
        return ALTER_TOPIC;
      } else if (event instanceof DropTopicEvent || event instanceof DropTopicFailureEvent) {
        return DROP_TOPIC;
      } else if (event instanceof LoadTopicEvent || event instanceof LoadTopicFailureEvent) {
        return LOAD_TOPIC;
      } else if (event instanceof ListTopicEvent || event instanceof ListTopicFailureEvent) {
        return LIST_TOPIC;
      } else if (event instanceof CreateViewEvent || event instanceof CreateViewFailureEvent) {
        return CREATE_VIEW;
      } else if (event instanceof AlterViewEvent || event instanceof AlterViewFailureEvent) {
        return ALTER_VIEW;
      } else if (event instanceof DropViewEvent || event instanceof DropViewFailureEvent) {
        return DROP_VIEW;
      } else if (event instanceof LoadViewEvent || event instanceof LoadViewFailureEvent) {
        return LOAD_VIEW;
      } else if (event instanceof ListViewEvent || event instanceof ListViewFailureEvent) {
        return LIST_VIEW;
      } else if (event instanceof CreateSemanticModelEvent
          || event instanceof CreateSemanticModelFailureEvent) {
        return CREATE_SEMANTIC_MODEL;
      } else if (event instanceof AlterSemanticModelEvent
          || event instanceof AlterSemanticModelFailureEvent) {
        return ALTER_SEMANTIC_MODEL;
      } else if (event instanceof DropSemanticModelEvent
          || event instanceof DropSemanticModelFailureEvent) {
        return DROP_SEMANTIC_MODEL;
      } else if (event instanceof LoadSemanticModelEvent
          || event instanceof LoadSemanticModelFailureEvent) {
        return LOAD_SEMANTIC_MODEL;
      } else if (event instanceof ListSemanticModelEvent
          || event instanceof ListSemanticModelFailureEvent) {
        return LIST_SEMANTIC_MODEL;
      } else if (event instanceof ListSemanticModelDatasetsBySourceEvent
          || event instanceof ListSemanticModelDatasetsBySourceFailureEvent) {
        return LIST_SEMANTIC_MODEL_DATASETS_BY_SOURCE;
      } else if (event instanceof ListSemanticModelMetricEvent
          || event instanceof ListSemanticModelMetricFailureEvent) {
        return LIST_SEMANTIC_MODEL_METRIC;
      } else if (event instanceof ListSemanticModelMetricInfosEvent
          || event instanceof ListSemanticModelMetricInfosFailureEvent) {
        return LIST_SEMANTIC_MODEL_METRIC_INFOS;
      } else if (event instanceof ImportSemanticModelEvent
          || event instanceof ImportSemanticModelFailureEvent) {
        return IMPORT_SEMANTIC_MODEL;
      } else if (event instanceof ExportSemanticModelEvent
          || event instanceof ExportSemanticModelFailureEvent) {
        return EXPORT_SEMANTIC_MODEL;
      } else if (event instanceof PublishSemanticModelRevisionEvent
          || event instanceof PublishSemanticModelRevisionFailureEvent) {
        return PUBLISH_SEMANTIC_MODEL_REVISION;
      } else if (event instanceof CreateFilesetEvent
          || event instanceof CreateFilesetFailureEvent) {
        return CREATE_FILESET;
      } else if (event instanceof AlterFilesetEvent || event instanceof AlterFilesetFailureEvent) {
        return ALTER_FILESET;
      } else if (event instanceof DropFilesetEvent || event instanceof DropFilesetFailureEvent) {
        return DROP_FILESET;
      } else if (event instanceof GetFileLocationEvent
          || event instanceof GetFileLocationFailureEvent) {
        return GET_FILE_LOCATION;
      } else if (event instanceof LoadFilesetEvent || event instanceof LoadFilesetFailureEvent) {
        return LOAD_FILESET;
      } else if (event instanceof ListFilesetEvent || event instanceof ListFilesetFailureEvent) {
        return LIST_FILESET;
      } else if (event instanceof AddPolicyForTagEvent
          || event instanceof AddPolicyForTagFailureEvent) {
        return ADD_POLICY_FOR_TAG;
      } else if (event instanceof ReplacePolicySelectorForTagEvent
          || event instanceof ReplacePolicySelectorForTagFailureEvent) {
        return REPLACE_POLICY_SELECTOR_FOR_TAG;
      } else if (event instanceof RemovePolicyFromTagEvent
          || event instanceof RemovePolicyFromTagFailureEvent) {
        return REMOVE_POLICY_FROM_TAG;
      } else if (event instanceof AuthorizationDenialFailureEvent) {
        return AUTHORIZATION_DENIAL;
      } else {
        return UNKNOWN_OPERATION;
      }
    }
  }

  enum Status {
    SUCCESS,
    FAILURE,
    UNKNOWN
  }
}
