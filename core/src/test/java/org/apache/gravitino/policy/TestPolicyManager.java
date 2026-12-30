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

package org.apache.gravitino.policy;

import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS;
import static org.apache.gravitino.Configs.DEFAULT_ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_POLL_BATCH_SIZE;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_RETENTION_SECS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_STORE;
import static org.apache.gravitino.Configs.RELATIONAL_ENTITY_STORE;
import static org.apache.gravitino.Configs.SEMANTIC_MODEL_VERSION_RETENTION_COUNT;
import static org.apache.gravitino.Configs.STORE_DELETE_AFTER_TIME;
import static org.apache.gravitino.Configs.STORE_TRANSACTION_MAX_SKEW_TIME;
import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.VERSION_RETENTION_COUNT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogTestUtils;
import org.apache.gravitino.catalog.FunctionDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.TreeLockTestSupport;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.connector.SupportsTableNameResolution;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.PolicyAlreadyExistsException;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionType;
import org.apache.gravitino.hook.PolicyHookDispatcher;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.PolicyEventDispatcher;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.FunctionEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.meta.ViewEntity;
import org.apache.gravitino.metalake.MetalakeDispatcher;
import org.apache.gravitino.policy.sql.PolicyAttributeAllowlists;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.mapper.EntityChangeLogMapper;
import org.apache.gravitino.storage.relational.po.cache.EntityChangeRecord;
import org.apache.gravitino.storage.relational.po.cache.OperateType;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.TagManager;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.RaceTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

public class TestPolicyManager {
  private static final String METALAKE = "metalake_for_policy_test";
  private static final String CATALOG = "catalog_for_policy_test";
  private static final String SCHEMA = "schema_for_policy_test";
  private static final String TABLE = "table_for_policy_test";
  private static final String COLUMN = "column_for_policy_test";
  private static final String VIEW = "view_for_policy_test";
  private static final String FUNCTION = "function_for_policy_test";
  private static final MetalakeDispatcher metalakeDispatcher = mock(MetalakeDispatcher.class);
  private static final CatalogDispatcher catalogDispatcher = mock(CatalogDispatcher.class);
  private static final SchemaDispatcher schemaDispatcher = mock(SchemaDispatcher.class);
  private static final TableDispatcher tableDispatcher = mock(TableDispatcher.class);
  private static final ViewDispatcher viewDispatcher = mock(ViewDispatcher.class);
  private static final FunctionDispatcher functionDispatcher = mock(FunctionDispatcher.class);
  private static final String JDBC_STORE_PATH =
      "/tmp/gravitino_jdbc_entityStore_" + UUID.randomUUID().toString().replace("-", "");
  private static final String DB_DIR = JDBC_STORE_PATH + "/testdb";
  private static final Set<MetadataObject.Type> SUPPORTS_OBJECT_TYPES =
      ImmutableSet.of(
          MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA, MetadataObject.Type.TABLE);

  private static EntityStore entityStore;
  private static PolicyManager policyManager;
  private static TagManager tagManager;
  private static CatalogManager previousCatalogManager;
  private static BaseCatalog<?> backendCatalog;
  private static IdGenerator idGenerator;

  @Nullable private static IdGenerator previousIdGenerator;

  @BeforeAll
  public static void setUp() throws IllegalAccessException, IOException {
    idGenerator = new RandomIdGenerator();
    previousIdGenerator = GravitinoEnv.getInstance().idGenerator();
    FieldUtils.writeField(GravitinoEnv.getInstance(), "idGenerator", idGenerator, true);
    Config config = mockConfig();
    entityStore = EntityStoreFactory.createEntityStore(config);
    entityStore.initialize(config);
    policyManager = new PolicyManager(idGenerator, entityStore);
    tagManager = new TagManager(idGenerator, entityStore);
    previousCatalogManager =
        (CatalogManager) FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    CatalogManager catalogManager = mock(CatalogManager.class);
    backendCatalog = mock(BaseCatalog.class);
    CatalogTestUtils.mockDoWithCatalog(catalogManager, backendCatalog);
    when(backendCatalog.capability()).thenReturn(Capability.DEFAULT);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);

    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalMetalakeDispatcher", metalakeDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalCatalogDispatcher", catalogDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalSchemaDispatcher", schemaDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalTableDispatcher", tableDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalViewDispatcher", viewDispatcher, true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalFunctionDispatcher", functionDispatcher, true);

    AuditInfo audit = AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    BaseMetalake metalake =
        BaseMetalake.builder()
            .withId(idGenerator.nextId())
            .withName(METALAKE)
            .withVersion(SchemaVersion.V_0_1)
            .withComment("Test metalake")
            .withAuditInfo(audit)
            .build();
    entityStore.put(metalake, false /* overwritten */);
    when(metalakeDispatcher.metalakeExists(any())).thenReturn(true);

    CatalogEntity catalog =
        CatalogEntity.builder()
            .withId(idGenerator.nextId())
            .withName(CATALOG)
            .withNamespace(Namespace.of(METALAKE))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withComment("Test catalog")
            .withAuditInfo(audit)
            .build();
    entityStore.put(catalog, false /* overwritten */);
    when(catalogDispatcher.catalogExists(any())).thenReturn(true);

    SchemaEntity schema =
        SchemaEntity.builder()
            .withId(idGenerator.nextId())
            .withName(SCHEMA)
            .withNamespace(Namespace.of(METALAKE, CATALOG))
            .withComment("Test schema")
            .withAuditInfo(audit)
            .build();
    entityStore.put(schema, false /* overwritten */);
    when(schemaDispatcher.schemaExists(any())).thenReturn(true);

    ColumnEntity column =
        ColumnEntity.builder()
            .withId(idGenerator.nextId())
            .withName(COLUMN)
            .withPosition(0)
            .withComment("Test column")
            .withDataType(Types.IntegerType.get())
            .withNullable(true)
            .withAutoIncrement(false)
            .withAuditInfo(audit)
            .build();

    TableEntity table =
        TableEntity.builder()
            .withId(idGenerator.nextId())
            .withName(TABLE)
            .withColumns(Lists.newArrayList(column))
            .withNamespace(Namespace.of(METALAKE, CATALOG, SCHEMA))
            .withAuditInfo(audit)
            .build();
    entityStore.put(table, false /* overwritten */);
    when(tableDispatcher.tableExists(any())).thenReturn(true);
    when(viewDispatcher.viewExists(any())).thenReturn(true);
    when(functionDispatcher.functionExists(any())).thenReturn(true);

    ViewEntity view =
        ViewEntity.builder()
            .withId(idGenerator.nextId())
            .withName(VIEW)
            .withNamespace(Namespace.of(METALAKE, CATALOG, SCHEMA))
            .withColumns(new Column[0])
            .withRepresentations(new Representation[0])
            .withAuditInfo(audit)
            .build();
    entityStore.put(view, false /* overwritten */);

    FunctionEntity function =
        FunctionEntity.builder()
            .withId(idGenerator.nextId())
            .withName(FUNCTION)
            .withNamespace(Namespace.of(METALAKE, CATALOG, SCHEMA))
            .withFunctionType(FunctionType.SCALAR)
            .withDeterministic(true)
            .withDefinitions(new FunctionDefinition[0])
            .withAuditInfo(audit)
            .build();
    entityStore.put(function, false /* overwritten */);
  }

  private static Config mockConfig() {
    Config config = Mockito.mock(Config.class);

    Mockito.when(config.get(ENTITY_STORE)).thenReturn(RELATIONAL_ENTITY_STORE);
    Mockito.when(config.get(ENTITY_RELATIONAL_STORE)).thenReturn(DEFAULT_ENTITY_RELATIONAL_STORE);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL))
        .thenReturn(
            String.format(
                "jdbc:h2:file:%s;DB_CLOSE_DELAY=-1;MODE=MYSQL;LOCK_TIMEOUT=30000", DB_DIR));
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER)).thenReturn("org.h2.Driver");
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_IDLE_CONNECTIONS)).thenReturn(10);
    Mockito.when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS)).thenReturn(1000L);
    Mockito.when(config.get(STORE_TRANSACTION_MAX_SKEW_TIME)).thenReturn(1000L);
    Mockito.when(config.get(STORE_DELETE_AFTER_TIME)).thenReturn(20 * 60 * 1000L);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS)).thenReturn(3L);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_POLL_BATCH_SIZE))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_POLL_BATCH_SIZE);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_WINDOW_SECS);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES))
        .thenReturn(DEFAULT_ENTITY_CHANGE_LOG_REPLAY_MAX_ENTRIES);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_RETENTION_SECS)).thenReturn(24 * 60 * 60L);
    Mockito.when(config.get(ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS)).thenReturn(60 * 60L);
    Mockito.when(config.get(VERSION_RETENTION_COUNT)).thenReturn(1L);
    Mockito.when(config.get(SEMANTIC_MODEL_VERSION_RETENTION_COUNT)).thenReturn(100L);
    // Fix cache config for test
    Mockito.when(config.get(Configs.CACHE_ENABLED)).thenReturn(true);
    Mockito.when(config.get(Configs.CACHE_MAX_ENTRIES)).thenReturn(10_000);
    Mockito.when(config.get(Configs.CACHE_EXPIRATION_TIME)).thenReturn(3_600_000L);
    Mockito.when(config.get(Configs.CACHE_WEIGHER_ENABLED)).thenReturn(true);
    Mockito.when(config.get(Configs.CACHE_STATS_ENABLED)).thenReturn(false);
    Mockito.when(config.get(Configs.CACHE_IMPLEMENTATION)).thenReturn("caffeine");
    Mockito.when(config.get(Configs.CACHE_LOCK_SEGMENTS)).thenReturn(16);

    Mockito.doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    Mockito.doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    Mockito.doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);
    return config;
  }

  @AfterAll
  public static void tearDown() throws IOException, IllegalAccessException {
    try {
      if (entityStore != null) {
        entityStore.close();
        entityStore = null;
      }
      FileUtils.deleteDirectory(new File(JDBC_STORE_PATH));
    } finally {
      FieldUtils.writeField(GravitinoEnv.getInstance(), "idGenerator", previousIdGenerator, true);
      FieldUtils.writeField(
          GravitinoEnv.getInstance(), "catalogManager", previousCatalogManager, true);
    }
  }

  @AfterEach
  public void cleanUp() {
    when(backendCatalog.capability()).thenReturn(Capability.DEFAULT);
    Mockito.doReturn(null).when(backendCatalog).ops();
    when(tableDispatcher.tableExists(any())).thenReturn(true);
    Arrays.stream(policyManager.listPolicies(METALAKE))
        .forEach(policyName -> policyManager.deletePolicy(METALAKE, policyName));
    Arrays.stream(tagManager.listTags(METALAKE))
        .forEach(tagName -> tagManager.deleteTag(METALAKE, tagName));
  }

  /** Internal policy bindings accept columns using the shared tag object types. */
  @Test
  public void testAddPolicyToColumn() throws IOException {
    PolicyEntity policy =
        createCustomPolicy(
            METALAKE,
            "column_binding_policy",
            PolicyContents.custom(
                ImmutableMap.of("rule", 1),
                Collections.singleton(MetadataObject.Type.COLUMN),
                null));
    MetadataObject column =
        MetadataObjects.parse(
            CATALOG + "." + SCHEMA + "." + TABLE + "." + COLUMN, MetadataObject.Type.COLUMN);
    long tagId =
        policyManager.addPolicyToObject(METALAKE, policy.name(), column, policy.auditInfo());
    List<TagEntity> tags =
        entityStore
            .relationOperations()
            .listEntitiesByRelation(
                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                MetadataObjectUtil.toEntityIdent(METALAKE, column),
                Entity.EntityType.COLUMN);
    Assertions.assertEquals(1, tags.size());
    Assertions.assertEquals(tagId, tags.get(0).id());
    Assertions.assertTrue(HiddenPolicyTag.isReservedName(tags.get(0).name()));
  }

  @Test
  public void testCreateAndGetPolicy() throws IOException {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    Map<String, Object> customRules = ImmutableMap.of("rule1", 1, "rule2", "value2");
    PolicyContent content = PolicyContents.custom(customRules, SUPPORTS_OBJECT_TYPES, null);
    PolicyEntity policy = createCustomPolicy(METALAKE, policyName, content);

    Assertions.assertEquals(policyName, policy.name());
    Assertions.assertEquals(Policy.BuiltInType.CUSTOM, policy.policyType());
    Assertions.assertNull(policy.comment());
    Assertions.assertTrue(policy.enabled());
    Assertions.assertNotNull(policy.content());
    Assertions.assertEquals(content, policy.content());

    PolicyEntity policy1 = policyManager.getPolicy(METALAKE, policyName);
    Assertions.assertEquals(policy, policy1);
    TagEntity hidden =
        entityStore.get(
            NameIdentifierUtil.ofTag(METALAKE, HiddenPolicyTag.name(policy.id())),
            Entity.EntityType.TAG,
            TagEntity.class);
    Assertions.assertEquals(policy.auditInfo(), hidden.auditInfo());
    Assertions.assertTrue(HiddenPolicyTag.isReservedName(hidden.name()));
    Assertions.assertEquals(0, hidden.valueConstraint().allowedValues().length);
    Assertions.assertEquals(1, tagManager.listTags(METALAKE).length);
    Assertions.assertEquals(
        1, policyManager.listTagAssociationsForPolicy(METALAKE, policyName).length);
    Assertions.assertEquals(
        1,
        entityStore
            .relationOperations()
            .batchListEntitiesByRelation(
                SupportsRelationOperations.Type.POLICY_TAG_REL,
                Collections.singletonList(policy.nameIdentifier()),
                Entity.EntityType.POLICY)
            .size());

    // Create a policy in non-existent metalake
    Exception e =
        Assertions.assertThrows(
            NoSuchMetalakeException.class,
            () -> createCustomPolicy("non_existent_metalake", policyName, content));
    Assertions.assertEquals("Metalake non_existent_metalake does not exist", e.getMessage());

    // Create an existent policy
    e =
        Assertions.assertThrows(
            PolicyAlreadyExistsException.class,
            () -> createCustomPolicy(METALAKE, policyName, content));
    Assertions.assertEquals(
        "Policy with name "
            + policyName
            + " under metalake metalake_for_policy_test already exists",
        e.getMessage());

    // Get a non-existent policy
    e =
        Assertions.assertThrows(
            NoSuchPolicyException.class,
            () -> policyManager.getPolicy(METALAKE, "non_existent_policy"));
    Assertions.assertEquals(
        "Policy with name non_existent_policy under metalake metalake_for_policy_test does not exist",
        e.getMessage());
  }

  @Test
  void testRenamePolicyToExistingName() {
    PolicyContent content =
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null);
    PolicyEntity source = createCustomPolicy(METALAKE, "source", content);
    PolicyEntity target = createCustomPolicy(METALAKE, "target", content);
    for (PolicyChange[] changes :
        new PolicyChange[][] {
          {PolicyChange.rename("target")},
          {PolicyChange.rename("intermediate"), PolicyChange.rename("target")}
        }) {
      PolicyAlreadyExistsException exception =
          Assertions.assertThrows(
              PolicyAlreadyExistsException.class,
              () -> policyManager.alterPolicy(METALAKE, "source", changes));
      Assertions.assertEquals(
          "Policy with name target under metalake " + METALAKE + " already exists",
          exception.getMessage());
      Assertions.assertInstanceOf(EntityAlreadyExistsException.class, exception.getCause());
      Assertions.assertEquals(source.id(), policyManager.getPolicy(METALAKE, "source").id());
      Assertions.assertEquals(target.id(), policyManager.getPolicy(METALAKE, "target").id());
      Assertions.assertThrows(
          NoSuchPolicyException.class, () -> policyManager.getPolicy(METALAKE, "intermediate"));
    }
  }

  @Test
  public void testCreateAndListPolicies() {
    String policyName1 = "policy1" + UUID.randomUUID().toString().replace("-", "");
    String policyName2 = "policy2" + UUID.randomUUID().toString().replace("-", "");
    String policyName3 = "policy3" + UUID.randomUUID().toString().replace("-", "");
    Map<String, Object> customRules = ImmutableMap.of("rule1", 1, "rule2", "value2");
    PolicyContent content = PolicyContents.custom(customRules, SUPPORTS_OBJECT_TYPES, null);
    Set<String> expectedPolicyNames = ImmutableSet.of(policyName1, policyName2, policyName3);
    expectedPolicyNames.forEach(policyName -> createCustomPolicy(METALAKE, policyName, content));

    Set<String> policyNames =
        Arrays.stream(policyManager.listPolicies(METALAKE)).collect(Collectors.toSet());
    Assertions.assertEquals(3, policyNames.size());
    Assertions.assertEquals(expectedPolicyNames, policyNames);

    // list policies in non-existent metalake
    Exception e =
        Assertions.assertThrows(
            NoSuchMetalakeException.class,
            () -> policyManager.listPolicies("non_existent_metalake"));
    Assertions.assertEquals("Metalake non_existent_metalake does not exist", e.getMessage());
  }

  /** Invalid create/rename requests must never persist an unaddressable policy. */
  @Test
  public void testRejectDottedNameBeforeWrite() throws IOException {
    PolicyDispatcher dispatcher =
        new PolicyEventDispatcher(new EventBus(List.of()), new PolicyHookDispatcher(policyManager));
    PolicyContent content = PolicyContents.custom(Map.of("rule", 1), SUPPORTS_OBJECT_TYPES, null);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            dispatcher.createPolicy(
                METALAKE, "invalid.policy", Policy.BuiltInType.CUSTOM, null, true, content));
    Assertions.assertFalse(
        entityStore.exists(
            NameIdentifierUtil.ofPolicy(METALAKE, "invalid.policy"), Entity.EntityType.POLICY));
    PolicyEntity original = createCustomPolicy(METALAKE, "valid_policy", content);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            dispatcher.alterPolicy(
                METALAKE, original.name(), PolicyChange.rename("invalid.policy")));
    Assertions.assertEquals(original, policyManager.getPolicy(METALAKE, original.name()));
    Assertions.assertFalse(
        entityStore.exists(
            NameIdentifierUtil.ofPolicy(METALAKE, "invalid.policy"), Entity.EntityType.POLICY));
  }

  /** Legacy policy names can be listed and deleted without bypassing their stored identity. */
  @Test
  public void testLegacyDottedPolicyRecovery() throws IOException {
    PolicyEntity legacy =
        PolicyEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("legacy.policy")
            .withNamespace(NameIdentifierUtil.ofPolicy(METALAKE, "legacy.policy").namespace())
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withEnabled(true)
            .withContent(PolicyContents.custom(Map.of("rule", 1), SUPPORTS_OBJECT_TYPES, null))
            .withAuditInfo(
                AuditInfo.builder().withCreator("tester").withCreateTime(Instant.now()).build())
            .build();
    entityStore.put(legacy, false);
    Assertions.assertEquals(legacy.name(), policyManager.getPolicy(METALAKE, legacy.name()).name());
    Assertions.assertTrue(
        Arrays.asList(policyManager.listPolicies(METALAKE)).contains(legacy.name()));
    Assertions.assertTrue(policyManager.deletePolicy(METALAKE, legacy.name()));
  }

  @Test
  public void testAlterPolicy() {
    String policyName = "policy1" + UUID.randomUUID().toString().replace("-", "");
    Map<String, Object> customRules = ImmutableMap.of("rule1", 1, "rule2", "value2");
    PolicyContent content = PolicyContents.custom(customRules, SUPPORTS_OBJECT_TYPES, null);
    createCustomPolicy(METALAKE, policyName, content);

    // test rename policy
    String newName = "new_policy1" + UUID.randomUUID().toString().replace("-", "");
    PolicyChange rename = PolicyChange.rename(newName);
    PolicyEntity renamedPolicy = policyManager.alterPolicy(METALAKE, policyName, rename);

    Assertions.assertEquals(newName, renamedPolicy.name());
    Assertions.assertEquals(Policy.BuiltInType.CUSTOM, renamedPolicy.policyType());
    Assertions.assertNull(renamedPolicy.comment());
    Assertions.assertTrue(renamedPolicy.enabled());
    Assertions.assertEquals(content, renamedPolicy.content());

    // test change comment
    PolicyChange commentChange = PolicyChange.updateComment("new comment");
    PolicyEntity changedCommentPolicy =
        policyManager.alterPolicy(METALAKE, renamedPolicy.name(), commentChange);
    Assertions.assertEquals("new comment", changedCommentPolicy.comment());

    // test update content
    Map<String, Object> newCustomRules = ImmutableMap.of("rule3", 1, "rule4", "value2");
    PolicyContent newContent = PolicyContents.custom(newCustomRules, SUPPORTS_OBJECT_TYPES, null);
    PolicyChange contentChange = PolicyChange.updateContent("custom", newContent);
    PolicyEntity updatedContentPolicy =
        policyManager.alterPolicy(METALAKE, changedCommentPolicy.name(), contentChange);
    Assertions.assertEquals(newContent, updatedContentPolicy.content());

    // test wrong policy type
    PolicyChange typeChange = PolicyChange.updateContent("wrong_type", newContent);
    Exception e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> policyManager.alterPolicy(METALAKE, updatedContentPolicy.name(), typeChange));
    Assertions.assertEquals(
        "Unknown policy type: wrong_type, it should start with 'system_' or be 'custom'",
        e.getMessage());

    // test disable policy
    Assertions.assertDoesNotThrow(
        () -> policyManager.disablePolicy(METALAKE, renamedPolicy.name()));
    PolicyEntity disabledPolicy = policyManager.getPolicy(METALAKE, renamedPolicy.name());
    Assertions.assertFalse(disabledPolicy.enabled());

    // test enable policy
    Assertions.assertDoesNotThrow(() -> policyManager.enablePolicy(METALAKE, renamedPolicy.name()));
    PolicyEntity enabledPolicy = policyManager.getPolicy(METALAKE, renamedPolicy.name());
    Assertions.assertTrue(enabledPolicy.enabled());
  }

  @Test
  public void testCreateAndUpdateRejectMaskedJobOptionPlaceholder() {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent masked =
        compactionWithJobOptions(
            ImmutableMap.of(
                "s3.secret-access-key",
                HiddenPropertyMaskUtils.MASKED_VALUE,
                "spark.executor.memory",
                "2g"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.createPolicy(
                METALAKE, policyName, Policy.BuiltInType.ICEBERG_COMPACTION, null, true, masked));

    PolicyContent withSecret =
        compactionWithJobOptions(
            ImmutableMap.of("s3.secret-access-key", "plain-secret", "spark.executor.memory", "1g"));
    PolicyEntity created =
        policyManager.createPolicy(
            METALAKE, policyName, Policy.BuiltInType.ICEBERG_COMPACTION, null, true, withSecret);
    Assertions.assertEquals(withSecret, created.content());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE,
                policyName,
                PolicyChange.updateContent("system_iceberg_compaction", masked)));
    Assertions.assertEquals(withSecret, policyManager.getPolicy(METALAKE, policyName).content());
  }

  @Test
  public void testAlterBuiltInPolicyContent() {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    policyManager.createPolicy(
        METALAKE,
        policyName,
        Policy.BuiltInType.ICEBERG_COMPACTION,
        null,
        true,
        PolicyContents.icebergDataCompaction());

    // Adding a type not in the original set must be rejected.
    Set<MetadataObject.Type> withExtra =
        ImmutableSet.of(
            MetadataObject.Type.CATALOG,
            MetadataObject.Type.SCHEMA,
            MetadataObject.Type.TABLE,
            MetadataObject.Type.FILESET);
    PolicyContent addedType = PolicyContents.custom(ImmutableMap.of(), withExtra, null);
    IllegalArgumentException addEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                policyManager.alterPolicy(
                    METALAKE,
                    policyName,
                    PolicyChange.updateContent("system_iceberg_compaction", addedType)));
    Assertions.assertTrue(
        addEx.getMessage().contains("Policy content type mismatch"),
        "expected mismatch message, got: " + addEx.getMessage());
    // Format arguments must be substituted — neither placeholder should survive literally.
    Assertions.assertFalse(
        addEx.getMessage().contains("%s"),
        "format args were not substituted: " + addEx.getMessage());

    // Removing a type must equally be rejected.
    Set<MetadataObject.Type> withFewer =
        ImmutableSet.of(MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA);
    PolicyContent removedType = PolicyContents.custom(ImmutableMap.of(), withFewer, null);
    IllegalArgumentException removeEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                policyManager.alterPolicy(
                    METALAKE,
                    policyName,
                    PolicyChange.updateContent("system_iceberg_compaction", removedType)));
    Assertions.assertTrue(
        removeEx.getMessage().contains("Policy content type mismatch"),
        "expected mismatch message, got: " + removeEx.getMessage());
    Assertions.assertFalse(
        removeEx.getMessage().contains("%s"),
        "format args were not substituted: " + removeEx.getMessage());
  }

  @Test
  void testAttributeAllowlistsApplyOnlyToPolicyContentWrites() {
    Config config = new Config(false) {};
    config.set(Configs.OAUTH_USER_ATTRIBUTES, List.of("country"));
    config.set(Configs.OAUTH_REQUEST_ATTRIBUTES, List.of("client_id"));
    PolicyManager configured =
        new PolicyManager(idGenerator, entityStore, new PolicyAttributeAllowlists(config));
    String name = "attributes_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent row =
        PolicyContents.rowFilter(
            "(country STRING) RETURNS BOOLEAN -> country = user_attribute('country')");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.createPolicy(
                METALAKE, name, Policy.BuiltInType.ROW_FILTER, null, true, row));
    configured.createPolicy(METALAKE, name, Policy.BuiltInType.ROW_FILTER, null, true, row);
    Assertions.assertEquals(
        row,
        policyManager
            .alterPolicy(METALAKE, name, PolicyChange.updateComment("still readable"))
            .content());
    for (String call :
        new String[] {
          "user_attribute('Country')",
          "user_attribute('country_code')",
          "user_attribute('client_id')",
          "request_attribute('azp')",
          "request_attribute('country')"
        }) {
      PolicyContent invalid =
          PolicyContents.rowFilter(
              "() RETURNS BOOLEAN -> CASE WHEN TRUE THEN TRUE ELSE " + call + " = 'x' END");
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              configured.alterPolicy(
                  METALAKE, name, PolicyChange.updateContent("system_row_filter", invalid)));
    }
    Assertions.assertEquals(row, configured.getPolicy(METALAKE, name).content());
    PolicyContent mask =
        PolicyContents.columnMask(
            "(value STRING) RETURNS STRING -> CASE WHEN request_attribute('client_id') = 'portal' THEN value ELSE NULL END");
    configured.createPolicy(
        METALAKE, name + "_mask", Policy.BuiltInType.COLUMN_MASK, null, true, mask);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE, name + "_mask", PolicyChange.updateContent("system_column_mask", mask)));
  }

  @Test
  public void testCreateUpdateAndGetRowFilterPolicy() {
    String policyName = "row_filter_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent originalContent =
        PolicyContents.rowFilter("(region STRING) RETURNS BOOLEAN -> region = 'US'");

    PolicyEntity created =
        policyManager.createPolicy(
            METALAKE, policyName, Policy.BuiltInType.ROW_FILTER, null, true, originalContent);

    Assertions.assertEquals(originalContent, created.content());
    Assertions.assertEquals(
        ImmutableSet.of(MetadataObject.Type.TABLE), created.content().supportedObjectTypes());
    Assertions.assertEquals(
        originalContent, policyManager.getPolicy(METALAKE, policyName).content());

    PolicyContent updatedContent =
        PolicyContents.rowFilter("(region STRING) RETURNS BOOLEAN -> region = 'EU'");
    PolicyEntity updated =
        policyManager.alterPolicy(
            METALAKE, policyName, PolicyChange.updateContent("system_row_filter", updatedContent));

    Assertions.assertEquals(updatedContent, updated.content());
    Assertions.assertEquals(
        updatedContent, policyManager.getPolicy(METALAKE, policyName).content());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.createPolicy(
                METALAKE,
                "invalid_" + policyName,
                Policy.BuiltInType.ROW_FILTER,
                null,
                true,
                PolicyContents.rowFilter("(region STRING) RETURNS BOOLEAN -> region")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE,
                policyName,
                PolicyChange.updateContent(
                    "system_row_filter",
                    PolicyContents.rowFilter(
                        "(value STRING) RETURNS STRING -> replace_with_null(value)"))));
    Assertions.assertEquals(
        updatedContent, policyManager.getPolicy(METALAKE, policyName).content());
  }

  @Test
  public void testUnusedRowFilterParameterRejectedOnCreateAndUpdate() {
    String name = "unused_filter_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent invalid = PolicyContents.rowFilter("(region STRING) RETURNS BOOLEAN -> TRUE");
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                policyManager.createPolicy(
                    METALAKE, name, Policy.BuiltInType.ROW_FILTER, null, true, invalid));
    Assertions.assertTrue(error.getMessage().contains("REGION"));
    PolicyContent valid =
        PolicyContents.rowFilter("(region STRING) RETURNS BOOLEAN -> region = 'US'");
    policyManager.createPolicy(METALAKE, name, Policy.BuiltInType.ROW_FILTER, null, true, valid);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE, name, PolicyChange.updateContent("system_row_filter", invalid)));
    Assertions.assertEquals(valid, policyManager.getPolicy(METALAKE, name).content());
    Assertions.assertDoesNotThrow(
        () ->
            policyManager.createPolicy(
                METALAKE,
                name + "_constant",
                Policy.BuiltInType.ROW_FILTER,
                null,
                true,
                PolicyContents.rowFilter("() RETURNS BOOLEAN -> TRUE")));
  }

  @Test
  public void testRenameAndCommentUpdateDoNotRevalidateStoredRowFilter() throws IOException {
    String policyName = "stored_row_filter_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent storedContent =
        PolicyContents.rowFilter("() RETURNS BOOLEAN -> unsupported_function()");
    PolicyEntity storedPolicy =
        PolicyEntity.builder()
            .withId(new RandomIdGenerator().nextId())
            .withName(policyName)
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ROW_FILTER)
            .withEnabled(true)
            .withContent(storedContent)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    entityStore.put(storedPolicy, false /* overwritten */);

    String newName = "renamed_" + policyName;
    PolicyEntity renamed =
        Assertions.assertDoesNotThrow(
            () -> policyManager.alterPolicy(METALAKE, policyName, PolicyChange.rename(newName)));
    PolicyEntity commented =
        Assertions.assertDoesNotThrow(
            () ->
                policyManager.alterPolicy(
                    METALAKE, newName, PolicyChange.updateComment("stored policy")));

    Assertions.assertEquals(newName, commented.name());
    Assertions.assertEquals("stored policy", commented.comment());
    Assertions.assertEquals(storedContent, renamed.content());
    Assertions.assertEquals(storedContent, commented.content());
  }

  @Test
  public void testRenameDoesNotRevalidateLegacyCompactionRewriteOptions() throws IOException {
    String policyName = "legacy_compaction_" + UUID.randomUUID().toString().replace("-", "");
    // Constructed without content validate(); would fail rewriteOptions allowlist on create.
    PolicyContent legacyContent =
        PolicyContents.icebergDataCompaction(
            IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            ImmutableMap.of("no-such-option", "x"));
    PolicyEntity legacyPolicy =
        PolicyEntity.builder()
            .withId(new RandomIdGenerator().nextId())
            .withName(policyName)
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(legacyContent)
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .buildSkippingContentValidation();
    entityStore.put(legacyPolicy, false /* overwritten */);

    String newName = "renamed_" + policyName;
    PolicyEntity renamed =
        Assertions.assertDoesNotThrow(
            () -> policyManager.alterPolicy(METALAKE, policyName, PolicyChange.rename(newName)));
    Assertions.assertEquals(newName, renamed.name());
    Assertions.assertEquals(legacyContent, renamed.content());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE,
                newName,
                PolicyChange.updateContent(
                    "system_iceberg_compaction",
                    PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        1L,
                        ImmutableMap.of("no-such-option", "y")))));
  }

  @Test
  public void testCreateUpdateAndGetColumnMaskPolicy() {
    String policyName = "column_mask_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent originalContent =
        PolicyContents.columnMask("(value STRING) RETURNS STRING -> show_last_4(value)");

    PolicyEntity created =
        policyManager.createPolicy(
            METALAKE, policyName, Policy.BuiltInType.COLUMN_MASK, null, true, originalContent);

    Assertions.assertEquals(originalContent, created.content());
    Assertions.assertEquals(
        originalContent, policyManager.getPolicy(METALAKE, policyName).content());

    PolicyContent updatedContent =
        PolicyContents.columnMask("(value STRING) RETURNS STRING -> replace_with_null(value)");
    PolicyEntity updated =
        policyManager.alterPolicy(
            METALAKE, policyName, PolicyChange.updateContent("system_column_mask", updatedContent));

    Assertions.assertEquals(updatedContent, updated.content());
    Assertions.assertEquals(
        updatedContent, policyManager.getPolicy(METALAKE, policyName).content());

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.createPolicy(
                METALAKE,
                "invalid_" + policyName,
                Policy.BuiltInType.COLUMN_MASK,
                null,
                true,
                PolicyContents.columnMask("(value STRING) RETURNS STRING -> unknown(value)")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.alterPolicy(
                METALAKE,
                policyName,
                PolicyChange.updateContent(
                    "system_column_mask",
                    PolicyContents.columnMask("() RETURNS BOOLEAN -> TRUE"))));
    Assertions.assertEquals(
        updatedContent, policyManager.getPolicy(METALAKE, policyName).content());
  }

  @Test
  public void testDeletePolicy() {
    String policyName = "policy1" + UUID.randomUUID().toString().replace("-", "");
    Map<String, Object> customRules = ImmutableMap.of("rule1", 1, "rule2", "value2");
    PolicyContent content = PolicyContents.custom(customRules, SUPPORTS_OBJECT_TYPES, null);
    createCustomPolicy(METALAKE, policyName, content);

    // delete the policy
    Assertions.assertTrue(() -> policyManager.deletePolicy(METALAKE, policyName));

    // verify the policy is deleted
    Exception e =
        Assertions.assertThrows(
            NoSuchPolicyException.class, () -> policyManager.getPolicy(METALAKE, policyName));
    Assertions.assertEquals(
        "Policy with name "
            + policyName
            + " under metalake metalake_for_policy_test does not exist",
        e.getMessage());

    // delete a non-existent policy
    Assertions.assertFalse(() -> policyManager.deletePolicy(METALAKE, "non_existent_policy"));
  }

  @Test
  public void testListPoliciesForMetadataObject() {
    Map<String, Object> customRules = ImmutableMap.of("rule1", 1, "rule2", "value2");
    PolicyContent content = PolicyContents.custom(customRules, SUPPORTS_OBJECT_TYPES, null);
    String policyName1 = "policy1" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy1 = createCustomPolicy(METALAKE, policyName1, content);
    String policyName2 = "policy2" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy2 = createCustomPolicy(METALAKE, policyName2, content);
    String policyName3 = "policy3" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy3 = createCustomPolicy(METALAKE, policyName3, content);

    MetadataObject catalogObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofCatalog(METALAKE, CATALOG), Entity.EntityType.CATALOG);
    MetadataObject schemaObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA), Entity.EntityType.SCHEMA);
    MetadataObject tableObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, TABLE), Entity.EntityType.TABLE);

    associatePolicyThroughTag(policy1, catalogObject);
    associatePolicyThroughTag(policy2, schemaObject);
    associatePolicyThroughTag(policy3, tableObject);

    String[] policies = policyManager.listPoliciesForMetadataObject(METALAKE, catalogObject);
    Assertions.assertEquals(1, policies.length);
    Assertions.assertEquals(ImmutableSet.of(policyName1), ImmutableSet.copyOf(policies));

    PolicyEntity[] policiesInfo =
        policyManager.listPolicyInfosForMetadataObject(METALAKE, catalogObject);
    Assertions.assertEquals(1, policiesInfo.length);
    Assertions.assertEquals(ImmutableSet.of(policy1), ImmutableSet.copyOf(policiesInfo));

    String[] policies1 = policyManager.listPoliciesForMetadataObject(METALAKE, schemaObject);
    Assertions.assertEquals(2, policies1.length);
    Assertions.assertEquals(
        ImmutableSet.of(policyName1, policyName2), ImmutableSet.copyOf(policies1));

    PolicyEntity[] policiesInfo1 =
        policyManager.listPolicyInfosForMetadataObject(METALAKE, schemaObject);
    Assertions.assertEquals(2, policiesInfo1.length);
    Assertions.assertEquals(ImmutableSet.of(policy1, policy2), ImmutableSet.copyOf(policiesInfo1));

    String[] policies2 = policyManager.listPoliciesForMetadataObject(METALAKE, tableObject);
    Assertions.assertEquals(3, policies2.length);
    Assertions.assertEquals(
        ImmutableSet.of(policyName1, policyName2, policyName3), ImmutableSet.copyOf(policies2));

    PolicyEntity[] policiesInfo2 =
        policyManager.listPolicyInfosForMetadataObject(METALAKE, tableObject);
    Assertions.assertEquals(3, policiesInfo2.length);
    Assertions.assertEquals(
        ImmutableSet.of(policy1, policy2, policy3), ImmutableSet.copyOf(policiesInfo2));

    MetadataObject columnObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofColumn(METALAKE, CATALOG, SCHEMA, TABLE, COLUMN),
            Entity.EntityType.COLUMN);
    associatePolicyThroughTag(policy1, columnObject);
    Map<MetadataObject, PolicyEntity[]> batched =
        policyManager.listPolicyInfosForMetadataObjects(
            METALAKE, List.of(tableObject, columnObject));
    Assertions.assertEquals(3, batched.get(tableObject).length);
    Assertions.assertEquals(3, batched.get(columnObject).length);
    Assertions.assertFalse(
        Arrays.stream(batched.get(columnObject))
            .filter(policy -> policy.name().equals(policy1.name()))
            .findFirst()
            .orElseThrow()
            .inherited()
            .orElseThrow());
    Assertions.assertEquals(
        ImmutableSet.copyOf(policyManager.listPolicyInfosForMetadataObject(METALAKE, columnObject)),
        ImmutableSet.copyOf(batched.get(columnObject)));

    // List policies for non-existent metadata object
    MetadataObject nonExistentObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofCatalog(METALAKE, "non_existent_catalog"),
            Entity.EntityType.CATALOG);
    Throwable e =
        Assertions.assertThrows(
            NotFoundException.class,
            () -> policyManager.listPoliciesForMetadataObject(METALAKE, nonExistentObject));
    Assertions.assertTrue(
        e.getMessage().contains("non_existent_catalog"), "Actual message: " + e.getMessage());
  }

  @Test
  void testInvalidPolicyLookupTargets() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> policyManager.listPolicyInfosForMetadataObject(METALAKE, null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> policyManager.listPolicyInfosForMetadataObjects(METALAKE, null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            policyManager.listPolicyInfosForMetadataObjects(
                METALAKE, Collections.singletonList(null)));

    // Unsupported object types (e.g. TAG) are rejected with IllegalArgumentException instead of
    // throwing a ClassCastException from TAG_METADATA_OBJECT_REL.
    MetadataObject tagObject = MetadataObjects.of(null, "sales_tag", MetadataObject.Type.TAG);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> policyManager.listPolicyInfosForMetadataObject(METALAKE, tagObject));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> policyManager.listPolicyInfosForMetadataObjects(METALAKE, List.of(tagObject)));
  }

  @ParameterizedTest
  @EnumSource(
      value = Entity.EntityType.class,
      names = {"SCHEMA", "TABLE", "COLUMN", "VIEW", "FUNCTION"})
  void testPolicyLookupsNormalizeNames(Entity.EntityType type) {
    NameIdentifier identifier;
    switch (type) {
      case SCHEMA:
        identifier = NameIdentifier.of(METALAKE, CATALOG, SCHEMA);
        break;
      case COLUMN:
        identifier = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, TABLE, COLUMN);
        break;
      default:
        String name =
            type == Entity.EntityType.VIEW
                ? VIEW
                : type == Entity.EntityType.FUNCTION ? FUNCTION : TABLE;
        identifier = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, name);
    }
    MetadataObject canonical = NameIdentifierUtil.toMetadataObject(identifier, type);
    MetadataObject request =
        MetadataObjects.parse(
            CATALOG + canonical.fullName().substring(CATALOG.length()).toUpperCase(Locale.ROOT),
            canonical.type());
    MetadataObject parent =
        type == Entity.EntityType.SCHEMA
            ? MetadataObjects.of(null, CATALOG, MetadataObject.Type.CATALOG)
            : MetadataObjects.of(CATALOG, SCHEMA, MetadataObject.Type.SCHEMA);
    associatePolicyThroughTag(createNormalizationPolicy("inherited_policy"), parent);
    associatePolicyThroughTag(createNormalizationPolicy("direct_policy"), canonical);
    useCaseInsensitiveNames();

    assertPolicyResults(
        List.of(request, canonical), Map.of("inherited_policy", true, "direct_policy", false));
  }

  @Test
  void testPolicyLookupsPreserveQuotedNames() {
    MetadataObject schema = MetadataObjects.of(CATALOG, SCHEMA, MetadataObject.Type.SCHEMA);
    associatePolicyThroughTag(createNormalizationPolicy("quoted_policy"), schema);
    Capability quoteAware =
        new Capability() {
          @Override
          public String normalizeName(Scope scope, String name) {
            return name.startsWith("\"") && name.endsWith("\"")
                ? name.substring(1, name.length() - 1)
                : name.toUpperCase(Locale.ROOT);
          }
        };
    when(backendCatalog.capability()).thenReturn(quoteAware);
    NameIdentifier quoted =
        NameIdentifier.of(METALAKE, CATALOG, "\"" + SCHEMA + "\"", "\"" + TABLE + "\"");
    when(tableDispatcher.tableExists(any()))
        .thenAnswer(invocation -> quoted.equals(invocation.getArgument(0)));

    assertPolicyResults(
        List.of(NameIdentifierUtil.toMetadataObject(quoted, Entity.EntityType.TABLE)),
        Map.of("quoted_policy", true));
  }

  @Test
  void testPolicyLookupsUseCustomUppercaseNormalization() throws IOException {
    NameIdentifier table = putNormalizationTable("UPPER_TABLE", "col");
    MetadataObject canonical = NameIdentifierUtil.toMetadataObject(table, Entity.EntityType.TABLE);
    try {
      associatePolicyThroughTag(createNormalizationPolicy("uppercase_policy"), canonical);
      when(backendCatalog.capability())
          .thenReturn(
              new Capability() {
                @Override
                public String normalizeName(Scope scope, String name) {
                  return scope == Scope.TABLE ? name.toUpperCase(Locale.ROOT) : name;
                }
              });
      MetadataObject request =
          MetadataObjects.of(CATALOG + "." + SCHEMA, "upper_table", MetadataObject.Type.TABLE);

      assertPolicyResults(List.of(request, canonical), Map.of("uppercase_policy", false));
    } finally {
      entityStore.delete(table, Entity.EntityType.TABLE);
    }
  }

  @Test
  void testPolicyLookupsResolvePhysicalTableAndExactStoredColumn() throws IOException {
    NameIdentifier table = putNormalizationTable("physical_table", "ExactColumn");
    MetadataObject canonicalTable =
        NameIdentifierUtil.toMetadataObject(table, Entity.EntityType.TABLE);
    MetadataObject canonicalColumn =
        MetadataObjects.of(canonicalTable.fullName(), "ExactColumn", MetadataObject.Type.COLUMN);
    try {
      associatePolicyThroughTag(createNormalizationPolicy("table_policy"), canonicalTable);
      associatePolicyThroughTag(createNormalizationPolicy("column_policy"), canonicalColumn);
      useCaseInsensitiveNames();
      CatalogOperations ops =
          mock(
              CatalogOperations.class,
              Mockito.withSettings().extraInterfaces(SupportsTableNameResolution.class));
      Mockito.doReturn(ops).when(backendCatalog).ops();
      when(((SupportsTableNameResolution) ops).resolveTableName(any()))
          .thenAnswer(
              invocation -> {
                NameIdentifier ident = invocation.getArgument(0);
                return ident.name().equals("table_alias") ? table : ident;
              });
      MetadataObject requestedTable =
          MetadataObjects.of(
              CATALOG + "." + SCHEMA.toUpperCase(Locale.ROOT),
              "TABLE_ALIAS",
              MetadataObject.Type.TABLE);
      MetadataObject requestedColumn =
          MetadataObjects.of(requestedTable.fullName(), "ExactColumn", MetadataObject.Type.COLUMN);

      assertPolicyResults(List.of(requestedTable, canonicalTable), Map.of("table_policy", false));
      assertPolicyResults(
          List.of(requestedColumn, canonicalColumn),
          Map.of("table_policy", true, "column_policy", false));
    } finally {
      entityStore.delete(table, Entity.EntityType.TABLE);
    }
  }

  @Test
  void testPolicyLookupsPreserveCaseSensitiveNamesAndResolutionFailures() {
    MetadataObject canonical =
        MetadataObjects.of(CATALOG + "." + SCHEMA, TABLE, MetadataObject.Type.TABLE);
    associatePolicyThroughTag(createNormalizationPolicy("case_sensitive_policy"), canonical);
    MetadataObject wrongCase =
        MetadataObjects.of(
            CATALOG + "." + SCHEMA, TABLE.toUpperCase(Locale.ROOT), MetadataObject.Type.TABLE);
    Assertions.assertThrows(
        NoSuchMetadataObjectException.class,
        () -> policyManager.listPolicyInfosForMetadataObject(METALAKE, wrongCase));
    Assertions.assertThrows(
        NoSuchMetadataObjectException.class,
        () -> policyManager.listPolicyInfosForMetadataObjects(METALAKE, List.of(wrongCase)));
    assertPolicyResults(List.of(canonical), Map.of("case_sensitive_policy", false));

    CatalogOperations ops =
        mock(
            CatalogOperations.class,
            Mockito.withSettings().extraInterfaces(SupportsTableNameResolution.class));
    Mockito.doReturn(ops).when(backendCatalog).ops();
    IllegalStateException failure = new IllegalStateException("source unavailable");
    when(((SupportsTableNameResolution) ops).resolveTableName(any())).thenThrow(failure);
    RuntimeException single =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> policyManager.listPolicyInfosForMetadataObject(METALAKE, canonical));
    RuntimeException batch =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> policyManager.listPolicyInfosForMetadataObjects(METALAKE, List.of(canonical)));
    Assertions.assertSame(failure, single.getCause());
    Assertions.assertSame(failure, batch.getCause());
  }

  @Test
  void testDisabledPoliciesAreExcludedFromNormalizedResults() {
    MetadataObject table =
        MetadataObjects.of(CATALOG + "." + SCHEMA, TABLE, MetadataObject.Type.TABLE);
    PolicyEntity policy = createNormalizationPolicy("disabled_normalized_policy");
    associatePolicyThroughTag(policy, table);
    policyManager.disablePolicy(METALAKE, policy.name());
    useCaseInsensitiveNames();
    MetadataObject request =
        MetadataObjects.of(
            CATALOG + "." + SCHEMA.toUpperCase(Locale.ROOT),
            TABLE.toUpperCase(Locale.ROOT),
            MetadataObject.Type.TABLE);

    assertPolicyResults(List.of(request, table), Map.of());
  }

  @Test
  public void testDisabledPoliciesAreExcludedFromMetadataObjectResults() {
    PolicyContent content =
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null);
    String policyName = "disabled_tag_" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy =
        policyManager.createPolicy(
            METALAKE, policyName, Policy.BuiltInType.CUSTOM, null, false, content);
    MetadataObject tableObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, TABLE), Entity.EntityType.TABLE);

    associatePolicyThroughTag(policy, tableObject);
    Assertions.assertEquals(
        0, policyManager.listPolicyInfosForMetadataObject(METALAKE, tableObject).length);

    policyManager.enablePolicy(METALAKE, policy.name());
    Assertions.assertArrayEquals(
        new String[] {policy.name()},
        policyManager.listPoliciesForMetadataObject(METALAKE, tableObject));
  }

  @Test
  public void testChildTagValueOverridesParentPolicySelector() {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy =
        createCustomPolicy(
            METALAKE,
            policyName,
            PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null));
    String tagName = "tag_" + UUID.randomUUID().toString().replace("-", "");
    tagManager.createTag(METALAKE, tagName, null, null);
    tagManager.addPolicyForTag(METALAKE, tagName, policy.name(), TagValueSelector.of("finance"));

    MetadataObject schemaObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofSchema(METALAKE, CATALOG, SCHEMA), Entity.EntityType.SCHEMA);
    MetadataObject tableObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofTable(METALAKE, CATALOG, SCHEMA, TABLE), Entity.EntityType.TABLE);
    tagManager.associateTagValuesForMetadataObject(
        METALAKE, schemaObject, new TagValue[] {TagValue.of(tagName, "finance")}, null);
    tagManager.associateTagValuesForMetadataObject(
        METALAKE, tableObject, new TagValue[] {TagValue.of(tagName, "risk")}, null);

    Assertions.assertArrayEquals(
        new PolicyEntity[] {policy},
        policyManager.listPolicyInfosForMetadataObject(METALAKE, schemaObject));
    Assertions.assertEquals(
        0, policyManager.listPolicyInfosForMetadataObject(METALAKE, tableObject).length);
    useCaseInsensitiveNames();
    MetadataObject request =
        MetadataObjects.of(
            CATALOG + "." + SCHEMA.toUpperCase(Locale.ROOT),
            TABLE.toUpperCase(Locale.ROOT),
            MetadataObject.Type.TABLE);
    assertPolicyResults(List.of(request, tableObject), Map.of());
  }

  @Test
  public void testPolicyOperationsDoNotWaitForMetalakeTreeLock() throws Exception {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent content =
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null);

    // A metalake WRITE lock covers every policy below it. Policy operations are fenced by the
    // entity store, so none of them may wait for it.
    try (TreeLockTestSupport.HeldLock metalakeWriter =
        TreeLockTestSupport.HeldLock.acquire(NameIdentifier.of(METALAKE), LockType.WRITE)) {
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> createCustomPolicy(METALAKE, policyName, content));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> policyManager.getPolicy(METALAKE, policyName));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> policyManager.listPolicyInfos(METALAKE));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> policyManager.disablePolicy(METALAKE, policyName));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter,
          () ->
              policyManager.alterPolicy(
                  METALAKE, policyName, PolicyChange.updateComment("changed")));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> policyManager.listTagAssociationsForPolicy(METALAKE, policyName));
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          metalakeWriter, () -> policyManager.deletePolicy(METALAKE, policyName));
    }
  }

  @Test
  void testOnlyPolicyStateTransitionsAppendChangeLogs() {
    String name = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity policy =
        createCustomPolicy(
            METALAKE,
            name,
            PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null));
    long before =
        SessionUtils.doWithCommitAndFetchResult(
            EntityChangeLogMapper.class, EntityChangeLogMapper::selectMaxChangeId);

    policyManager.disablePolicy(METALAKE, name);
    long disabled = assertSinglePolicyAlter(before, policy.nameIdentifier());
    policyManager.disablePolicy(METALAKE, name);
    Assertions.assertTrue(policyChangesSince(disabled).isEmpty());

    policyManager.enablePolicy(METALAKE, name);
    long enabled = assertSinglePolicyAlter(disabled, policy.nameIdentifier());
    policyManager.enablePolicy(METALAKE, name);
    Assertions.assertTrue(policyChangesSince(enabled).isEmpty());
  }

  @Test
  void testEnableAndDisableIgnoreStalePolicyCache() throws IOException {
    String name = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyEntity enabled =
        createCustomPolicy(
            METALAKE,
            name,
            PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null));
    policyManager.disablePolicy(METALAKE, name);
    PolicyEntity disabled = policyManager.getPolicy(METALAKE, name);
    EntityStore peer = Mockito.spy(entityStore);
    NameIdentifier ident = NameIdentifierUtil.ofPolicy(METALAKE, name);
    PolicyManager peerManager = new PolicyManager(new RandomIdGenerator(), peer);

    Mockito.doReturn(enabled).when(peer).get(ident, Entity.EntityType.POLICY, PolicyEntity.class);
    peerManager.enablePolicy(METALAKE, name);
    Assertions.assertTrue(policyManager.getPolicy(METALAKE, name).enabled());

    Mockito.doReturn(disabled).when(peer).get(ident, Entity.EntityType.POLICY, PolicyEntity.class);
    peerManager.disablePolicy(METALAKE, name);
    PolicyEntity stored = policyManager.getPolicy(METALAKE, name);
    Assertions.assertFalse(stored.enabled());
    peerManager.disablePolicy(METALAKE, name);
    Assertions.assertEquals(
        stored.auditInfo(), policyManager.getPolicy(METALAKE, name).auditInfo());
  }

  @Test
  public void testChangePolicyEnabledStateReportsPolicyDroppedBeforeUpdate() throws IOException {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    createCustomPolicy(
        METALAKE,
        policyName,
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null));
    EntityStore racingStore = Mockito.spy(entityStore);
    NoSuchEntityException dropped =
        new NoSuchEntityException("policy %s was dropped concurrently", policyName);
    Mockito.doThrow(dropped)
        .when(racingStore)
        .update(
            Mockito.eq(NameIdentifierUtil.ofPolicy(METALAKE, policyName)),
            Mockito.eq(PolicyEntity.class),
            Mockito.eq(Entity.EntityType.POLICY),
            Mockito.any());
    PolicyManager racingManager = new PolicyManager(new RandomIdGenerator(), racingStore);

    NoSuchPolicyException e =
        Assertions.assertThrows(
            NoSuchPolicyException.class, () -> racingManager.disablePolicy(METALAKE, policyName));
    Assertions.assertSame(dropped, e.getCause());
  }

  @Test
  public void testConcurrentCreatePolicyHasOneWinner() throws Exception {
    String policyName = "policy_" + UUID.randomUUID().toString().replace("-", "");
    PolicyContent content =
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null);

    List<Object> outcomes =
        RaceTestUtils.runTogether(8, () -> createCustomPolicy(METALAKE, policyName, content));

    Assertions.assertEquals(1, outcomes.stream().filter(o -> o instanceof PolicyEntity).count());
    outcomes.stream()
        .filter(o -> !(o instanceof PolicyEntity))
        .forEach(o -> Assertions.assertInstanceOf(PolicyAlreadyExistsException.class, o));
    Assertions.assertEquals(policyName, policyManager.getPolicy(METALAKE, policyName).name());
  }

  private static void useCaseInsensitiveNames() {
    when(backendCatalog.capability())
        .thenReturn(
            new Capability() {
              @Override
              public CapabilityResult caseSensitiveOnName(Scope scope) {
                return CapabilityResult.unsupported("case insensitive");
              }
            });
  }

  private static void assertPolicyResults(
      List<MetadataObject> requests, Map<String, Boolean> expected) {
    Map<MetadataObject, PolicyEntity[]> batch =
        policyManager.listPolicyInfosForMetadataObjects(METALAKE, requests);
    Assertions.assertEquals(requests, List.copyOf(batch.keySet()));
    for (MetadataObject request : requests) {
      for (PolicyEntity[] policies :
          List.of(
              policyManager.listPolicyInfosForMetadataObject(METALAKE, request),
              batch.get(request))) {
        Map<String, Boolean> actual =
            Arrays.stream(policies)
                .collect(
                    Collectors.toMap(
                        PolicyEntity::name, policy -> policy.inherited().orElseThrow()));
        Assertions.assertEquals(expected, actual);
      }
    }
  }

  private static PolicyContent compactionWithJobOptions(Map<String, String> jobOptions) {
    IcebergDataCompactionContent defaults =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    return PolicyContents.icebergDataCompaction(
        defaults.targetFileSizeBytes(),
        defaults.tolerance(),
        defaults.minDeleteFileNumber(),
        defaults.dataFileMseWeight(),
        defaults.deleteFileNumberWeight(),
        defaults.maxPartitionNum(),
        defaults.rewriteStrategy(),
        defaults.sortOrder(),
        defaults.rewriteOptions(),
        null,
        null,
        null,
        null,
        jobOptions,
        null);
  }

  private PolicyEntity createNormalizationPolicy(String name) {
    return createCustomPolicy(
        METALAKE,
        name,
        PolicyContents.custom(ImmutableMap.of("rule", "value"), SUPPORTS_OBJECT_TYPES, null));
  }

  private static NameIdentifier putNormalizationTable(String tableName, String columnName)
      throws IOException {
    AuditInfo audit = AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    ColumnEntity column =
        ColumnEntity.builder()
            .withId(idGenerator.nextId())
            .withName(columnName)
            .withPosition(0)
            .withDataType(Types.IntegerType.get())
            .withNullable(true)
            .withAutoIncrement(false)
            .withAuditInfo(audit)
            .build();
    NameIdentifier ident = NameIdentifier.of(METALAKE, CATALOG, SCHEMA, tableName);
    entityStore.put(
        TableEntity.builder()
            .withId(idGenerator.nextId())
            .withName(tableName)
            .withNamespace(ident.namespace())
            .withColumns(Lists.newArrayList(column))
            .withAuditInfo(audit)
            .build(),
        false);
    return ident;
  }

  private PolicyEntity createCustomPolicy(
      String metalakeName, String policyName, PolicyContent policyContent) {
    return policyManager.createPolicy(
        metalakeName, policyName, Policy.BuiltInType.CUSTOM, null, true, policyContent);
  }

  private void associatePolicyThroughTag(PolicyEntity policy, MetadataObject metadataObject) {
    String tagName = "tag_" + UUID.randomUUID().toString().replace("-", "");
    tagManager.createTag(METALAKE, tagName, null, null);
    tagManager.addPolicyForTag(METALAKE, tagName, policy.name(), AllValuesSelector.get());
    tagManager.associateTagsForMetadataObject(
        METALAKE, metadataObject, new String[] {tagName}, null);
  }

  private static long assertSinglePolicyAlter(long before, NameIdentifier ident) {
    List<EntityChangeRecord> changes = policyChangesSince(before);
    Assertions.assertEquals(1, changes.size());
    EntityChangeRecord change = changes.get(0);
    Assertions.assertEquals(Entity.EntityType.POLICY.name(), change.getEntityType());
    Assertions.assertEquals(ident.toString(), change.getFullName());
    Assertions.assertEquals(OperateType.ALTER, change.getOperateType());
    return change.getId();
  }

  private static List<EntityChangeRecord> policyChangesSince(long id) {
    return SessionUtils.doWithCommitAndFetchResult(
        EntityChangeLogMapper.class, mapper -> mapper.selectEntityChanges(id, 2));
  }
}
