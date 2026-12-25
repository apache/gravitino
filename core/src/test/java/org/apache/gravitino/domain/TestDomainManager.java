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
package org.apache.gravitino.domain;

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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationUpdate;
import org.apache.gravitino.SupportsDomainOperations.LockedDomainState;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogTestUtils;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.BackingTagAlreadyBoundException;
import org.apache.gravitino.exceptions.DomainAlreadyExistsException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NonEmptyDomainException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.tag.TagValueConstraint;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestDomainManager {

  private static final String METALAKE = "metalake_for_domain_test";
  private static final String JDBC_STORE_PATH =
      "/tmp/gravitino_jdbc_entityStore_" + UUID.randomUUID().toString().replace("-", "");
  private static final String DB_DIR = JDBC_STORE_PATH + "/testdb";

  private static CatalogManager previousCatalogManager;
  private static EntityStore entityStore;
  private static DomainDispatcher domainManager;

  @BeforeAll
  public static void setUp() throws IllegalAccessException, IOException {
    previousCatalogManager =
        (CatalogManager) FieldUtils.readField(GravitinoEnv.getInstance(), "catalogManager", true);
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    BaseCatalog<?> catalog = Mockito.mock(BaseCatalog.class);
    CatalogTestUtils.mockDoWithCatalog(catalogManager, catalog);
    Mockito.when(catalog.capability()).thenReturn(Capability.DEFAULT);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    IdGenerator idGenerator = new RandomIdGenerator();
    Config config = mockConfig();
    entityStore = EntityStoreFactory.createEntityStore(config);
    entityStore.initialize(config);
    domainManager = new DomainNormalizeDispatcher(new DomainManager(idGenerator, entityStore));

    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalDomainDispatcher", domainManager, true);

    BaseMetalake metalake =
        BaseMetalake.builder()
            .withId(idGenerator.nextId())
            .withName(METALAKE)
            .withVersion(SchemaVersion.V_0_1)
            .withComment("Test metalake")
            .withAuditInfo(
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
            .build();
    entityStore.put(metalake, false /* overwritten */);
  }

  @AfterAll
  public static void tearDown() throws IOException, IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "internalDomainDispatcher", null, true);
    if (entityStore != null) {
      entityStore.close();
      entityStore = null;
    }
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "catalogManager", previousCatalogManager, true);
    FileUtils.deleteDirectory(new File(JDBC_STORE_PATH));
  }

  @AfterEach
  public void cleanUp() throws IOException {
    DomainEntity[] domains =
        Arrays.stream(domainManager.listDomainInfos(METALAKE))
            .filter(domain -> !Domain.GENERAL.equals(domain.name()))
            .toArray(DomainEntity[]::new);
    // Only drafts can be deleted. Sub-domains first, since a domain with published sub-domains
    // cannot be unpublished and a domain with sub-domains cannot be deleted.
    Arrays.stream(domains)
        .filter(domain -> domain.parent().isPresent())
        .forEach(domain -> domainManager.unpublishDomain(METALAKE, domain.name()));
    Arrays.stream(domains)
        .filter(domain -> !domain.parent().isPresent())
        .forEach(domain -> domainManager.unpublishDomain(METALAKE, domain.name()));
    Arrays.stream(domains)
        .filter(domain -> domain.parent().isPresent())
        .forEach(domain -> domainManager.deleteDomain(METALAKE, domain.name()));
    Arrays.stream(domains)
        .filter(domain -> !domain.parent().isPresent())
        .forEach(domain -> domainManager.deleteDomain(METALAKE, domain.name()));
    for (TagEntity tag :
        entityStore.list(NamespaceUtil.ofTag(METALAKE), TagEntity.class, Entity.EntityType.TAG)) {
      entityStore.delete(
          tag.nameIdentifier(), Entity.EntityType.TAG, (bindings, assignments) -> {});
    }
  }

  /** Verifies stored descendant-schema expansion, prefix boundaries and nearest overrides. */
  @ParameterizedTest
  @ValueSource(strings = {":", "::"})
  public void testHierarchicalSchemaMembership(String separator) throws Exception {
    IdGenerator previousGenerator = GravitinoEnv.getInstance().idGenerator();
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "idGenerator", RandomIdGenerator.INSTANCE, true);
    String catalogName = "hierarchical_membership_catalog";
    AuditInfo audit = AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    CatalogEntity catalog =
        CatalogEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(catalogName)
            .withNamespace(Namespace.of(METALAKE))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withAuditInfo(audit)
            .build();
    try (MockedStatic<HierarchicalSchemaUtil> hierarchy =
        Mockito.mockStatic(HierarchicalSchemaUtil.class, Mockito.CALLS_REAL_METHODS)) {
      hierarchy.when(HierarchicalSchemaUtil::schemaSeparator).thenReturn(separator);
      entityStore.put(catalog);
      String rootSchema = "a_%";
      String nestedSchema = rootSchema + separator + "b";
      for (String schemaName : Arrays.asList(nestedSchema, "aX%" + separator + "b")) {
        entityStore.put(
            SchemaEntity.builder()
                .withId(RandomIdGenerator.INSTANCE.nextId())
                .withName(schemaName)
                .withNamespace(Namespace.of(METALAKE, catalogName))
                .withAuditInfo(audit)
                .build());
        entityStore.put(
            TableEntity.builder()
                .withId(RandomIdGenerator.INSTANCE.nextId())
                .withName("trades")
                .withNamespace(Namespace.of(METALAKE, catalogName, schemaName))
                .withColumns(Collections.emptyList())
                .withAuditInfo(audit)
                .build());
      }
      List<SchemaEntity> descendants =
          entityStore.listDescendantSchemas(NameIdentifier.of(METALAKE, catalogName, rootSchema));
      Assertions.assertEquals(1, descendants.size());
      Assertions.assertEquals(nestedSchema, descendants.get(0).name());
      createTag("dept", TagValueConstraint.anyValue());
      domainManager.createDomain(
          METALAKE, "Finance", null, null, TagValue.of("dept", "finance"), false);
      domainManager.createDomain(METALAKE, "HR", null, null, TagValue.of("dept", "hr"), false);
      assignMembershipTag(
          NameIdentifier.of(METALAKE, catalogName, rootSchema),
          Entity.EntityType.SCHEMA,
          "dept",
          "finance");
      MetadataObject leaf =
          MetadataObjects.parse(
              catalogName + "." + nestedSchema + ".trades", MetadataObject.Type.TABLE);
      try (MockedStatic<MetadataObjectUtil> objects =
          Mockito.mockStatic(MetadataObjectUtil.class, Mockito.CALLS_REAL_METHODS)) {
        objects
            .when(() -> MetadataObjectUtil.checkMetadataObject(METALAKE, leaf))
            .thenAnswer(call -> null);
        DomainMemberFilter filter =
            DomainMemberFilter.builder()
                .withExpand(true)
                .withTypes(MetadataObject.Type.TABLE)
                .build();
        DomainMember[] members = domainManager.listMembers(METALAKE, "Finance", filter);
        Assertions.assertEquals(1, members.length);
        Assertions.assertEquals(leaf, members[0].object());
        Assertions.assertEquals(
            "Finance", domainManager.listDomainsForMetadataObject(METALAKE, leaf)[0].name());
        assignMembershipTag(
            NameIdentifier.of(METALAKE, catalogName, nestedSchema),
            Entity.EntityType.SCHEMA,
            "dept",
            "hr");
        Assertions.assertEquals(0, domainManager.listMembers(METALAKE, "Finance", filter).length);
        Assertions.assertEquals(
            "HR", domainManager.listDomainsForMetadataObject(METALAKE, leaf)[0].name());
      }
    } finally {
      entityStore.delete(catalog.nameIdentifier(), Entity.EntityType.CATALOG, true);
      FieldUtils.writeField(GravitinoEnv.getInstance(), "idGenerator", previousGenerator, true);
    }
  }

  /**
   * Verifies invalid names cannot be persisted through creation or renaming.
   *
   * @param name The invalid domain name.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "*",
        "SyStEm",
        "-start",
        "a.b",
        "a/b",
        "A ",
        "财务",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      })
  public void testInvalidDomainNamesAreRejectedBeforeWrite(String name) {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, name, null, null, TagValue.noValue("reserved-tag"), true));
    Assertions.assertArrayEquals(
        new String[] {Domain.GENERAL}, domainManager.listDomains(METALAKE));
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.alterDomain(METALAKE, "Finance", DomainChange.rename(name)));
    Assertions.assertEquals("Finance", domainManager.getDomain(METALAKE, "Finance").name());
    Assertions.assertEquals(
        ImmutableSet.of(Domain.GENERAL, "Finance"),
        ImmutableSet.copyOf(domainManager.listDomains(METALAKE)));
  }

  /**
   * Verifies invalid new backing-tag names leave neither a domain nor a tag in storage.
   *
   * @param tagName The invalid backing-tag name.
   * @throws IOException If checking storage fails.
   */
  @ParameterizedTest
  @ValueSource(strings = {"finance.v1", "*"})
  public void testInvalidNewBackingTagNamesAreRejectedBeforeWrite(String tagName)
      throws IOException {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Rejected", null, null, TagValue.noValue(tagName), true));
    Assertions.assertFalse(
        entityStore.exists(
            NameIdentifierUtil.ofDomain(METALAKE, "Rejected"), Entity.EntityType.DOMAIN));
    Assertions.assertFalse(
        entityStore.exists(NameIdentifierUtil.ofTag(METALAKE, tagName), Entity.EntityType.TAG));

    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("finance"), true);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Finance", "Rejected", null, null, TagValue.noValue(tagName), true));
    Assertions.assertFalse(
        entityStore.exists(
            NameIdentifierUtil.ofDomain(METALAKE, "Rejected"), Entity.EntityType.DOMAIN));
    Assertions.assertFalse(
        entityStore.exists(NameIdentifierUtil.ofTag(METALAKE, tagName), Entity.EntityType.TAG));
    Assertions.assertEquals(
        ImmutableSet.of(Domain.GENERAL, "Finance"),
        ImmutableSet.copyOf(domainManager.listDomains(METALAKE)));
  }

  /** Verifies membership lookups against live stored tags and object lifecycles. */
  @Test
  public void testMembershipQueriesWithStoredInheritanceAndLifecycle() throws IOException {
    String catalogName = "membership_catalog";
    AuditInfo audit = AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    CatalogEntity catalog =
        CatalogEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(catalogName)
            .withNamespace(Namespace.of(METALAKE))
            .withType(Catalog.Type.RELATIONAL)
            .withProvider("test")
            .withAuditInfo(audit)
            .build();
    entityStore.put(catalog);
    try {
      SchemaEntity schema =
          SchemaEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName("db")
              .withNamespace(Namespace.of(METALAKE, catalogName))
              .withAuditInfo(audit)
              .build();
      entityStore.put(schema);
      TableEntity table =
          TableEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName("trades")
              .withNamespace(Namespace.of(METALAKE, catalogName, "db"))
              .withColumns(Collections.emptyList())
              .withAuditInfo(audit)
              .build();
      entityStore.put(table);
      createTag("dept", TagValueConstraint.anyValue());
      DomainEntity finance =
          domainManager.createDomain(
              METALAKE, "Finance", null, null, TagValue.of("dept", "finance"), false);
      domainManager.createDomain(METALAKE, "HR", null, null, TagValue.of("dept", "hr"), false);
      domainManager.createSubdomain(
          METALAKE, "Finance", "Trading", null, null, TagValue.noValue("trading"), true);
      Assertions.assertEquals(
          0,
          entityStore
              .domainOperations()
              .listDomainsByBackingTagIds(METALAKE, Collections.emptyList())
              .size());
      Assertions.assertEquals(
          0,
          entityStore
              .domainOperations()
              .listDomainsByBackingTagIds(
                  "other", Collections.singletonList(finance.backingTagId()))
              .size());
      List<DomainEntity> boundDomains =
          entityStore
              .domainOperations()
              .listDomainsByBackingTagIds(
                  METALAKE, Collections.singletonList(finance.backingTagId()));
      Assertions.assertEquals(2, boundDomains.size());
      Assertions.assertTrue(
          boundDomains.stream().allMatch(bound -> bound.backingTag().isPresent()));
      assignMembershipTag(catalog.nameIdentifier(), Entity.EntityType.CATALOG, "dept", "finance");
      assignMembershipTag(table.nameIdentifier(), Entity.EntityType.TABLE, "trading", null);
      MetadataObject leaf =
          MetadataObjects.parse(catalogName + ".db.trades", MetadataObject.Type.TABLE);
      try (MockedStatic<MetadataObjectUtil> objects =
          Mockito.mockStatic(MetadataObjectUtil.class, Mockito.CALLS_REAL_METHODS)) {
        objects
            .when(() -> MetadataObjectUtil.checkMetadataObject(METALAKE, leaf))
            .thenAnswer(call -> null);
        DomainMember[] members =
            domainManager.listMembers(
                METALAKE, "Finance", DomainMemberFilter.builder().withExpand(true).build());
        Assertions.assertEquals(1, members.length);
        Assertions.assertArrayEquals(
            new DomainRelation[] {
              DomainRelation.inherited(
                  MetadataObjects.parse(catalogName, MetadataObject.Type.CATALOG)),
              DomainRelation.viaSubdomain("Trading")
            },
            members[0].relations());
        Assertions.assertEquals(
            2, domainManager.listDomainsForMetadataObject(METALAKE, leaf).length);

        // Without expansion the tagged catalog is listed once, and the valued HR binding does
        // not match the catalog's finance assignment.
        MetadataObject catalogObject =
            MetadataObjects.parse(catalogName, MetadataObject.Type.CATALOG);
        DomainMember[] direct =
            domainManager.listMembers(METALAKE, "Finance", DomainMemberFilter.builder().build());
        Assertions.assertArrayEquals(
            new MetadataObject[] {catalogObject, leaf},
            Arrays.stream(direct).map(DomainMember::object).toArray(MetadataObject[]::new));
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.direct()}, direct[0].relations());
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, direct[1].relations());
        Assertions.assertEquals(
            0,
            domainManager.listMembers(METALAKE, "HR", DomainMemberFilter.builder().build()).length);
        // The direct query filters out the catalog, while expansion still needs it as a source.
        DomainMemberFilter modelsOnly =
            DomainMemberFilter.builder().withTypes(MetadataObject.Type.MODEL).build();
        Assertions.assertEquals(
            0, domainManager.listMembers(METALAKE, "Finance", modelsOnly).length);
        DomainMemberFilter tablesOnly =
            DomainMemberFilter.builder().withTypes(MetadataObject.Type.TABLE).build();
        DomainMember[] tables = domainManager.listMembers(METALAKE, "Finance", tablesOnly);
        Assertions.assertEquals(1, tables.length);
        Assertions.assertEquals(leaf, tables[0].object());
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.viaSubdomain("Trading")}, tables[0].relations());
        DomainMember[] expandedTables =
            domainManager.listMembers(
                METALAKE,
                "Finance",
                DomainMemberFilter.builder()
                    .withTypes(MetadataObject.Type.TABLE)
                    .withExpand(true)
                    .build());
        Assertions.assertEquals(1, expandedTables.length);
        Assertions.assertArrayEquals(members[0].relations(), expandedTables[0].relations());
        assignMembershipTag(table.nameIdentifier(), Entity.EntityType.TABLE, "dept", "hr");
        DomainMember[] tradingMembers =
            domainManager.listMembers(
                METALAKE, "Finance", DomainMemberFilter.builder().withDomains("Trading").build());
        Assertions.assertEquals(1, tradingMembers.length);
        Assertions.assertEquals(leaf, tradingMembers[0].object());
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.viaSubdomain("Trading")},
            tradingMembers[0].relations());
        DomainMember[] hrMembers =
            domainManager.listMembers(METALAKE, "HR", DomainMemberFilter.builder().build());
        Assertions.assertEquals(1, hrMembers.length);
        Assertions.assertEquals(leaf, hrMembers[0].object());
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.direct()}, hrMembers[0].relations());
        Assertions.assertArrayEquals(
            new DomainRelation[] {DomainRelation.viaSubdomain("Trading")},
            domainManager
                .listMembers(
                    METALAKE, "Finance", DomainMemberFilter.builder().withExpand(true).build())[0]
                .relations());
        Assertions.assertEquals(
            3, domainManager.listDomainsForMetadataObject(METALAKE, leaf).length);
        domainManager.detachDomain(METALAKE, "Trading");
        Assertions.assertEquals(
            0,
            domainManager.listMembers(
                    METALAKE, "Finance", DomainMemberFilter.builder().withExpand(true).build())
                .length);
        Assertions.assertEquals(
            2, domainManager.listDomainsForMetadataObject(METALAKE, leaf).length);
        domainManager.updateBackingTag(METALAKE, "HR", null);
        Assertions.assertEquals(
            1, domainManager.listDomainsForMetadataObject(METALAKE, leaf).length);
        domainManager.attachDomain(METALAKE, "Trading", "Finance");
        entityStore.delete(
            NameIdentifierUtil.ofTag(METALAKE, "trading"),
            Entity.EntityType.TAG,
            (bindings, assignments) -> {});
        createTag("trading", TagValueConstraint.noValue());
        assignMembershipTag(table.nameIdentifier(), Entity.EntityType.TABLE, "trading", null);
        Assertions.assertEquals(
            0, domainManager.listDomainsForMetadataObject(METALAKE, leaf).length);
        Assertions.assertEquals(
            0,
            domainManager.listMembers(
                    METALAKE, "Finance", DomainMemberFilter.builder().withExpand(true).build())
                .length);
        // The original binding survives a tag deletion but never follows a recreated name.
        Assertions.assertEquals(
            finance.backingTagId(), domainManager.getDomain(METALAKE, "Finance").backingTagId());
      }
    } finally {
      entityStore.delete(catalog.nameIdentifier(), Entity.EntityType.CATALOG, true);
    }
  }

  @Test
  public void testCreateGetAndListDomains() {
    Map<String, String> properties = ImmutableMap.of("k1", "v1");
    DomainEntity finance =
        domainManager.createDomain(
            METALAKE, "Finance", "comment", properties, TagValue.noValue("Finance"), true);
    Assertions.assertEquals("Finance", finance.name());
    Assertions.assertEquals(NamespaceUtil.ofDomain(METALAKE), finance.namespace());
    Assertions.assertEquals("comment", finance.comment());
    Assertions.assertEquals(properties, finance.properties());
    Assertions.assertEquals(Domain.Status.DRAFT, finance.status());
    Assertions.assertFalse(finance.parent().isPresent());
    Assertions.assertEquals(TagValue.noValue("Finance"), finance.backingTag().orElse(null));
    Assertions.assertNotNull(finance.auditInfo().creator());
    Assertions.assertEquals(finance, domainManager.getDomain(METALAKE, "Finance"));

    DomainEntity markets =
        domainManager.createDomain(
            METALAKE, "Markets", null, null, TagValue.noValue("Markets"), true);
    Assertions.assertNull(markets.comment());
    Assertions.assertTrue(markets.properties().isEmpty());

    Assertions.assertEquals(
        ImmutableSet.of("Finance", "Markets", Domain.GENERAL),
        ImmutableSet.copyOf(domainManager.listDomains(METALAKE)));
    Assertions.assertEquals(
        ImmutableSet.of(finance, markets, domainManager.getDomain(METALAKE, Domain.GENERAL)),
        ImmutableSet.copyOf(domainManager.listDomainInfos(METALAKE)));

    Assertions.assertThrows(
        DomainAlreadyExistsException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Finance", null, null, TagValue.noValue("Finance2"), true));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "missing"));
    Assertions.assertThrows(
        NoSuchMetalakeException.class,
        () ->
            domainManager.createDomain(
                "missing_metalake", "Finance", null, null, TagValue.noValue("Finance"), true));
    Assertions.assertThrows(
        NoSuchMetalakeException.class, () -> domainManager.listDomains("missing_metalake"));
  }

  @Test
  public void testCreateSubdomain() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    DomainEntity trading =
        domainManager.createSubdomain(
            METALAKE, "Finance", "Trading", "comment", null, TagValue.noValue("Trading"), true);
    Assertions.assertEquals("Finance", trading.parent().get());
    Assertions.assertEquals(Domain.Status.DRAFT, trading.status());
    Assertions.assertEquals(trading, domainManager.getDomain(METALAKE, "Trading"));
    Assertions.assertArrayEquals(
        new String[] {"Trading"}, domainManager.listSubdomains(METALAKE, "Finance"));
    Assertions.assertArrayEquals(
        new DomainEntity[] {trading}, domainManager.listSubdomainInfos(METALAKE, "Finance"));
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, "Trading").length);

    // A sub-domain cannot have sub-domains.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                domainManager.createSubdomain(
                    METALAKE, "Trading", "Desk", null, null, TagValue.noValue("Desk"), true));
    Assertions.assertTrue(e.getMessage().contains("itself a sub-domain"), e.getMessage());
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Desk"));

    Assertions.assertThrows(
        NoSuchDomainException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "missing", "Desk", null, null, TagValue.noValue("Desk"), true));
    // A domain cannot be its own parent.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Finance", "Finance", null, null, TagValue.noValue("Finance2"), true));
    Assertions.assertThrows(
        DomainAlreadyExistsException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Finance", "Trading", null, null, TagValue.noValue("Trading2"), true));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.listSubdomains(METALAKE, "missing"));
  }

  @Test
  public void testAlterDomain() {
    domainManager.createDomain(
        METALAKE,
        "Finance",
        "comment",
        ImmutableMap.of("k1", "v1"),
        TagValue.noValue("Finance"),
        true);
    domainManager.createSubdomain(
        METALAKE, "Finance", "Trading", null, null, TagValue.noValue("Trading"), true);
    domainManager.createDomain(METALAKE, "Markets", null, null, TagValue.noValue("Markets"), true);

    DomainEntity altered =
        domainManager.alterDomain(
            METALAKE,
            "Finance",
            DomainChange.rename("Finance2"),
            DomainChange.updateComment("new comment"),
            DomainChange.setProperty("k2", "v2"),
            DomainChange.removeProperty("k1"));
    Assertions.assertEquals("Finance2", altered.name());
    Assertions.assertEquals("new comment", altered.comment());
    Assertions.assertEquals(ImmutableMap.of("k2", "v2"), altered.properties());
    Assertions.assertEquals(Domain.Status.DRAFT, altered.status());
    Assertions.assertNotNull(altered.auditInfo().lastModifier());
    Assertions.assertEquals(altered, domainManager.getDomain(METALAKE, "Finance2"));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Finance"));
    // The sub-domain follows the renamed parent, and a sub-domain keeps its parent when altered.
    Assertions.assertEquals(
        "Finance2", domainManager.getDomain(METALAKE, "Trading").parent().get());
    Assertions.assertEquals(
        "Finance2",
        domainManager
            .alterDomain(METALAKE, "Trading", DomainChange.updateComment("c"))
            .parent()
            .get());

    Assertions.assertThrows(
        DomainAlreadyExistsException.class,
        () -> domainManager.alterDomain(METALAKE, "Finance2", DomainChange.rename("Markets")));
    Assertions.assertThrows(
        NoSuchDomainException.class,
        () -> domainManager.alterDomain(METALAKE, "missing", DomainChange.updateComment("c")));
  }

  @Test
  public void testGeneralDomainLifecycle() {
    DomainEntity general = domainManager.getDomain(METALAKE, Domain.GENERAL);
    Assertions.assertEquals(Domain.Status.PUBLISHED, general.status());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.alterDomain(METALAKE, Domain.GENERAL, DomainChange.rename("Renamed")));
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.publishDomain(METALAKE, "Finance");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, Domain.GENERAL, "Finance"));
    assertGeneralRule(
        "cannot be deleted", () -> domainManager.deleteDomain(METALAKE, Domain.GENERAL));

    // General cannot be unpublished.
    IllegalArgumentException unpublish =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> domainManager.unpublishDomain(METALAKE, Domain.GENERAL));
    Assertions.assertTrue(
        unpublish.getMessage().contains("cannot be unpublished"), unpublish.getMessage());
    Assertions.assertEquals(
        Domain.Status.PUBLISHED, domainManager.getDomain(METALAKE, Domain.GENERAL).status());
    // Publishing it again changes nothing.
    Assertions.assertEquals(
        Domain.Status.PUBLISHED, domainManager.publishDomain(METALAKE, Domain.GENERAL).status());

    // General has no sub-domains: none can be created under it or attached to it.
    IllegalArgumentException create =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                domainManager.createSubdomain(
                    METALAKE, Domain.GENERAL, "Desk", null, null, TagValue.noValue("Desk"), true));
    Assertions.assertTrue(
        create.getMessage().contains("built-in General domain"), create.getMessage());
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Desk"));
    IllegalArgumentException attach =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> domainManager.attachDomain(METALAKE, "Finance", Domain.GENERAL));
    Assertions.assertTrue(
        attach.getMessage().contains("built-in General domain"), attach.getMessage());
    Assertions.assertFalse(domainManager.getDomain(METALAKE, "Finance").parent().isPresent());
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, Domain.GENERAL).length);

    // Its comment and properties can still be changed.
    DomainEntity altered =
        domainManager.alterDomain(
            METALAKE,
            Domain.GENERAL,
            DomainChange.updateComment("Shared definitions"),
            DomainChange.setProperty("k", "v"));
    Assertions.assertEquals("Shared definitions", altered.comment());
    Assertions.assertEquals(ImmutableMap.of("k", "v"), altered.properties());
  }

  @Test
  public void testDraftGeneralFromEarlierReleaseCanBePublishedOnce() throws IOException {
    // Gravitino 2.0.0 allowed unpublishing General; write that state directly to the store.
    DomainEntity legacy =
        entityStore
            .domainOperations()
            .updateDomainStatusAndGet(
                NameIdentifierUtil.ofDomain(METALAKE, Domain.GENERAL),
                Domain.Status.DRAFT,
                AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build(),
                state -> {});
    try {
      Assertions.assertEquals(
          Domain.Status.DRAFT, domainManager.getDomain(METALAKE, Domain.GENERAL).status());
      // Unpublishing or deleting it is rejected even while it is a draft.
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> domainManager.unpublishDomain(METALAKE, Domain.GENERAL));
      assertGeneralRule(
          "cannot be deleted", () -> domainManager.deleteDomain(METALAKE, Domain.GENERAL));
      DomainEntity draft = domainManager.getDomain(METALAKE, Domain.GENERAL);
      Assertions.assertEquals(legacy.id(), draft.id());
      Assertions.assertEquals(Domain.Status.DRAFT, draft.status());

      // An administrator can publish it again, and then cannot unpublish it.
      Assertions.assertEquals(
          Domain.Status.PUBLISHED, domainManager.publishDomain(METALAKE, Domain.GENERAL).status());
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> domainManager.unpublishDomain(METALAKE, Domain.GENERAL));
      Assertions.assertEquals(
          Domain.Status.PUBLISHED, domainManager.getDomain(METALAKE, Domain.GENERAL).status());
    } finally {
      // Later tests expect a published General.
      domainManager.publishDomain(METALAKE, Domain.GENERAL);
    }
  }

  @Test
  public void testSubdomainOfGeneralFromEarlierReleaseCanBeMovedOut() throws IOException {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.createDomain(METALAKE, "Desk", null, null, TagValue.noValue("Desk"), true);
    // Gravitino 2.0.0 allowed sub-domains under General; write that state directly to the store.
    entityStore
        .domainOperations()
        .setDomainParentAndGet(
            NameIdentifierUtil.ofDomain(METALAKE, "Desk"),
            NameIdentifierUtil.ofDomain(METALAKE, Domain.GENERAL),
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build(),
            state -> {});

    // The existing sub-domain stays, but no domain can be attached or created under General.
    Assertions.assertArrayEquals(
        new String[] {"Desk"}, domainManager.listSubdomains(METALAKE, Domain.GENERAL));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Desk", Domain.GENERAL));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Finance", Domain.GENERAL));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, Domain.GENERAL, "Desk2", null, null, TagValue.noValue("Desk2"), true));

    // It can be moved to another parent or detached.
    Assertions.assertEquals(
        "Finance", domainManager.attachDomain(METALAKE, "Desk", "Finance").parent().get());
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, Domain.GENERAL).length);
    Assertions.assertFalse(domainManager.detachDomain(METALAKE, "Desk").parent().isPresent());
  }

  @Test
  public void testGeneralRulesOnLockedState() {
    DomainEntity general = domain(Domain.GENERAL, null, Domain.Status.PUBLISHED);
    assertGeneralRule(
        "cannot be deleted",
        () ->
            DomainManager.checkDelete(
                new LockedDomainState(general, null, Collections.emptyList())));
    assertGeneralRule(
        "cannot be deleted",
        () ->
            DomainManager.checkDelete(
                new LockedDomainState(
                    domain(Domain.GENERAL, null, Domain.Status.DRAFT),
                    null,
                    Collections.emptyList())));
    DomainEntity finance = domain("Finance", null, Domain.Status.DRAFT);
    DomainEntity trading = domain("Trading", "Finance", Domain.Status.DRAFT);

    assertGeneralRule(
        "cannot be unpublished",
        () ->
            DomainManager.checkUnpublish(
                new LockedDomainState(general, null, Collections.emptyList())));
    assertGeneralRule(
        "which has no sub-domains",
        () ->
            DomainManager.checkNewDomain(
                new LockedDomainState(
                    domain("Desk", Domain.GENERAL, Domain.Status.DRAFT),
                    general,
                    Collections.emptyList())));
    // A top-level domain, or a move from another parent, is checked the same way.
    assertGeneralRule(
        "which has no sub-domains",
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(finance, general, Collections.emptyList())));
    assertGeneralRule(
        "which has no sub-domains",
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(trading, general, Collections.emptyList())));
    // Attaching to General fails even when General is already the stored parent.
    assertGeneralRule(
        "which has no sub-domains",
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(
                    domain("Desk", Domain.GENERAL, Domain.Status.DRAFT),
                    general,
                    Collections.emptyList())));
  }

  @Test
  public void testDeleteDomain() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.createSubdomain(
        METALAKE, "Finance", "Trading", null, null, TagValue.noValue("Trading"), true);

    Assertions.assertThrows(
        NonEmptyDomainException.class, () -> domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertNotNull(domainManager.getDomain(METALAKE, "Finance"));

    Assertions.assertTrue(domainManager.deleteDomain(METALAKE, "Trading"));
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, "Finance").length);
    Assertions.assertTrue(domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertFalse(domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertArrayEquals(
        new String[] {Domain.GENERAL}, domainManager.listDomains(METALAKE));
  }

  @Test
  public void testDeleteChecksStatus() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.publishDomain(METALAKE, "Finance");

    // A published domain must be unpublished before it is deleted.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertTrue(e.getMessage().contains("unpublish it first"), e.getMessage());
    Assertions.assertEquals(
        Domain.Status.PUBLISHED, domainManager.getDomain(METALAKE, "Finance").status());

    // The status is checked before the sub-domains.
    domainManager.createSubdomain(
        METALAKE, "Finance", "Trading", null, null, TagValue.noValue("Trading"), true);
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertTrue(domainManager.deleteDomain(METALAKE, "Trading"));

    domainManager.unpublishDomain(METALAKE, "Finance");
    Assertions.assertTrue(domainManager.deleteDomain(METALAKE, "Finance"));
    Assertions.assertFalse(domainManager.deleteDomain(METALAKE, "Finance"));
  }

  @Test
  public void testPublishAndUnpublish() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.createSubdomain(
        METALAKE, "Finance", "Trading", null, null, TagValue.noValue("Trading"), true);

    // A sub-domain needs a published parent.
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> domainManager.publishDomain(METALAKE, "Trading"));
    Assertions.assertEquals(
        Domain.Status.DRAFT, domainManager.getDomain(METALAKE, "Trading").status());

    DomainEntity finance = domainManager.publishDomain(METALAKE, "Finance");
    Assertions.assertEquals(Domain.Status.PUBLISHED, finance.status());
    Assertions.assertNotNull(finance.auditInfo().lastModifier());
    // Publishing a published domain changes nothing.
    Assertions.assertEquals(finance, domainManager.publishDomain(METALAKE, "Finance"));
    DomainEntity trading = domainManager.publishDomain(METALAKE, "Trading");
    Assertions.assertEquals(Domain.Status.PUBLISHED, trading.status());
    Assertions.assertEquals("Finance", trading.parent().get());

    // A domain with published sub-domains cannot be unpublished.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> domainManager.unpublishDomain(METALAKE, "Finance"));
    Assertions.assertTrue(e.getMessage().contains("[Trading]"), e.getMessage());

    Assertions.assertEquals(
        Domain.Status.DRAFT, domainManager.unpublishDomain(METALAKE, "Trading").status());
    Assertions.assertEquals(
        Domain.Status.DRAFT, domainManager.unpublishDomain(METALAKE, "Finance").status());
    // Unpublishing a draft domain changes nothing.
    Assertions.assertEquals(
        Domain.Status.DRAFT, domainManager.unpublishDomain(METALAKE, "Finance").status());

    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.publishDomain(METALAKE, "missing"));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.unpublishDomain(METALAKE, "missing"));
  }

  @Test
  public void testAttachMoveAndDetach() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.createDomain(METALAKE, "Markets", null, null, TagValue.noValue("Markets"), true);
    domainManager.createDomain(METALAKE, "Trading", null, null, TagValue.noValue("Trading"), true);

    DomainEntity attached = domainManager.attachDomain(METALAKE, "Trading", "Finance");
    Assertions.assertEquals("Finance", attached.parent().get());
    Assertions.assertArrayEquals(
        new String[] {"Trading"}, domainManager.listSubdomains(METALAKE, "Finance"));
    // Attaching a domain to its current parent changes nothing.
    Assertions.assertEquals(attached, domainManager.attachDomain(METALAKE, "Trading", "Finance"));

    // A domain has one parent, so attaching a sub-domain moves it.
    DomainEntity moved = domainManager.attachDomain(METALAKE, "Trading", "Markets");
    Assertions.assertEquals("Markets", moved.parent().get());
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, "Finance").length);
    Assertions.assertArrayEquals(
        new String[] {"Trading"}, domainManager.listSubdomains(METALAKE, "Markets"));

    // A domain cannot be its own parent.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Finance", "Finance"));
    // The parent must be top-level.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Finance", "Trading"));
    // A domain with sub-domains cannot be attached.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> domainManager.attachDomain(METALAKE, "Markets", "Finance"));
    Assertions.assertTrue(e.getMessage().contains("[Trading]"), e.getMessage());
    Assertions.assertFalse(domainManager.getDomain(METALAKE, "Markets").parent().isPresent());
    // A sub-domain cannot be moved under another sub-domain.
    domainManager.createSubdomain(
        METALAKE, "Finance", "Desk", null, null, TagValue.noValue("Desk"), true);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Trading", "Desk"));
    Assertions.assertEquals("Markets", domainManager.getDomain(METALAKE, "Trading").parent().get());

    Assertions.assertThrows(
        NoSuchDomainException.class,
        () -> domainManager.attachDomain(METALAKE, "Trading", "missing"));
    Assertions.assertThrows(
        NoSuchDomainException.class,
        () -> domainManager.attachDomain(METALAKE, "missing", "Finance"));

    DomainEntity detached = domainManager.detachDomain(METALAKE, "Trading");
    Assertions.assertFalse(detached.parent().isPresent());
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, "Markets").length);
    // Detaching a top-level domain changes nothing.
    Assertions.assertEquals(detached, domainManager.detachDomain(METALAKE, "Trading"));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.detachDomain(METALAKE, "missing"));
  }

  @Test
  public void testAttachChecksStatus() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    domainManager.createDomain(METALAKE, "Trading", null, null, TagValue.noValue("Trading"), true);
    domainManager.publishDomain(METALAKE, "Trading");

    // A published domain needs a published parent.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Trading", "Finance"));
    Assertions.assertFalse(domainManager.getDomain(METALAKE, "Trading").parent().isPresent());

    domainManager.publishDomain(METALAKE, "Finance");
    Assertions.assertEquals(
        "Finance", domainManager.attachDomain(METALAKE, "Trading", "Finance").parent().get());

    // A draft domain can be attached under a draft or a published parent.
    domainManager.createDomain(METALAKE, "Draft", null, null, TagValue.noValue("Draft"), true);
    domainManager.createDomain(METALAKE, "Desk", null, null, TagValue.noValue("Desk"), true);
    Assertions.assertEquals(
        "Draft", domainManager.attachDomain(METALAKE, "Desk", "Draft").parent().get());
    Assertions.assertEquals(
        "Finance", domainManager.attachDomain(METALAKE, "Desk", "Finance").parent().get());

    // A published sub-domain cannot be moved under a draft parent.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.attachDomain(METALAKE, "Trading", "Draft"));
    Assertions.assertEquals("Finance", domainManager.getDomain(METALAKE, "Trading").parent().get());
    Assertions.assertEquals(0, domainManager.listSubdomains(METALAKE, "Draft").length);
  }

  @Test
  public void testChecksSkipUnchangedState() {
    DomainEntity draftParent = domain("Finance", null, Domain.Status.DRAFT);
    DomainEntity publishedChild = domain("Trading", "Finance", Domain.Status.PUBLISHED);
    DomainEntity grandParent = domain("Markets", "Other", Domain.Status.DRAFT);

    // Attaching a domain to its current parent is not checked.
    DomainManager.checkAttach(
        new LockedDomainState(publishedChild, draftParent, Collections.emptyList()));
    // A change of parent is.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(
                    domain("Trading", null, Domain.Status.PUBLISHED),
                    draftParent,
                    Collections.emptyList())));
    // So is a move from another parent.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(
                    domain("Trading", "Markets", Domain.Status.PUBLISHED),
                    draftParent,
                    Collections.emptyList())));
    // Two names that find the same row are the domain itself.
    DomainEntity finance = domain("Finance", null, Domain.Status.DRAFT);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            DomainManager.checkAttach(
                new LockedDomainState(finance, finance, Collections.emptyList())));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            DomainManager.checkNewDomain(
                new LockedDomainState(
                    domain("Desk", "Markets", Domain.Status.DRAFT),
                    grandParent,
                    Collections.emptyList())));

    // Publishing a published domain and unpublishing a draft one are not checked.
    DomainManager.checkPublish(
        new LockedDomainState(publishedChild, draftParent, Collections.emptyList()));
    List<DomainEntity> publishedSubDomains = Collections.singletonList(publishedChild);
    DomainManager.checkUnpublish(new LockedDomainState(draftParent, null, publishedSubDomains));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            DomainManager.checkUnpublish(
                new LockedDomainState(
                    domain("Finance", null, Domain.Status.PUBLISHED), null, publishedSubDomains)));
  }

  @Test
  public void testCreateWithNewBackingTag() throws IOException {
    DomainEntity finance =
        domainManager.createDomain(
            METALAKE, "Finance", null, null, TagValue.noValue("finance_tag"), true);
    Assertions.assertEquals(TagValue.noValue("finance_tag"), finance.backingTag().orElse(null));
    TagEntity tag =
        entityStore.get(
            NameIdentifierUtil.ofTag(METALAKE, "finance_tag"),
            Entity.EntityType.TAG,
            TagEntity.class);
    Assertions.assertEquals(finance.backingTagId(), tag.id());
    Assertions.assertEquals(TagValueConstraint.noValue(), tag.valueConstraint());
    Assertions.assertNotNull(tag.auditInfo().creator());

    // A new tag cannot have a value, and a backing tag is required.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.of("markets_tag", "v"), true));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.createDomain(METALAKE, "Markets", null, null, null, true));

    // An existing tag is never adopted, and nothing is created. If the tag backs a domain, the
    // failure names that domain.
    BackingTagAlreadyBoundException bound =
        Assertions.assertThrows(
            BackingTagAlreadyBoundException.class,
            () ->
                domainManager.createSubdomain(
                    METALAKE,
                    "Finance",
                    "Trading",
                    null,
                    null,
                    TagValue.noValue("finance_tag"),
                    true));
    Assertions.assertEquals(
        "Tag finance_tag already backs domain Finance without a value, so it cannot back domain"
            + " Trading",
        bound.getMessage());
    createTag("unbound_tag", TagValueConstraint.noValue());
    Assertions.assertThrows(
        TagAlreadyExistsException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Finance", "Trading", null, null, TagValue.noValue("unbound_tag"), true));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Trading"));

    // A create that fails after the new tag is written leaves no tag behind: here the check
    // refuses a parent that is itself a sub-domain.
    domainManager.createSubdomain(
        METALAKE, "Finance", "Trading", null, null, TagValue.noValue("trading_tag"), true);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Trading", "Desk", null, null, TagValue.noValue("desk_tag"), true));
    Assertions.assertFalse(
        entityStore.exists(NameIdentifierUtil.ofTag(METALAKE, "desk_tag"), Entity.EntityType.TAG));
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Desk"));

    // A domain name in use fails before the new tag is written.
    Assertions.assertThrows(
        DomainAlreadyExistsException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Finance", null, null, TagValue.noValue("markets_tag"), true));
    Assertions.assertFalse(
        entityStore.exists(
            NameIdentifierUtil.ofTag(METALAKE, "markets_tag"), Entity.EntityType.TAG));
  }

  @Test
  public void testCreateWithExistingBackingTag() throws IOException {
    createTag("dept", TagValueConstraint.ofAllowedValues("finance", "markets", "tax"));
    createTag("plain", TagValueConstraint.noValue());
    createTag("any", TagValueConstraint.anyValue());

    DomainEntity finance =
        domainManager.createDomain(
            METALAKE, "Finance", null, null, TagValue.of("dept", "finance"), false);
    Assertions.assertEquals(TagValue.of("dept", "finance"), finance.backingTag().orElse(null));
    Assertions.assertEquals(finance, domainManager.getDomain(METALAKE, "Finance"));
    DomainEntity tax =
        domainManager.createSubdomain(
            METALAKE, "Finance", "Tax", null, null, TagValue.of("dept", "tax"), false);
    Assertions.assertEquals("Finance", tax.parent().orElse(null));
    Assertions.assertEquals(TagValue.of("dept", "tax"), tax.backingTag().orElse(null));

    // The tag must exist and allow the value.
    Assertions.assertThrows(
        NoSuchTagException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.noValue("missing"), false));
    // The tag is locked before the domain is written, so a missing tag is reported before a domain
    // name in use, and a domain name in use before a value the tag does not allow.
    Assertions.assertThrows(
        NoSuchTagException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Finance", null, null, TagValue.noValue("missing"), false));
    Assertions.assertThrows(
        DomainAlreadyExistsException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Finance", null, null, TagValue.of("dept", "other"), false));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.of("dept", "other"), false));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.of("plain", "v"), false));

    // A value backs one domain, and valued and valueless bindings of a tag are never mixed.
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.of("dept", "finance"), false));
    domainManager.createDomain(METALAKE, "Plain", null, null, TagValue.noValue("plain"), false);
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Markets", null, null, TagValue.noValue("plain"), false));
    domainManager.createDomain(METALAKE, "Any", null, null, TagValue.noValue("any"), false);
    BackingTagAlreadyBoundException e =
        Assertions.assertThrows(
            BackingTagAlreadyBoundException.class,
            () ->
                domainManager.createDomain(
                    METALAKE, "Markets", null, null, TagValue.of("any", "v"), false));
    Assertions.assertTrue(e.getMessage().contains("without a value"), e.getMessage());
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Markets"));

    Assertions.assertEquals(
        TagValue.of("dept", "markets"),
        domainManager
            .createDomain(METALAKE, "Markets", null, null, TagValue.of("dept", "markets"), false)
            .backingTag()
            .orElse(null));
  }

  @Test
  public void testBindTagByValueConstraintWithoutValue() throws IOException {
    createTag("region", TagValueConstraint.ofAllowedValues("emea", "apac"));
    createTag("any_tag", TagValueConstraint.anyValue());
    createTag("no_value_tag", TagValueConstraint.noValue());

    // A tag that requires values on assignments cannot back a domain without a value.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                domainManager.createDomain(
                    METALAKE, "Emea", null, null, TagValue.noValue("region"), false));
    Assertions.assertTrue(e.getMessage().contains("cannot back domain Emea"), e.getMessage());
    Assertions.assertThrows(
        NoSuchDomainException.class, () -> domainManager.getDomain(METALAKE, "Emea"));

    // A tag that accepts an assignment without a value can.
    DomainEntity any =
        domainManager.createDomain(METALAKE, "Any", null, null, TagValue.noValue("any_tag"), false);
    Assertions.assertEquals(TagValue.noValue("any_tag"), any.backingTag().orElse(null));
    DomainEntity child =
        domainManager.createSubdomain(
            METALAKE, "Any", "Child", null, null, TagValue.noValue("no_value_tag"), false);
    Assertions.assertEquals(TagValue.noValue("no_value_tag"), child.backingTag().orElse(null));

    // The same rule holds for a new sub-domain and a backing tag update.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createSubdomain(
                METALAKE, "Any", "Apac", null, null, TagValue.noValue("region"), false));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Child", TagValue.noValue("region")));
    Assertions.assertEquals(
        TagValue.noValue("no_value_tag"),
        domainManager.getDomain(METALAKE, "Child").backingTag().orElse(null));

    // A tag backs at most one domain.
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "Other", null, null, TagValue.noValue("any_tag"), false));
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Child", TagValue.noValue("any_tag")));
  }

  @Test
  public void testNewBackingTagAcceptsNoValue() throws IOException {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("fin"), true);
    domainManager.createSubdomain(
        METALAKE, "Finance", "Tax", null, null, TagValue.noValue("tax"), true);
    for (String name : new String[] {"fin", "tax"}) {
      TagEntity tag =
          entityStore.get(
              NameIdentifierUtil.ofTag(METALAKE, name), Entity.EntityType.TAG, TagEntity.class);
      Assertions.assertEquals(TagValueConstraint.noValue(), tag.valueConstraint());
    }
  }

  @Test
  public void testUpdateBackingTag() throws IOException {
    createTag("dept", TagValueConstraint.ofAllowedValues("finance", "markets"));
    createTag("region", TagValueConstraint.anyValue());
    domainManager.createDomain(
        METALAKE, "Finance", null, null, TagValue.of("dept", "finance"), false);
    domainManager.createDomain(
        METALAKE, "Markets", null, null, TagValue.of("dept", "markets"), false);

    DomainEntity updated =
        domainManager.updateBackingTag(METALAKE, "Finance", TagValue.of("region", "emea"));
    Assertions.assertEquals(TagValue.of("region", "emea"), updated.backingTag().orElse(null));
    Assertions.assertNotNull(updated.auditInfo().lastModifier());
    Assertions.assertEquals(updated, domainManager.getDomain(METALAKE, "Finance"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Finance", TagValue.of("region", " emea")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            domainManager.createDomain(
                METALAKE, "InvalidLegacyValue", null, null, TagValue.of("region", " emea"), false));
    // Setting the current backing tag changes nothing.
    Assertions.assertEquals(
        updated,
        domainManager.updateBackingTag(METALAKE, "Finance", TagValue.of("region", "emea")));

    // A domain may change the value of its own tag, but not take a value bound elsewhere.
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Finance", TagValue.of("dept", "markets")));
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Markets", TagValue.noValue("region")));
    Assertions.assertEquals(
        TagValue.of("dept", "finance"),
        domainManager
            .updateBackingTag(METALAKE, "Markets", TagValue.of("dept", "finance"))
            .backingTag()
            .orElse(null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Finance", TagValue.of("dept", "other")));
    Assertions.assertThrows(
        NoSuchTagException.class,
        () -> domainManager.updateBackingTag(METALAKE, "Finance", TagValue.noValue("missing")));
    Assertions.assertEquals(
        TagValue.of("region", "emea"),
        domainManager.getDomain(METALAKE, "Finance").backingTag().orElse(null));

    // Removing the backing tag leaves the domain without one, until a new one is set.
    DomainEntity removed = domainManager.updateBackingTag(METALAKE, "Finance", null);
    Assertions.assertFalse(removed.backingTag().isPresent());
    Assertions.assertEquals(removed, domainManager.updateBackingTag(METALAKE, "Finance", null));
    Assertions.assertEquals(
        TagValue.of("region", "apac"),
        domainManager
            .updateBackingTag(METALAKE, "Finance", TagValue.of("region", "apac"))
            .backingTag()
            .orElse(null));

    Assertions.assertThrows(
        NoSuchDomainException.class,
        () -> domainManager.updateBackingTag(METALAKE, "missing", TagValue.noValue("region")));
  }

  @Test
  public void testBackingTagChecks() {
    TagEntity plain = tag("plain", new String[0]);
    DomainEntity finance =
        domain("Finance", null, Domain.Status.DRAFT).toBuilder()
            .withBackingTagId(plain.id())
            .build();

    // Setting the current backing tag is not checked, even if the tag no longer allows it now.
    DomainManager.checkBackingTagUpdate(
        new LockedDomainState(
            finance,
            null,
            Collections.emptyList(),
            TagEntity.builder()
                .withId(plain.id())
                .withName("plain")
                .withNamespace(plain.namespace())
                .withAllowedValues(new String[] {"v"})
                .withAuditInfo(plain.auditInfo())
                .build(),
            Collections.singletonList(finance)),
        TagValue.noValue("plain"));
    // Removing it is not checked either.
    DomainManager.checkBackingTagUpdate(
        new LockedDomainState(finance, null, Collections.emptyList()), null);

    // The domain's own binding does not conflict with it.
    DomainEntity markets = domain("Markets", null, Domain.Status.DRAFT);
    DomainManager.checkBackingTagUpdate(
        new LockedDomainState(
            markets, null, Collections.emptyList(), plain, Collections.singletonList(markets)),
        TagValue.noValue("plain"));
    Assertions.assertThrows(
        BackingTagAlreadyBoundException.class,
        () ->
            DomainManager.checkBackingTagUpdate(
                new LockedDomainState(
                    markets,
                    null,
                    Collections.emptyList(),
                    plain,
                    Collections.singletonList(finance)),
                TagValue.noValue("plain")));
  }

  @Test
  public void testCheckDomainMetadataObject() {
    domainManager.createDomain(METALAKE, "Finance", null, null, TagValue.noValue("Finance"), true);
    MetadataObjectUtil.checkMetadataObject(
        METALAKE, MetadataObjects.of(null, "Finance", MetadataObject.Type.DOMAIN));
    Assertions.assertThrows(
        NoSuchMetadataObjectException.class,
        () ->
            MetadataObjectUtil.checkMetadataObject(
                METALAKE, MetadataObjects.of(null, "missing", MetadataObject.Type.DOMAIN)));
  }

  private static void assertGeneralRule(String message, Executable check) {
    IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, check);
    Assertions.assertTrue(e.getMessage().contains("built-in General domain"), e.getMessage());
    Assertions.assertTrue(e.getMessage().contains(message), e.getMessage());
  }

  private static DomainEntity domain(String name, String parent, Domain.Status status) {
    return DomainEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withNamespace(NamespaceUtil.ofDomain(METALAKE))
        .withProperties(Collections.emptyMap())
        .withStatus(status)
        .withParent(parent)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private static void assignMembershipTag(
      NameIdentifier object, Entity.EntityType type, String tag, String value) throws IOException {
    entityStore
        .relationOperations()
        .updateEntityRelations(
            RelationUpdate.of(
                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                object,
                type,
                new RelationEdgeTarget[] {
                  RelationEdgeTarget.of(
                      NameIdentifierUtil.ofTag(METALAKE, tag), Entity.EntityType.TAG, value)
                },
                new RelationEdgeTarget[0]));
  }

  private static TagEntity tag(String name, String[] allowedValues) {
    return TagEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withNamespace(NamespaceUtil.ofTag(METALAKE))
        .withAllowedValues(allowedValues)
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
        .build();
  }

  private static void createTag(String name, TagValueConstraint constraint) throws IOException {
    entityStore.put(
        tag(
            name,
            constraint.type() == TagValueConstraint.Type.ANY_VALUE
                ? null
                : constraint.allowedValues()),
        false /* overwritten */);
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
}
