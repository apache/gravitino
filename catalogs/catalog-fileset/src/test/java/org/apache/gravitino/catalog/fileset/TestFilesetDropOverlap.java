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
package org.apache.gravitino.catalog.fileset;

import static org.apache.gravitino.file.Fileset.PROPERTY_DEFAULT_LOCATION_NAME;

import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.MetadataObjectChange;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogNormalizeDispatcher;
import org.apache.gravitino.catalog.FilesetDispatcher;
import org.apache.gravitino.catalog.FilesetLocationInUseException;
import org.apache.gravitino.catalog.FilesetOperationDispatcher;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.connector.authorization.AuthorizationPlugin;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.hook.CatalogHookDispatcher;
import org.apache.gravitino.listener.CatalogEventDispatcher;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.metalake.MetalakeManager;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/** Drops of filesets with overlapping storage locations, through the server's drop paths. */
public class TestFilesetDropOverlap {

  private static final IdGenerator ID_GENERATOR = new RandomIdGenerator();

  private static File storeDir;
  private static EntityStore store;
  private static SecretManager secretManager;
  private static CatalogManager catalogManager;
  private static MetalakeManager metalakeManager;
  private static FilesetOperationDispatcher filesets;
  private static SchemaOperationDispatcher schemas;

  private static int sequence;

  @TempDir private java.nio.file.Path tempDir;

  private String metalake;

  private enum Relation {
    SAME,
    OTHER_ABOVE,
    OTHER_BELOW
  }

  private enum Placement {
    SAME_SCHEMA,
    OTHER_SCHEMA,
    OTHER_CATALOG
  }

  @BeforeAll
  static void setUp() throws IOException, IllegalAccessException {
    storeDir = Files.createTempDirectory("gravitino_drop_overlap").toFile();
    String dbPath = new File(storeDir, "db").getAbsolutePath();

    Config config = new Config(false) {};
    config.set(Configs.ENTITY_STORE, Configs.RELATIONAL_ENTITY_STORE);
    config.set(Configs.ENTITY_RELATIONAL_STORE, Configs.DEFAULT_ENTITY_RELATIONAL_STORE);
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH, dbPath);
    config.set(
        Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL,
        "jdbc:h2:" + dbPath + ";DB_CLOSE_DELAY=-1;MODE=MYSQL");
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER, "org.h2.Driver");
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER, "gravitino");
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD, "gravitino");
    config.set(Configs.CATALOG_LOAD_ISOLATED, false);
    config.set(Configs.TREE_LOCK_MAX_NODE_IN_MEMORY, 100000L);
    config.set(Configs.TREE_LOCK_MIN_NODE_IN_MEMORY, 1000L);
    config.set(Configs.TREE_LOCK_CLEAN_INTERVAL, 36000L);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);

    store = Mockito.spy(EntityStoreFactory.createEntityStore(config));
    store.initialize(config);
    secretManager = new SecretManager(config);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", store, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "secretManager", secretManager, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    catalogManager = new CatalogManager(config, store, ID_GENERATOR, secretManager);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    // The dispatch chain of the server, so that metalake drops reach the catalogs the same way.
    CatalogDispatcher catalogDispatcher =
        new CatalogEventDispatcher(
            new EventBus(Collections.emptyList()),
            new CatalogNormalizeDispatcher(new CatalogHookDispatcher(catalogManager)));
    metalakeManager = new MetalakeManager(store, ID_GENERATOR, catalogDispatcher);
    filesets = new FilesetOperationDispatcher(catalogManager, store, ID_GENERATOR, secretManager);
    schemas =
        new SchemaOperationDispatcher(catalogManager, store, ID_GENERATOR, secretManager, filesets);
  }

  @AfterAll
  static void tearDown() throws IOException, IllegalAccessException {
    catalogManager.close();
    store.close();
    secretManager.close();
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", null, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", null, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "secretManager", null, true);
    FileUtils.deleteDirectory(storeDir);
  }

  @BeforeEach
  void createMetalake() {
    Mockito.reset(store);
    metalake = "metalake" + sequence++;
    metalakeManager.createMetalake(NameIdentifier.of(metalake), "comment", ImmutableMap.of());
  }

  private static Stream<Arguments> overlaps() {
    return Stream.of(Relation.values())
        .flatMap(
            relation ->
                Stream.of(Placement.values()).map(placement -> Arguments.of(relation, placement)));
  }

  @ParameterizedTest
  @MethodSource("overlaps")
  void testDropIsRefused(Relation relation, Placement placement) throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    String otherCatalog = placement == Placement.OTHER_CATALOG ? "c2" : "c1";
    String otherSchema = placement == Placement.SAME_SCHEMA ? "s1" : "s2";
    if (placement == Placement.OTHER_CATALOG) {
      createCatalog("c2");
    }
    if (placement != Placement.SAME_SCHEMA) {
      createSchema(otherCatalog, otherSchema);
    }

    String root = location("data");
    String droppedLocation = relation == Relation.OTHER_ABOVE ? root + "/inner" : root;
    String otherLocation = relation == Relation.OTHER_BELOW ? root + "/inner" : root;
    NameIdentifier dropped = managed("c1", "s1", "dropped", droppedLocation);
    NameIdentifier other = external(otherCatalog, otherSchema, "other", otherLocation);
    File data = write(root + "/inner/data.txt");

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class, () -> filesets.dropFileset(dropped));

    Assertions.assertEquals(List.of(other), refusal.conflictingFilesets());
    Assertions.assertFalse(refusal.getMessage().contains("other,"));
    Assertions.assertFalse(refusal.getMessage().contains(metalake));
    Assertions.assertTrue(data.exists());
    assertExists(dropped, other);

    // Dropping the EXTERNAL fileset is never refused, and it resolves the refusal.
    Assertions.assertTrue(filesets.dropFileset(other));
    Assertions.assertTrue(data.exists());
    Assertions.assertTrue(filesets.dropFileset(dropped));
    Assertions.assertFalse(data.exists());
  }

  @Test
  void testSiblingsAndOwnNestedLocationsDoNotBlock() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    NameIdentifier sibling = external("c1", "s1", "sibling", location("data/ab"));
    NameIdentifier dropped = NameIdentifierUtil.ofFileset(metalake, "c1", "s1", "nested");
    filesets.createMultipleLocationFileset(
        dropped,
        "comment",
        Fileset.Type.MANAGED,
        ImmutableMap.of("outer", location("data/a"), "inner", location("data/a/inner")),
        ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "outer"));

    Assertions.assertTrue(filesets.dropFileset(dropped));
    assertExists(sibling);
  }

  @Test
  void testAnyOfSeveralLocationsBlocks() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    NameIdentifier dropped = NameIdentifierUtil.ofFileset(metalake, "c1", "s1", "multi");
    filesets.createMultipleLocationFileset(
        dropped,
        "comment",
        Fileset.Type.MANAGED,
        ImmutableMap.of("first", location("first"), "second", location("second")),
        ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "first"));
    external("c1", "s1", "other", location("second/inner"));
    File data = write(location("first/data.txt"));

    Assertions.assertThrows(
        FilesetLocationInUseException.class, () -> filesets.dropFileset(dropped));
    Assertions.assertTrue(data.exists());
  }

  @Test
  void testCatalogWithFileSystemOperationsDisabled() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("readonly", ImmutableMap.of("disable-filesystem-ops", "true"));
    createSchema("readonly", "s1");
    NameIdentifier managed = managed("c1", "s1", "managed", location("data"));
    NameIdentifier registered = NameIdentifierUtil.ofFileset(metalake, "readonly", "s1", "reg");
    filesets.createFileset(
        registered, "comment", Fileset.Type.MANAGED, "file:" + location("data"), ImmutableMap.of());

    // It counts for others, but it never deletes data itself, so its own drop is not checked.
    Assertions.assertThrows(
        FilesetLocationInUseException.class, () -> filesets.dropFileset(managed));
    Assertions.assertTrue(filesets.dropFileset(registered));
    Assertions.assertTrue(filesets.dropFileset(managed));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCascadeIsRefusedBeforeAnythingIsDeleted(boolean dropCatalog) throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("c2");
    createSchema("c2", "s1");
    List<NameIdentifier> scope = new ArrayList<>();
    List<File> data = new ArrayList<>();
    for (String name : List.of("f1", "f2", "f3")) {
      scope.add(managed("c1", "s1", name, location(name)));
      data.add(write(location(name + "/data.txt")));
    }
    NameIdentifier outside = external("c2", "s1", "outside", location("f3/inner"));

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class, () -> cascade(dropCatalog, "c1", "s1"));

    Assertions.assertEquals(List.of(outside), refusal.conflictingFilesets());
    data.forEach(file -> Assertions.assertTrue(file.exists(), file.toString()));
    assertExists(scope.toArray(new NameIdentifier[0]));
    assertExists(outside);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOverlapsOfManagedFilesetsInsideTheScopeDoNotBlock(boolean dropCatalog)
      throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    String secondSchema = dropCatalog ? "s2" : "s1";
    if (dropCatalog) {
      createSchema("c1", secondSchema);
    }
    NameIdentifier outer = managed("c1", "s1", "outer", location("data"));
    managed("c1", secondSchema, "inner", location("data/inner"));
    managed("c1", secondSchema, "innermost", location("data/inner/most"));
    // EXTERNAL filesets that overlap each other, but no MANAGED one, do not matter.
    external("c1", "s1", "external", location("elsewhere"));
    external("c1", secondSchema, "alsoExternal", location("elsewhere/inner"));
    File data = write(location("data/inner/data.txt"));

    Assertions.assertTrue(cascade(dropCatalog, "c1", "s1"));

    Assertions.assertFalse(data.exists());
    Assertions.assertFalse(store.exists(outer, Entity.EntityType.FILESET));
  }

  private static Stream<Arguments> cascadesOverAnExternal() {
    return Stream.of(Relation.values())
        .flatMap(
            relation ->
                Stream.of(false, true).map(dropCatalog -> Arguments.of(relation, dropCatalog)));
  }

  @ParameterizedTest
  @MethodSource("cascadesOverAnExternal")
  void testExternalInsideTheScopeRefusesTheCascade(Relation relation, boolean dropCatalog)
      throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    String externalSchema = dropCatalog ? "s2" : "s1";
    if (dropCatalog) {
      createSchema("c1", externalSchema);
    }
    String root = location("data");
    NameIdentifier first = managed("c1", "s1", "first", location("first"));
    NameIdentifier managed =
        managed("c1", "s1", "managed", relation == Relation.OTHER_ABOVE ? root + "/inner" : root);
    NameIdentifier external =
        external(
            "c1",
            externalSchema,
            "external",
            relation == Relation.OTHER_BELOW ? root + "/inner" : root);
    File data = write(root + "/inner/data.txt");
    File firstData = write(location("first/data.txt"));

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class, () -> cascade(dropCatalog, "c1", "s1"));

    Assertions.assertEquals(List.of(external), refusal.conflictingFilesets());
    Assertions.assertTrue(data.exists());
    Assertions.assertTrue(firstData.exists());
    assertExists(first, managed, external);

    // Dropping the EXTERNAL fileset first is the consent to lose its data with the MANAGED one.
    Assertions.assertTrue(filesets.dropFileset(external));
    Assertions.assertTrue(cascade(dropCatalog, "c1", "s1"));
    Assertions.assertFalse(data.exists());
    Assertions.assertFalse(firstData.exists());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testExternalRegisteredInsideTheScopeDuringTheCascadeIsSeen(boolean dropCatalog)
      throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createSchema("c1", "s2");
    NameIdentifier managed = managed("c1", "s1", "f1", location("f1"));
    File data = write(location("f1/data.txt"));
    String lateSchema = dropCatalog ? "s2" : "s1";

    AtomicBoolean registered = new AtomicBoolean();
    Mockito.doAnswer(
            invocation -> {
              Object page = invocation.callRealMethod();
              // The last read of the pre-check, this registers a fileset after it.
              if (registered.compareAndSet(false, true)) {
                external("c1", lateSchema, "late", location("f1/inner"));
              }
              return page;
            })
        .when(store)
        .listFilesetLocations(
            Mockito.eq(metalake),
            Mockito.isNull(),
            Mockito.isNull(),
            Mockito.anyLong(),
            Mockito.anyInt());

    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class, () -> cascade(dropCatalog, "c1", "s1"));

    Assertions.assertEquals(
        List.of(NameIdentifierUtil.ofFileset(metalake, "c1", lateSchema, "late")),
        refusal.conflictingFilesets());
    Assertions.assertTrue(data.exists());
    assertExists(managed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCascadeDoesNotSearchByPathForEachFileset(boolean dropCatalog) throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    for (int i = 0; i < 3; i++) {
      managed("c1", "s1", "f" + i, location("f" + i));
      write(location("f" + i + "/data.txt"));
    }
    Mockito.clearInvocations(store);

    Assertions.assertTrue(cascade(dropCatalog, "c1", "s1"));

    Assertions.assertFalse(new File(location("f2")).exists());
    Mockito.verify(store, Mockito.never()).listFilesetLocationsByPath(Mockito.any(), Mockito.any());
  }

  @Test
  void testMetalakeForceDropIsNotRefused() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("c2");
    createSchema("c2", "s1");
    // Each catalog has a MANAGED fileset with a fileset of the other inside it, so whichever
    // catalog is dropped first is only allowed because the whole metalake is being dropped.
    managed("c1", "s1", "outer", location("a"));
    external("c2", "s1", "inner", location("a/inner"));
    managed("c2", "s1", "outer", location("b"));
    external("c1", "s1", "inner", location("b/inner"));
    external("c1", "s1", "sameCatalog", location("a/inner"));
    File first = write(location("a/inner/data.txt"));
    File second = write(location("b/inner/data.txt"));

    Assertions.assertTrue(metalakeManager.dropMetalake(NameIdentifier.of(metalake), true));

    Assertions.assertFalse(first.exists());
    Assertions.assertFalse(second.exists());
  }

  @Test
  void testRefusedCatalogDropKeepsPrivileges() throws Exception {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("c2");
    createSchema("c2", "s1");
    NameIdentifier managed = managed("c1", "s1", "outer", location("data"));
    external("c2", "s1", "inner", location("data/inner"));
    File data = write(location("data/inner/data.txt"));
    NameIdentifier catalog = NameIdentifier.of(metalake, "c1");
    AuthorizationPlugin plugin = installAuthorizationPlugin(catalog);

    Assertions.assertThrows(
        FilesetLocationInUseException.class, () -> catalogManager.dropCatalog(catalog, true));

    // Not even once: the plugin would remove the privileges of the catalog that stays.
    Mockito.verify(plugin, Mockito.never())
        .onMetadataUpdated(Mockito.any(MetadataObjectChange[].class));
    Assertions.assertTrue(data.exists());
    Assertions.assertTrue(store.exists(catalog, Entity.EntityType.CATALOG));
    assertExists(managed);
  }

  @Test
  void testCatalogDropRemovesPrivilegesBeforeData() throws Exception {
    createCatalog("c1");
    createSchema("c1", "s1");
    managed("c1", "s1", "f1", location("data"));
    File data = write(location("data/data.txt"));
    NameIdentifier catalog = NameIdentifier.of(metalake, "c1");
    AuthorizationPlugin plugin = installAuthorizationPlugin(catalog);
    AtomicBoolean dataExisted = new AtomicBoolean();
    Mockito.when(plugin.onMetadataUpdated(Mockito.any(MetadataObjectChange[].class)))
        .thenAnswer(
            invocation -> {
              dataExisted.set(data.exists());
              return true;
            });

    Assertions.assertTrue(catalogManager.dropCatalog(catalog, true));

    Mockito.verify(plugin).onMetadataUpdated(Mockito.any(MetadataObjectChange[].class));
    Assertions.assertTrue(dataExisted.get());
    Assertions.assertFalse(data.exists());
  }

  @Test
  void testSchemaDropChecksEachFilesetAgain() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createSchema("c1", "s2");
    managed("c1", "s1", "f1", location("f1"));
    managed("c1", "s1", "f2", location("f2"));
    write(location("f1/data.txt"));
    write(location("f2/data.txt"));

    AtomicBoolean registered = new AtomicBoolean();
    FilesetDispatcher registering = Mockito.spy(filesets);
    Mockito.doAnswer(
            invocation -> {
              // The pre-check has passed, this registers a fileset over both of those in scope.
              if (registered.compareAndSet(false, true)) {
                external("c1", "s2", "late", location(""));
              }
              return invocation.callRealMethod();
            })
        .when(registering)
        .dropFileset(Mockito.any());
    SchemaOperationDispatcher racing =
        new SchemaOperationDispatcher(
            catalogManager, store, ID_GENERATOR, secretManager, registering);

    Assertions.assertThrows(
        FilesetLocationInUseException.class,
        () -> racing.dropSchema(NameIdentifierUtil.ofSchema(metalake, "c1", "s1"), true));

    Assertions.assertTrue(new File(location("f1/data.txt")).exists());
    Assertions.assertTrue(new File(location("f2/data.txt")).exists());
    assertExists(
        NameIdentifierUtil.ofFileset(metalake, "c1", "s1", "f1"),
        NameIdentifierUtil.ofFileset(metalake, "c1", "s1", "f2"));
  }

  @Test
  void testCatalogDropChecksEachFilesetAgain() throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("c2");
    createSchema("c2", "s1");
    NameIdentifier inScope = managed("c1", "s1", "f1", location("f1"));
    File data = write(location("f1/data.txt"));

    AtomicBoolean registered = new AtomicBoolean();
    Mockito.doAnswer(
            invocation -> {
              Object page = invocation.callRealMethod();
              // The last read of the pre-check, this registers a fileset after it.
              if (registered.compareAndSet(false, true)) {
                external("c2", "s1", "late", location("f1"));
              }
              return page;
            })
        .when(store)
        .listFilesetLocations(
            Mockito.eq(metalake),
            Mockito.isNull(),
            Mockito.isNull(),
            Mockito.anyLong(),
            Mockito.anyInt());

    Assertions.assertThrows(FilesetLocationInUseException.class, () -> cascade(true, "c1", "s1"));

    Assertions.assertTrue(data.exists());
    assertExists(inScope);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testScopeEndsWithTheFailedDrop(boolean dropCatalog) throws IOException {
    createCatalog("c1");
    createSchema("c1", "s1");
    createCatalog("c2");
    createSchema("c2", "s1");
    NameIdentifier outer = managed("c1", "s1", "outer", location("data"));
    managed("c1", "s1", "inner", location("data/inner"));
    external("c2", "s1", "outside", location("data/elsewhere"));

    Assertions.assertThrows(
        FilesetLocationInUseException.class, () -> cascade(dropCatalog, "c1", "s1"));

    // A single drop on the same thread is checked against the whole metalake again.
    FilesetLocationInUseException refusal =
        Assertions.assertThrows(
            FilesetLocationInUseException.class, () -> filesets.dropFileset(outer));
    Assertions.assertEquals(2, refusal.conflictingFilesets().size());
  }

  @Test
  void testCatalogWithoutSchemasAndBrokenOperationsCanBeDropped() {
    createCatalog("broken", ImmutableMap.of("default-filesystem-provider", "missing"));
    NameIdentifier catalog = NameIdentifier.of(metalake, "broken");
    // The operations of this catalog fail to initialize.
    Assertions.assertThrows(RuntimeException.class, () -> createSchema("broken", "s1"));

    Assertions.assertTrue(catalogManager.dropCatalog(catalog, true));
  }

  private boolean cascade(boolean dropCatalog, String catalog, String schema) {
    return dropCatalog
        ? catalogManager.dropCatalog(NameIdentifier.of(metalake, catalog), true)
        : schemas.dropSchema(NameIdentifierUtil.ofSchema(metalake, catalog, schema), true);
  }

  private void createCatalog(String name) {
    createCatalog(name, ImmutableMap.of());
  }

  private void createCatalog(String name, Map<String, String> properties) {
    catalogManager.createCatalog(
        NameIdentifier.of(metalake, name), Catalog.Type.FILESET, "fileset", "comment", properties);
  }

  private static AuthorizationPlugin installAuthorizationPlugin(NameIdentifier catalog)
      throws Exception {
    AuthorizationPlugin plugin = Mockito.mock(AuthorizationPlugin.class);
    Mockito.when(plugin.onMetadataUpdated(Mockito.any(MetadataObjectChange[].class)))
        .thenReturn(true);
    catalogManager.doWithCatalog(
        catalog,
        baseCatalog -> {
          FieldUtils.writeField(baseCatalog, "authorizationPlugin", plugin, true);
          return null;
        });
    return plugin;
  }

  private void createSchema(String catalog, String schema) {
    schemas.createSchema(
        NameIdentifierUtil.ofSchema(metalake, catalog, schema), "comment", ImmutableMap.of());
  }

  private NameIdentifier managed(String catalog, String schema, String name, String location) {
    return fileset(catalog, schema, name, Fileset.Type.MANAGED, location);
  }

  private NameIdentifier external(String catalog, String schema, String name, String location) {
    return fileset(catalog, schema, name, Fileset.Type.EXTERNAL, location);
  }

  private NameIdentifier fileset(
      String catalog, String schema, String name, Fileset.Type type, String location) {
    NameIdentifier ident = NameIdentifierUtil.ofFileset(metalake, catalog, schema, name);
    filesets.createFileset(ident, "comment", type, location, ImmutableMap.of());
    return ident;
  }

  private String location(String relative) {
    return tempDir.resolve(relative).toString();
  }

  private static File write(String path) throws IOException {
    File file = new File(path);
    FileUtils.writeStringToFile(file, "data", "UTF-8");
    return file;
  }

  private static void assertExists(NameIdentifier... idents) throws IOException {
    for (NameIdentifier ident : idents) {
      Assertions.assertTrue(store.exists(ident, Entity.EntityType.FILESET), ident.toString());
    }
  }
}
