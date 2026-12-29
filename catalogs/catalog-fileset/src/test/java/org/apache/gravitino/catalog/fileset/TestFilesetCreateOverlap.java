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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.FilesetLocationInUseException;
import org.apache.gravitino.catalog.FilesetLocationOverlapChecker;
import org.apache.gravitino.catalog.FilesetLocationOverlapException;
import org.apache.gravitino.catalog.FilesetOperationDispatcher;
import org.apache.gravitino.catalog.SchemaOperationDispatcher;
import org.apache.gravitino.exceptions.FilesetAlreadyExistsException;
import org.apache.gravitino.file.Fileset;
import org.apache.gravitino.file.FilesetChange;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.metalake.MetalakeManager;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

/** Creates and type conversions of filesets whose storage locations overlap. */
public class TestFilesetCreateOverlap {

  private static final IdGenerator ID_GENERATOR = new RandomIdGenerator();

  private static Config config;
  private static File storeDir;
  private static EntityStore store;
  private static SecretManager secretManager;
  private static CatalogManager catalogManager;
  private static MetalakeManager metalakeManager;
  private static FilesetOperationDispatcher filesets;
  private static SchemaOperationDispatcher schemas;

  private static int sequence;

  @TempDir private java.nio.file.Path tempDir;

  private final List<String> warnings = new ArrayList<>();
  private String metalake;
  private LoggerContext logging;
  private AbstractAppender appender;

  private enum Relation {
    SAME,
    OTHER_ABOVE,
    OTHER_BELOW
  }

  @BeforeAll
  static void setUp() throws IOException, IllegalAccessException {
    storeDir = Files.createTempDirectory("gravitino_create_overlap").toFile();
    String dbPath = new File(storeDir, "db").getAbsolutePath();

    config = new Config(false) {};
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
    secretManager = Mockito.spy(new SecretManager(config));
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", store, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "secretManager", secretManager, true);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    catalogManager = new CatalogManager(config, store, ID_GENERATOR, secretManager);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", catalogManager, true);
    metalakeManager = new MetalakeManager(store, ID_GENERATOR, catalogManager);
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

    appender =
        new AbstractAppender("overlapWarnings", null, null, true, null) {
          @Override
          public void append(LogEvent event) {
            if (Level.WARN.equals(event.getLevel())) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          }
        };
    appender.start();
    logging =
        (LoggerContext)
            LogManager.getContext(FilesetLocationOverlapChecker.class.getClassLoader(), false);
    logging.getLogger(FilesetLocationOverlapChecker.class.getName()).addAppender(appender);
  }

  @AfterEach
  void removeAppender() {
    logging.getLogger(FilesetLocationOverlapChecker.class.getName()).removeAppender(appender);
    appender.stop();
  }

  @ParameterizedTest
  @EnumSource(Relation.class)
  void testDefaultModeAllowsAndWarns(Relation relation) throws IOException {
    createCatalogs(false);
    NameIdentifier other = external("s1", "other", otherLocation(relation));

    NameIdentifier created = managed("s2", "created", newLocation(relation));

    assertType(created, Fileset.Type.MANAGED);
    assertWarned(created, other);
  }

  @Test
  void testDefaultModeAllowsAndWarnsForAConversion() throws IOException {
    createCatalogs(false);
    NameIdentifier other = external("s1", "other", location("data"));
    NameIdentifier converted = external("s2", "converted", location("data/inner"));
    Assertions.assertTrue(warnings.isEmpty(), warnings.toString());

    filesets.alterFileset(converted, FilesetChange.updateType(Fileset.Type.MANAGED));

    assertType(converted, Fileset.Type.MANAGED);
    assertWarned(converted, other);
  }

  @Test
  void testDefaultModeIgnoresAFailedLookup() throws IOException {
    createCatalogs(false);
    NameIdentifier converted = external("s1", "converted", location("converted"));
    Mockito.doThrow(new IllegalStateException("no database"))
        .when(store)
        .listFilesetLocationsByPath(Mockito.anyString(), Mockito.anyList());

    NameIdentifier created = managed("s1", "created", location("data"));
    filesets.alterFileset(converted, FilesetChange.updateType(Fileset.Type.MANAGED));

    assertType(created, Fileset.Type.MANAGED);
    assertType(converted, Fileset.Type.MANAGED);
    Assertions.assertEquals(2, warnings.size(), warnings.toString());
    Assertions.assertTrue(warnings.get(0).startsWith("Cannot check"), warnings.get(0));
  }

  @ParameterizedTest
  @EnumSource(Relation.class)
  void testRejectingModeRejectsACreate(Relation relation) throws IOException {
    createCatalogs(true);
    NameIdentifier other = external("s1", "other", otherLocation(relation));
    String requested = newLocation(relation);
    boolean existed = new File(requested).exists();

    for (Fileset.Type type : List.of(Fileset.Type.MANAGED, Fileset.Type.EXTERNAL)) {
      NameIdentifier rejected = ident("s2", "rejected");
      if (type == Fileset.Type.EXTERNAL) {
        // EXTERNAL filesets may overlap each other, so the other one has to be MANAGED.
        filesets.dropFileset(other);
        other = managed("s1", "other", otherLocation(relation));
        existed = new File(requested).exists();
      }

      FilesetLocationOverlapException rejection =
          Assertions.assertThrows(
              FilesetLocationOverlapException.class, () -> create(rejected, type, requested));

      Assertions.assertEquals(List.of(other), rejection.overlappingFilesets());
      Assertions.assertFalse(rejection.getMessage().contains(metalake));
      Assertions.assertFalse(filesets.filesetExists(rejected));
      Assertions.assertEquals(existed, new File(requested).exists());
    }
  }

  @Test
  void testRejectingModeAllowsWhatIsHarmless() throws IOException {
    createCatalogs(true);
    external("s1", "other", location("data/a"));

    external("s1", "sameAsOther", location("data/a"));
    external("s2", "aboveOthers", location("data"));
    managed("s2", "sibling", location("data-sibling"));
    NameIdentifier own = ident("s2", "nested");
    filesets.createMultipleLocationFileset(
        own,
        "comment",
        Fileset.Type.MANAGED,
        ImmutableMap.of("outer", location("own"), "inner", location("own/inner")),
        ImmutableMap.of(PROPERTY_DEFAULT_LOCATION_NAME, "outer"));

    assertType(own, Fileset.Type.MANAGED);
    Assertions.assertTrue(warnings.isEmpty(), warnings.toString());
  }

  @ParameterizedTest
  @EnumSource(Relation.class)
  void testRejectingModeRejectsAConversion(Relation relation) throws IOException {
    createCatalogs(true);
    NameIdentifier other = external("s1", "other", otherLocation(relation));
    NameIdentifier converted = external("s2", "converted", newLocation(relation));
    Mockito.clearInvocations(secretManager);

    FilesetLocationOverlapException rejection =
        Assertions.assertThrows(
            FilesetLocationOverlapException.class,
            () ->
                filesets.alterFileset(
                    converted,
                    FilesetChange.updateComment("changed"),
                    FilesetChange.setProperty("key", "value"),
                    FilesetChange.updateType(Fileset.Type.MANAGED)));

    Assertions.assertEquals(List.of(other), rejection.overlappingFilesets());
    // The request is rejected before anything of it reaches the secrets.
    Mockito.verify(secretManager, Mockito.never())
        .alterSetProperty(
            Mockito.any(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any());
    Mockito.verify(secretManager, Mockito.never())
        .stageSecrets(
            Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyLong(), Mockito.any());
    assertType(converted, Fileset.Type.EXTERNAL);
    Assertions.assertEquals("comment", filesets.loadFileset(converted).comment());
    // The last type change of a request is the one that counts.
    filesets.alterFileset(
        converted,
        FilesetChange.updateType(Fileset.Type.MANAGED),
        FilesetChange.updateType(Fileset.Type.EXTERNAL));

    filesets.dropFileset(other);
    Mockito.clearInvocations(secretManager);
    filesets.alterFileset(converted, FilesetChange.updateType(Fileset.Type.MANAGED));
    assertType(converted, Fileset.Type.MANAGED);
    // An accepted conversion does reach them, so the check above is meaningful.
    Mockito.verify(secretManager)
        .stageSecrets(
            Mockito.any(), Mockito.any(), Mockito.eq("fileset"), Mockito.anyLong(), Mockito.any());
  }

  @Test
  void testConversionToExternalIsNeverChecked() throws IOException {
    createCatalogs(true);
    NameIdentifier converted = managed("s1", "converted", location("data"));
    // A catalog that leaves the storage alone does not check its own filesets.
    createCatalog("readonly", ImmutableMap.of("disable-filesystem-ops", "true"));
    createSchema("readonly", "s1");
    filesets.createFileset(
        NameIdentifierUtil.ofFileset(metalake, "readonly", "s1", "registered"),
        "comment",
        Fileset.Type.MANAGED,
        "file:" + location("data"),
        ImmutableMap.of());

    filesets.alterFileset(converted, FilesetChange.updateType(Fileset.Type.EXTERNAL));

    assertType(converted, Fileset.Type.EXTERNAL);
  }

  @Test
  void testRejectingModeRejectsWhenTheLookupFails() throws IOException {
    createCatalogs(true);
    NameIdentifier converted = external("s1", "converted", location("converted"));
    Mockito.doThrow(new IOException("no database"))
        .when(store)
        .listFilesetLocationsByPath(Mockito.anyString(), Mockito.anyList());

    Assertions.assertThrows(
        RuntimeException.class, () -> managed("s1", "created", location("data")));
    Assertions.assertThrows(
        RuntimeException.class,
        () -> filesets.alterFileset(converted, FilesetChange.updateType(Fileset.Type.MANAGED)));

    Mockito.reset(store);
    Assertions.assertFalse(filesets.filesetExists(ident("s1", "created")));
    assertType(converted, Fileset.Type.EXTERNAL);
  }

  @Test
  void testRejectingModeKeepsTheAlreadyExistsError() throws IOException {
    createCatalogs(true);
    NameIdentifier existing = managed("s1", "existing", location("data"));

    Assertions.assertThrows(
        FilesetAlreadyExistsException.class,
        () -> create(existing, Fileset.Type.MANAGED, location("data")));
  }

  @Test
  void testRejectingModeCanAcceptBothOfTwoConcurrentCreatesButKeepsTheData() throws Exception {
    createCatalogs(true);
    // Each create is held after its check until the other one is checked too, so neither sees the
    // other one.
    CyclicBarrier bothChecked = new CyclicBarrier(2);
    Mockito.doAnswer(
            invocation -> {
              Object locations = invocation.callRealMethod();
              bothChecked.await(30, TimeUnit.SECONDS);
              return locations;
            })
        .when(store)
        .listFilesetLocationsByPath(Mockito.anyString(), Mockito.anyList());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    NameIdentifier outer;
    NameIdentifier inner;
    try {
      Future<NameIdentifier> outerCreate =
          executor.submit(() -> managed("s1", "outer", location("data")));
      Future<NameIdentifier> innerCreate =
          executor.submit(() -> managed("s2", "inner", location("data/inner")));
      outer = outerCreate.get(30, TimeUnit.SECONDS);
      inner = innerCreate.get(30, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
    // The drop check reads the locations too.
    Mockito.reset(store);
    File data = new File(location("data/inner/data.txt"));
    FileUtils.writeStringToFile(data, "data", StandardCharsets.UTF_8);

    for (NameIdentifier fileset : List.of(outer, inner)) {
      Assertions.assertThrows(
          FilesetLocationInUseException.class, () -> filesets.dropFileset(fileset));
    }

    Assertions.assertTrue(data.exists());
    assertType(outer, Fileset.Type.MANAGED);
    assertType(inner, Fileset.Type.MANAGED);
  }

  private void createCatalogs(boolean reject) {
    // The setting is read when a catalog is loaded.
    config.set(Configs.FILESET_REJECT_OVERLAPPING_STORAGE_LOCATIONS, reject);
    createCatalog("c1", ImmutableMap.of());
    createSchema("c1", "s1");
    createSchema("c1", "s2");
  }

  private void createCatalog(String catalog, Map<String, String> properties) {
    catalogManager.createCatalog(
        NameIdentifier.of(metalake, catalog),
        Catalog.Type.FILESET,
        "fileset",
        "comment",
        properties);
  }

  private void createSchema(String catalog, String schema) {
    schemas.createSchema(
        NameIdentifier.of(metalake, catalog, schema), "comment", ImmutableMap.of());
  }

  private NameIdentifier ident(String schema, String name) {
    return NameIdentifierUtil.ofFileset(metalake, "c1", schema, name);
  }

  private NameIdentifier managed(String schema, String name, String location) {
    NameIdentifier ident = ident(schema, name);
    create(ident, Fileset.Type.MANAGED, location);
    return ident;
  }

  private NameIdentifier external(String schema, String name, String location) {
    NameIdentifier ident = ident(schema, name);
    create(ident, Fileset.Type.EXTERNAL, location);
    return ident;
  }

  private void create(NameIdentifier ident, Fileset.Type type, String location) {
    // Allowing an existing location does not bypass the overlap check.
    filesets.createFileset(
        ident,
        "comment",
        type,
        location,
        ImmutableMap.of("allow-existing-location-as-managed", "true"));
  }

  private String location(String relativePath) {
    return tempDir.resolve(relativePath).toString();
  }

  private String otherLocation(Relation relation) {
    return relation == Relation.OTHER_BELOW ? location("data/inner") : location("data");
  }

  private String newLocation(Relation relation) {
    return relation == Relation.OTHER_ABOVE ? location("data/inner") : location("data");
  }

  private void assertType(NameIdentifier ident, Fileset.Type type) {
    Assertions.assertEquals(type, filesets.loadFileset(ident).type());
  }

  private void assertWarned(NameIdentifier ident, NameIdentifier other) {
    String all = warnings.stream().collect(Collectors.joining("\n"));
    Assertions.assertEquals(1, warnings.size(), all);
    Assertions.assertTrue(all.contains(ident.toString()), all);
    Assertions.assertTrue(all.contains(other.toString()), all);
  }
}
