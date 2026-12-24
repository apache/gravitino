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
package org.apache.gravitino.paimon.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.CatalogLock;
import org.apache.paimon.catalog.CatalogLockFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Regression tests for backend selection, table identity and locked snapshot creation. */
public class TestPaimonCatalogWrapper {

  @TempDir Path directory;

  @Test
  void testListTablesFiltersBeforeLoadingMetadata() throws Exception {
    Catalog catalog = mock(Catalog.class);
    when(catalog.listTables("db")).thenReturn(List.of("hidden", "visible"));
    Table table = mock(Table.class);
    when(table.options()).thenReturn(Map.of("type", "table"));
    when(catalog.getTable(Identifier.create("db", "visible"))).thenReturn(table);
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", new Options(), catalog)) {
      List<String> result = wrapper.listTables("db", "table", "visible"::equals);
      assertEquals(List.of("visible"), result);
      verify(catalog, never()).getTable(Identifier.create("db", "hidden"));
    }
  }

  @Test
  void testTableTypeFilteringIncludesDefaultAndExactTypes() throws Exception {
    Catalog catalog = mock(Catalog.class);
    when(catalog.listTables("db")).thenReturn(List.of("default", "explicit", "format"));
    Table ordinary = mock(Table.class);
    Table explicit = mock(Table.class);
    Table format = mock(Table.class);
    when(catalog.getTable(Identifier.create("db", "default"))).thenReturn(ordinary);
    when(catalog.getTable(Identifier.create("db", "explicit"))).thenReturn(explicit);
    when(catalog.getTable(Identifier.create("db", "format"))).thenReturn(format);
    when(ordinary.options()).thenReturn(Map.of());
    when(explicit.options()).thenReturn(Map.of("type", "table"));
    when(format.options()).thenReturn(Map.of("type", "format-table"));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      assertEquals(List.of("default", "explicit"), wrapper.listTables("db", "table"));
      assertEquals(List.of("format"), wrapper.listTables("db", "format-table"));
      assertEquals(List.of("default", "explicit", "format"), wrapper.listTables("db", ""));
    }
  }

  @Test
  void testTableTypeFilteringSkipsConcurrentlyDroppedTables() throws Exception {
    Catalog catalog = mock(Catalog.class);
    when(catalog.listTables("db")).thenReturn(List.of("dropped", "remaining"));
    when(catalog.getTable(Identifier.create("db", "dropped")))
        .thenThrow(new Catalog.TableNotExistException(Identifier.create("db", "dropped")));
    Table remaining = mock(Table.class);
    when(remaining.options()).thenReturn(Map.of());
    when(catalog.getTable(Identifier.create("db", "remaining"))).thenReturn(remaining);
    when(catalog.listTables("missing")).thenThrow(new Catalog.DatabaseNotExistException("missing"));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      assertEquals(List.of("remaining"), wrapper.listTables("db", "table"));
      PaimonCatalogException error =
          assertThrows(PaimonCatalogException.class, () -> wrapper.listTables("missing", "table"));
      assertEquals(PaimonCatalogException.Reason.NOT_FOUND, error.reason());
      assertEquals(PaimonCatalogException.Resource.DATABASE, error.resource());
    }
  }

  @Test
  void testTableTypeAfterRecreationInAnotherCatalog() throws Exception {
    Identifier id = Identifier.create("db", "events");
    Options config = options();
    config.setString("cache-enabled", "true");
    try (PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", config);
        PaimonCatalogWrapper reader = new PaimonCatalogWrapper("reader", config)) {
      writer.createDatabase("db", Map.of());
      writer.createTable(id, schema());
      assertEquals(List.of("events"), reader.listTables("db", "table"));
      writer.dropTable(id);
      writer.createTable(
          id,
          Schema.newBuilder()
              .column("id", DataTypes.INT())
              .option("type", "materialized-table")
              .build());
      assertEquals(List.of("events"), reader.listTables("db", "materialized-table"));
      assertTrue(reader.listTables("db", "table").isEmpty());
    }
  }

  @Test
  void testConcurrentBranchIdentityInitializationAcrossWrappers() throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = mock(FileStoreTable.class);
    FileIO fileIO = mock(FileIO.class);
    CatalogEnvironment environment = mock(CatalogEnvironment.class);
    CatalogLockFactory factory = mock(CatalogLockFactory.class);
    CatalogLock backendLock = mock(CatalogLock.class);
    Identifier branch = new Identifier("db", "t", "b1");
    org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path("s3://bucket/t");
    org.apache.paimon.fs.Path uuidPath =
        new org.apache.paimon.fs.Path(location, "branch/branch-b1/.rest-uuid");
    when(catalog.getTable(branch)).thenReturn(table);
    when(table.location()).thenReturn(location);
    when(table.options()).thenReturn(Map.of());
    when(table.fileIO()).thenReturn(fileIO);
    when(table.catalogEnvironment()).thenReturn(environment);
    when(environment.lockFactory()).thenReturn(factory);
    when(factory.createLock(any())).thenReturn(backendLock);
    Map<String, ReentrantLock> locks = new ConcurrentHashMap<>();
    when(backendLock.runWithLock(eq("db"), anyString(), any()))
        .thenAnswer(
            invocation -> {
              ReentrantLock lock =
                  locks.computeIfAbsent(invocation.getArgument(1), key -> new ReentrantLock());
              lock.lock();
              try {
                Callable<?> action = invocation.getArgument(2);
                return action.call();
              } finally {
                lock.unlock();
              }
            });
    CyclicBarrier initialReads = new CyclicBarrier(2);
    AtomicInteger reads = new AtomicInteger();
    AtomicReference<String> stored = new AtomicReference<>();
    when(fileIO.exists(uuidPath))
        .thenAnswer(
            invocation -> {
              if (reads.incrementAndGet() <= 2) {
                initialReads.await(10, TimeUnit.SECONDS);
                return false;
              }
              return stored.get() != null;
            });
    when(fileIO.tryToWriteAtomic(eq(uuidPath), anyString()))
        .thenAnswer(
            invocation -> {
              assertTrue(locks.get(branch.getObjectName()).isHeldByCurrentThread());
              // Model an object store whose rename overwrites an existing destination.
              stored.set(invocation.getArgument(1));
              return true;
            });
    when(fileIO.readFileUtf8(uuidPath)).thenAnswer(invocation -> stored.get());
    try (PaimonCatalogWrapper first = new PaimonCatalogWrapper("test", new Options(), catalog);
        PaimonCatalogWrapper second = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        Future<String> firstId = executor.submit(() -> first.getTable(branch).id());
        Future<String> branchId = executor.submit(() -> second.getTable(branch).id());
        String id = firstId.get(20, TimeUnit.SECONDS);
        assertNotNull(id);
        assertEquals(id, branchId.get(20, TimeUnit.SECONDS));
        assertEquals(id, second.getTable(branch).id());
        assertEquals(id, first.getTable(branch).id());
        verify(fileIO, times(1)).tryToWriteAtomic(eq(uuidPath), anyString());
        verify(backendLock, times(2)).runWithLock(eq("db"), eq(branch.getObjectName()), any());
        verify(backendLock, times(2)).close();
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void testBackendLockIsClosedAfterFailedCommit() throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = mock(FileStoreTable.class);
    CatalogEnvironment environment = mock(CatalogEnvironment.class);
    CatalogLockFactory factory = mock(CatalogLockFactory.class);
    CatalogLock lock = mock(CatalogLock.class);
    Identifier identifier = Identifier.create("db", "t");
    when(catalog.getTable(identifier)).thenReturn(table);
    when(table.catalogEnvironment()).thenReturn(environment);
    when(environment.lockFactory()).thenReturn(factory);
    when(factory.createLock(any())).thenReturn(lock);
    when(lock.runWithLock(eq("db"), eq("t"), any())).thenThrow(new IOException("failed 100%"));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      PaimonCatalogException error =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.commitTable(identifier, "table-id", null, snapshot("writer")));
      assertTrue(error.getMessage().contains("failed 100%"));
      verify(lock).close();
    }
  }

  @Test
  void testJdbcBackendAndCredentialsAreUsed() throws Exception {
    Options options =
        Options.fromMap(
            Map.of(
                "catalog-backend", "jdbc",
                "jdbc-driver", "org.sqlite.JDBC",
                "jdbc-user", "test-user",
                "jdbc-password", "test-password",
                "uri", "jdbc:sqlite:" + directory.resolve("catalog.db"),
                "warehouse", directory.resolve("warehouse").toUri().toString()));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("jdbc", options)) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(Identifier.create("db", "t"), schema());
      assertEquals("jdbc", wrapper.catalogOptions().get("metastore"));
      assertEquals("test-user", wrapper.catalogOptions().get("jdbc.user"));
      assertEquals("test-password", wrapper.catalogOptions().get("jdbc.password"));
      try (Catalog nativeCatalog =
          CatalogFactory.createCatalog(CatalogContext.create(wrapper.catalogOptions()))) {
        assertTrue(nativeCatalog.listDatabases().contains("db"));
        assertNotNull(nativeCatalog.getTable(Identifier.create("db", "t")));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"filesystem", "jdbc"})
  void testDatabaseRefreshAcrossWrappers(String backend) throws Exception {
    Options config =
        Options.fromMap(
            Map.of(
                "catalog-backend",
                backend,
                "warehouse",
                directory.resolve("warehouse").toUri().toString(),
                "uri",
                "jdbc:sqlite:" + directory.resolve("db.sqlite"),
                "jdbc-driver",
                "org.sqlite.JDBC",
                "cache-enabled",
                "true"));
    try (PaimonCatalogWrapper reader = new PaimonCatalogWrapper("reader", config);
        PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", config)) {
      writer.createDatabase("db", Map.of("comment", "original"));
      assertEquals("db", reader.getDatabase("db").name());
      if ("jdbc".equals(backend)) {
        writer.alterDatabase("db", List.of(), Map.of("comment", "updated"));
        assertEquals("updated", reader.getDatabase("db").options().get("comment"));
      }
      writer.dropDatabase("db");
      assertEquals(
          PaimonCatalogException.Reason.NOT_FOUND,
          assertThrows(PaimonCatalogException.class, () -> reader.getDatabase("db")).reason());
      writer.createDatabase("db", Map.of("comment", "new"));
      assertEquals("db", reader.getDatabase("db").name());
      if ("jdbc".equals(backend)) {
        assertEquals("new", reader.getDatabase("db").options().get("comment"));
      }
    }
  }

  @Test
  void testInvalidJdbcUriDoesNotFallBackToFilesystem() {
    assertThrows(
        RuntimeException.class,
        () ->
            new PaimonCatalogWrapper(
                "jdbc",
                Options.fromMap(
                    Map.of(
                        "catalog-backend", "jdbc",
                        "uri", "jdbc:nonexistent:catalog",
                        "warehouse", directory.toUri().toString()))));
  }

  @Test
  void testRestTableIdentitySurvivesRestart() throws Exception {
    Options options = options();
    Identifier identifier = Identifier.create("db", "t");
    String id;
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options)) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(identifier, schema());
      id = wrapper.getTable(identifier).id();
    }
    try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("test", options)) {
      assertEquals(id, restarted.getTable(identifier).id());
    }
  }

  @Test
  void testExternalIdentityPersistsAndRejectsStaleCommitAfterRecreation() throws Exception {
    Options options = options();
    Identifier identifier = Identifier.create("db", "t");
    try (Catalog external = CatalogFactory.createCatalog(CatalogContext.create(options));
        PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options)) {
      external.createDatabase("db", false);
      external.createTable(identifier, schema(), false);
      String oldId = wrapper.getTable(identifier).id();
      Identifier renamed = Identifier.create("db", "renamed");
      external.renameTable(identifier, renamed, false);
      assertEquals(oldId, wrapper.getTable(renamed).id());
      external.renameTable(renamed, identifier, false);
      try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("test", options)) {
        assertEquals(oldId, restarted.getTable(identifier).id());
      }
      external.dropTable(identifier, false);
      external.createTable(identifier, schema(), false);
      assertStaleTableId(wrapper, identifier, oldId);
      String newId = wrapper.getTable(identifier).id();
      assertNotEquals(oldId, newId);
      assertStaleTableId(wrapper, identifier, oldId);
      assertFalse(Files.exists(directory.resolve("db.db/t/snapshot/snapshot-1")));
      assertTrue(wrapper.commitTable(identifier, newId, null, snapshot("new-writer")));
    }
  }

  @Test
  void testConcurrentExternalIdentityInitialization() throws Exception {
    Options options = options();
    Identifier identifier = Identifier.create("db", "t");
    try (Catalog external = CatalogFactory.createCatalog(CatalogContext.create(options));
        PaimonCatalogWrapper first = new PaimonCatalogWrapper("test", options);
        PaimonCatalogWrapper second = new PaimonCatalogWrapper("test", options)) {
      external.createDatabase("db", false);
      external.createTable(identifier, schema(), false);
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        CyclicBarrier start = new CyclicBarrier(2);
        Future<String> firstId =
            executor.submit(
                () -> {
                  start.await(10, TimeUnit.SECONDS);
                  return first.getTable(identifier).id();
                });
        Future<String> secondId =
            executor.submit(
                () -> {
                  start.await(10, TimeUnit.SECONDS);
                  return second.getTable(identifier).id();
                });
        assertEquals(firstId.get(20, TimeUnit.SECONDS), secondId.get(20, TimeUnit.SECONDS));
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void testDropAndRecreateWaitForValidatedCommit() throws Exception {
    checkConcurrentReplacement(false, false);
  }

  @Test
  void testRenameAndRecreateWaitForValidatedCommit() throws Exception {
    checkConcurrentReplacement(true, false);
  }

  @Test
  void testDropWaitsForValidatedBranchCommit() throws Exception {
    checkConcurrentReplacement(false, true);
  }

  private void checkConcurrentReplacement(boolean rename, boolean branch) throws Exception {
    Identifier source = Identifier.create("db", "t");
    Identifier target = Identifier.create("db", "moved");
    Identifier written = branch ? new Identifier("db", "t", "b1") : source;
    try (PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", options());
        PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options())) {
      ddl.createDatabase("db", Map.of());
      ddl.createTable(source, schema());
      if (branch) {
        ddl.createBranch(source, "b1", null);
      }
      String original = writer.getTable(written).id();
      checkMutationWaitsForCommit(
          writer,
          written,
          original,
          () -> {
            if (rename) {
              ddl.renameTable(source, target);
            } else {
              ddl.dropTable(source);
            }
            ddl.createTable(source, schema());
          });
      assertNotEquals(original, writer.getTable(source).id());
      assertFalse(writer.loadLatestSnapshot(source).isPresent());
      assertStaleTableId(writer, source, original);
      if (rename) {
        assertEquals("original", writer.loadLatestSnapshot(target).orElseThrow().commitUser());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testBranchRecreationRejectsOldWriterEvenWithIdenticalSchema(boolean rename)
      throws Exception {
    Identifier main = Identifier.create("db", "t");
    Identifier branch = new Identifier("db", "t", "b1");
    try (PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", options());
        PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options())) {
      ddl.createDatabase("db", Map.of());
      ddl.createTable(main, schema());
      String mainId = writer.getTable(main).id();
      ddl.createBranch(main, "b1", null);
      String oldId = writer.getTable(branch).id();
      assertNotEquals(mainId, oldId);
      assertEquals(oldId, ddl.getTable(branch).id());
      if (rename) {
        ddl.renameBranch(main, "b1", "b2");
        assertEquals(oldId, ddl.getTable(new Identifier("db", "t", "b2")).id());
      } else {
        ddl.dropBranch(main, "b1");
      }
      ddl.createBranch(main, "b1", null);
      assertStaleTableId(writer, branch, oldId);
      String newId = ddl.getTable(branch).id();
      assertNotEquals(oldId, newId);
      assertStaleTableId(writer, branch, oldId);
      assertFalse(writer.loadLatestSnapshot(branch).isPresent());
      assertTrue(writer.commitTable(branch, newId, null, snapshot("new")));
      assertEquals(mainId, writer.getTable(main).id());
      assertFalse(writer.loadLatestSnapshot(main).isPresent());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"main", "preview"})
  void testFastForwardFencesPendingWritesAcrossRestart(String targetName) throws Exception {
    Identifier main = Identifier.create("db", "t");
    Identifier target = new Identifier("db", "t", targetName);
    Identifier source = new Identifier("db", "t", "dev");
    String oldId;
    String currentId;
    try (PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", options());
        PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options())) {
      ddl.createDatabase("db", Map.of());
      ddl.createTable(main, schema());
      ddl.createBranch(main, "dev", null);
      if (!"main".equals(targetName)) {
        ddl.createBranch(main, targetName, null);
      }
      ddl.alterTable(source, List.of(SchemaChange.addColumn("amount", DataTypes.STRING())));
      oldId = writer.getTable(target).id();
      assertThrows(PaimonCatalogException.class, () -> ddl.fastForwardBranch(target, "dev"));
      assertEquals(oldId, writer.getTable(target).id());
      String sourceId = writer.getTable(source).id();
      assertTrue(writer.commitTable(source, sourceId, null, snapshot("dev", 1L, 1L)));
      ddl.fastForwardBranch(target, "dev");
      currentId = writer.getTable(target).id();
      assertNotEquals(oldId, currentId);
      assertEquals(sourceId, writer.getTable(source).id());
      assertStaleTableId(writer, target, oldId);
    }
    try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("restart", options())) {
      assertEquals(currentId, restarted.getTable(target).id());
      assertStaleTableId(restarted, target, oldId);
      assertTrue(restarted.commitTable(target, currentId, null, snapshot("fresh", 2L, 1L)));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"conflict", "missing", "intermediate"})
  void testFastForwardPreservesEveryTargetSchemaId(String history) throws Exception {
    Identifier main = Identifier.create("db", "t");
    Identifier target =
        "intermediate".equals(history) ? new Identifier("db", "t", "preview") : main;
    Identifier source = new Identifier("db", "t", "dev");
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options())) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(main, schema());
      wrapper.createBranch(main, "dev", null);
      if (!target.equals(main)) {
        wrapper.createBranch(main, "preview", null);
      }
      wrapper.alterTable(target, List.of(SchemaChange.addColumn("amount", DataTypes.INT())));
      if (!"missing".equals(history)) {
        wrapper.alterTable(source, List.of(SchemaChange.addColumn("amount", DataTypes.STRING())));
      }
      if ("intermediate".equals(history)) {
        // Both heads agree again, but a restored checkpoint can still refer to schema 1.
        for (Identifier branch : List.of(target, source)) {
          wrapper.alterTable(branch, List.of(SchemaChange.dropColumn("amount")));
        }
      }
      String id = wrapper.getTable(target).id();
      long sourceSchema = wrapper.getFileTable(source).schema().id();
      assertTrue(
          wrapper.commitTable(
              source, wrapper.getTable(source).id(), null, snapshot("dev", 1L, sourceSchema)));
      PaimonCatalogException failure =
          assertThrows(
              PaimonCatalogException.class, () -> wrapper.fastForwardBranch(target, "dev"));
      assertEquals(PaimonCatalogException.Reason.CONFLICT, failure.reason());
      assertTrue(failure.getMessage().contains("schema 1"));
      assertEquals(id, wrapper.getTable(target).id());
      assertFalse(wrapper.loadLatestSnapshot(target).isPresent());
      assertEquals(
          DataTypes.INT(),
          wrapper.getFileTable(target).schemaManager().schema(1L).fields().get(1).type());
    }
  }

  @Test
  void testInterruptedIdentityPublicationSurvivesRestartAndRetry() throws Exception {
    Identifier main = Identifier.create("db", "t");
    Identifier dev = new Identifier("db", "t", "dev");
    Path identity = directory.resolve("db.db/t/.rest-uuid");
    Path staged = identity.resolveSibling(".rest-uuid.next");
    String oldId;
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options())) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(main, schema());
      wrapper.createBranch(main, "dev", null);
      assertTrue(wrapper.commitTable(dev, wrapper.getTable(dev).id(), null, snapshot("dev")));
      oldId = wrapper.getTable(main).id();
      Files.writeString(identity, oldId);
      Catalog catalog = mock(Catalog.class);
      FileStoreTable target = spy(wrapper.getFileTable(main));
      when(catalog.getTable(main)).thenReturn(target);
      FileIO io = spy(new LocalFileIO());
      doThrow(new IOException("Interrupted after deleting the old identity"))
          .when(io)
          .rename(argThat(path -> path.getName().equals(".rest-uuid.next")), any());
      when(target.fileIO()).thenReturn(io);
      try (PaimonCatalogWrapper interrupted =
          new PaimonCatalogWrapper("fault", options(), catalog)) {
        assertThrows(
            PaimonCatalogException.class, () -> interrupted.fastForwardBranch(main, "dev"));
      }
      assertFalse(Files.exists(identity));
      assertTrue(Files.exists(staged));
      assertFalse(wrapper.loadLatestSnapshot(main).isPresent());
    }
    try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("restart", options())) {
      String recovered = restarted.getTable(main).id();
      assertEquals(Files.readString(staged), recovered);
      assertNotEquals(oldId, recovered);
      assertStaleTableId(restarted, main, oldId);
      restarted.fastForwardBranch(main, "dev");
      assertFalse(Files.exists(staged));
      assertEquals(Files.readString(identity), restarted.getTable(main).id());
      assertStaleTableId(restarted, main, recovered);
      assertEquals("dev", restarted.loadLatestSnapshot(main).orElseThrow().commitUser());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {".rest-uuid", ".rest-uuid.next"})
  void testEmptyIdentityIsReplacedWithoutRevivingInitialUuid(String file) throws Exception {
    Identifier main = Identifier.create("db", "t");
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options())) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(main, schema());
      String original = wrapper.getTable(main).id();
      Path identity = directory.resolve("db.db/t/.rest-uuid");
      Files.createFile(identity.resolveSibling(file));
      assertStaleTableId(wrapper, main, original);
      assertStaleTableId(wrapper, main, "");
      String recovered = wrapper.getTable(main).id();
      assertFalse(recovered.isBlank());
      assertNotEquals(original, recovered);
      assertEquals(recovered, Files.readString(identity));
      assertFalse(Files.exists(identity.resolveSibling(".rest-uuid.next")));
      assertStaleTableId(wrapper, main, original);
      assertTrue(wrapper.commitTable(main, recovered, null, snapshot("fresh")));
    }
  }

  @Test
  void testCommitRejectsMissingSchemaButAllowsAnExistingOlderSchema() throws Exception {
    Identifier table = Identifier.create("db", "t");
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options())) {
      wrapper.createDatabase("db", Map.of());
      wrapper.createTable(table, schema());
      String id = wrapper.getTable(table).id();
      Snapshot missing = mock(Snapshot.class);
      when(missing.id()).thenReturn(1L);
      when(missing.schemaId()).thenReturn(1L);
      when(missing.toJson()).thenThrow(new AssertionError("Missing schema must block publication"));
      assertFalse(wrapper.commitTable(table, id, null, missing));
      assertFalse(wrapper.loadLatestSnapshot(table).isPresent());
      wrapper.alterTable(table, List.of(SchemaChange.addColumn("extra", DataTypes.INT())));
      assertTrue(wrapper.commitTable(table, id, null, snapshot("old-schema")));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"drop", "rename", "forward-source", "forward-target", "create", "alter"})
  void testBranchMutationWaitsForValidatedCommit(String operation) throws Exception {
    Identifier main = Identifier.create("db", "t");
    Identifier branch = new Identifier("db", "t", "b1");
    try (PaimonCatalogWrapper writer = new PaimonCatalogWrapper("writer", options());
        PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options())) {
      ddl.createDatabase("db", Map.of());
      ddl.createTable(main, schema());
      ddl.createBranch(main, "b1", null);
      String id = writer.getTable(branch).id();
      String mainId = writer.getTable(main).id();
      switch (operation) {
        case "alter":
          checkMutationWaitsForCommit(
              writer,
              branch,
              id,
              () ->
                  ddl.alterTable(
                      branch, List.of(SchemaChange.addColumn("amount", DataTypes.INT()))));
          assertEquals(1L, writer.getFileTable(branch).schema().id());
          break;
        case "drop":
          checkMutationWaitsForCommit(writer, branch, id, () -> ddl.dropBranch(main, "b1"));
          assertFalse(ddl.listBranches(main).contains("b1"));
          break;
        case "rename":
          checkMutationWaitsForCommit(writer, branch, id, () -> ddl.renameBranch(main, "b1", "b2"));
          assertEquals(
              "original",
              writer
                  .loadLatestSnapshot(new Identifier("db", "t", "b2"))
                  .orElseThrow()
                  .commitUser());
          break;
        case "forward-source":
          checkMutationWaitsForCommit(writer, branch, id, () -> ddl.fastForwardBranch(main, "b1"));
          assertEquals("original", writer.loadLatestSnapshot(main).orElseThrow().commitUser());
          break;
        case "forward-target":
          assertTrue(writer.commitTable(branch, id, null, snapshot("branch")));
          checkMutationWaitsForCommit(
              writer, main, mainId, () -> ddl.fastForwardBranch(main, "b1"));
          assertEquals("branch", writer.loadLatestSnapshot(main).orElseThrow().commitUser());
          break;
        case "create":
          checkMutationWaitsForCommit(
              writer, main, mainId, () -> ddl.createBranch(main, "b2", null));
          assertTrue(ddl.listBranches(main).contains("b2"));
          break;
        default:
          throw new AssertionError(operation);
      }
    }
  }

  private static void checkMutationWaitsForCommit(
      PaimonCatalogWrapper writer, Identifier written, String original, Runnable mutation)
      throws Exception {
    CountDownLatch validated = new CountDownLatch(1);
    CountDownLatch publish = new CountDownLatch(1);
    CountDownLatch replacing = new CountDownLatch(1);
    Snapshot pending = mock(Snapshot.class);
    when(pending.id())
        .thenAnswer(
            call -> {
              validated.countDown();
              assertTrue(publish.await(10, TimeUnit.SECONDS));
              return 1L;
            });
    when(pending.toJson()).thenReturn(snapshot("original").toJson());
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<Boolean> commit =
          executor.submit(() -> writer.commitTable(written, original, null, pending));
      assertTrue(validated.await(10, TimeUnit.SECONDS));
      Future<?> replacement =
          executor.submit(
              () -> {
                replacing.countDown();
                mutation.run();
              });
      assertTrue(replacing.await(10, TimeUnit.SECONDS));
      assertThrows(TimeoutException.class, () -> replacement.get(250, TimeUnit.MILLISECONDS));
      publish.countDown();
      assertTrue(commit.get(10, TimeUnit.SECONDS));
      replacement.get(10, TimeUnit.SECONDS);
    } finally {
      publish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void testConcurrentFilesystemCommitsWithoutBackendLock() throws Exception {
    Options options = options();
    Identifier identifier = Identifier.create("db", "t");
    try (PaimonCatalogWrapper first = new PaimonCatalogWrapper("test", options);
        PaimonCatalogWrapper second = new PaimonCatalogWrapper("test", options)) {
      first.createDatabase("db", Map.of());
      first.createTable(identifier, schema());
      String tableId = first.getTable(identifier).id();
      assertNull(first.getFileTable(identifier).catalogEnvironment().lockFactory());
      ExecutorService executor = Executors.newFixedThreadPool(2);
      CyclicBarrier start = new CyclicBarrier(2);
      try {
        Future<Boolean> left =
            executor.submit(
                () -> {
                  start.await(10, TimeUnit.SECONDS);
                  return first.commitTable(identifier, tableId, null, snapshot("left"));
                });
        Future<Boolean> right =
            executor.submit(
                () -> {
                  start.await(10, TimeUnit.SECONDS);
                  return second.commitTable(identifier, tableId, null, snapshot("right"));
                });
        boolean leftCommitted = left.get(20, TimeUnit.SECONDS);
        assertNotEquals(leftCommitted, right.get(20, TimeUnit.SECONDS));
        assertEquals(
            leftCommitted ? "left" : "right",
            first.loadLatestSnapshot(identifier).orElseThrow().commitUser());
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"main", "b1"})
  void testConcurrentRestAndNativeCommitsShareBackendLock(String branch) throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = mock(FileStoreTable.class);
    CatalogEnvironment environment = mock(CatalogEnvironment.class);
    CatalogLockFactory factory = mock(CatalogLockFactory.class);
    CatalogLock backendLock = mock(CatalogLock.class);
    SnapshotManager snapshots = mock(SnapshotManager.class);
    FileIO fileIO = mock(FileIO.class);
    Identifier identifier = new Identifier("db", "t", branch);
    org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path("s3://bucket/t");
    when(table.location()).thenReturn(location);
    org.apache.paimon.fs.Path identity =
        new org.apache.paimon.fs.Path(location, "branch/branch-b1/.rest-uuid");
    when(fileIO.exists(identity)).thenReturn(true);
    when(fileIO.readFileUtf8(identity)).thenReturn("table-id");
    SchemaManager schemas = mock(SchemaManager.class);
    when(table.schemaManager()).thenReturn(schemas);
    when(schemas.schemaExists(0L)).thenReturn(true);
    org.apache.paimon.fs.Path snapshotPath =
        new org.apache.paimon.fs.Path("s3://bucket/t/branch/snapshot-1");
    when(catalog.getTable(identifier)).thenReturn(table);
    when(table.options()).thenReturn(Map.of(PaimonCatalogWrapper.TABLE_UUID_OPTION, "table-id"));
    when(table.catalogEnvironment()).thenReturn(environment);
    when(environment.lockFactory()).thenReturn(factory);
    when(factory.createLock(any())).thenReturn(backendLock);
    when(table.snapshotManager()).thenReturn(snapshots);
    when(table.fileIO()).thenReturn(fileIO);
    when(snapshots.snapshotPath(1L)).thenReturn(snapshotPath);
    ReentrantLock storageLock = new ReentrantLock();
    when(backendLock.runWithLock(eq("db"), eq(identifier.getObjectName()), any()))
        .thenAnswer(
            invocation -> {
              storageLock.lock();
              try {
                Callable<?> action = invocation.getArgument(2);
                return action.call();
              } finally {
                storageLock.unlock();
              }
            });
    AtomicReference<String> stored = new AtomicReference<>();
    when(fileIO.exists(snapshotPath))
        .thenAnswer(
            invocation -> {
              assertTrue(storageLock.isHeldByCurrentThread());
              return stored.get() != null;
            });
    when(fileIO.tryToWriteAtomic(eq(snapshotPath), anyString()))
        .thenAnswer(
            invocation -> {
              assertTrue(storageLock.isHeldByCurrentThread());
              // Model object storage that overwrites on rename unless protected by an external
              // lock.
              stored.set(invocation.getArgument(1));
              return true;
            });
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        CyclicBarrier start = new CyclicBarrier(2);
        Callable<Boolean> restWriter =
            () -> {
              start.await(10, TimeUnit.SECONDS);
              return wrapper.commitTable(identifier, "table-id", null, snapshot("writer"));
            };
        Callable<Boolean> nativeWriter =
            () -> {
              start.await(10, TimeUnit.SECONDS);
              try (Lock nativeLock = Lock.fromCatalog(backendLock, identifier)) {
                return nativeLock.runWithLock(
                    () -> {
                      if (fileIO.exists(snapshotPath)) {
                        return false;
                      }
                      return fileIO.tryToWriteAtomic(snapshotPath, "native-snapshot");
                    });
              }
            };
        Future<Boolean> first = executor.submit(restWriter);
        Future<Boolean> second = executor.submit(nativeWriter);
        assertNotEquals(first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS));
        verify(fileIO, times(1)).tryToWriteAtomic(eq(snapshotPath), anyString());
        verify(backendLock, times(2)).runWithLock(eq("db"), eq(identifier.getObjectName()), any());
        verify(backendLock, times(2)).close();
      } finally {
        executor.shutdownNow();
      }
    }
  }

  private Options options() {
    return Options.fromMap(Map.of("warehouse", directory.toUri().toString()));
  }

  private static void assertStaleTableId(
      PaimonCatalogWrapper wrapper, Identifier identifier, String tableId) {
    PaimonCatalogException failure =
        assertThrows(
            PaimonCatalogException.class,
            () -> wrapper.commitTable(identifier, tableId, null, snapshot("old-writer")));
    assertEquals(PaimonCatalogException.Reason.NOT_FOUND, failure.reason());
    assertEquals(PaimonCatalogException.Resource.TABLE, failure.resource());
  }

  @Test
  void testCheckpointAndRollbackShareFilesystemTableLock() throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = mock(FileStoreTable.class);
    SnapshotManager snapshots = mock(SnapshotManager.class);
    FileIO fileIO = mock(FileIO.class);
    Identifier identifier = Identifier.create("db", "t");
    org.apache.paimon.fs.Path location =
        new org.apache.paimon.fs.Path(directory.resolve("table").toUri().toString());
    org.apache.paimon.fs.Path snapshotPath = new org.apache.paimon.fs.Path(location, "snapshot");
    when(catalog.getTable(identifier)).thenReturn(table);
    when(table.location()).thenReturn(location);
    when(table.catalogEnvironment()).thenReturn(mock(CatalogEnvironment.class));
    when(table.options()).thenReturn(Map.of(PaimonCatalogWrapper.TABLE_UUID_OPTION, "table-id"));
    when(table.snapshotManager()).thenReturn(snapshots);
    when(table.fileIO()).thenReturn(fileIO);
    when(snapshots.snapshotPath(1L)).thenReturn(snapshotPath);
    when(snapshots.tryGetSnapshot(1L)).thenReturn(snapshot("writer"));
    SchemaManager schemas = mock(SchemaManager.class);
    when(table.schemaManager()).thenReturn(schemas);
    when(schemas.schemaExists(0L)).thenReturn(true);

    CountDownLatch writerReady = new CountDownLatch(1);
    CountDownLatch rollbackStarted = new CountDownLatch(1);
    CountDownLatch preconditionChecked = new CountDownLatch(1);
    AtomicReference<Long> latest = new AtomicReference<>();
    when(fileIO.tryToWriteAtomic(eq(snapshotPath), anyString()))
        .thenAnswer(
            invocation -> {
              writerReady.countDown();
              assertTrue(rollbackStarted.await(5, TimeUnit.SECONDS));
              assertFalse(preconditionChecked.await(200, TimeUnit.MILLISECONDS));
              return true;
            });
    doAnswer(
            invocation -> {
              latest.set(1L);
              return null;
            })
        .when(snapshots)
        .commitLatestHint(1L);
    when(snapshots.latestSnapshotId())
        .thenAnswer(
            invocation -> {
              preconditionChecked.countDown();
              return latest.get();
            });
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", new Options(), catalog)) {
      ExecutorService executor = Executors.newFixedThreadPool(2);
      try {
        Future<Boolean> commit =
            executor.submit(
                () -> wrapper.commitTable(identifier, "table-id", null, snapshot("writer")));
        assertTrue(writerReady.await(5, TimeUnit.SECONDS));
        Future<PaimonCatalogException> rollback =
            executor.submit(
                () -> {
                  rollbackStarted.countDown();
                  return assertThrows(
                      PaimonCatalogException.class,
                      () -> wrapper.rollbackTable(identifier, 1L, 0L));
                });
        assertTrue(commit.get(5, TimeUnit.SECONDS));
        assertEquals(
            PaimonCatalogException.Reason.INVALID, rollback.get(5, TimeUnit.SECONDS).reason());
        verify(table, never()).rollbackTo(1L);
      } finally {
        executor.shutdownNow();
      }
    }
  }

  @Test
  void testBranchAndTagPreserveTableAndSnapshotNotFoundResource() throws Exception {
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("test", options())) {
      wrapper.createDatabase("db", Map.of());
      Identifier missing = Identifier.create("db", "missing_table");
      for (Runnable action :
          List.<Runnable>of(
              () -> wrapper.dropBranch(missing, "b1"),
              () -> wrapper.renameBranch(missing, "b1", "b2"),
              () -> wrapper.fastForwardBranch(missing, "b1"),
              () -> wrapper.listTags(missing),
              () -> wrapper.deleteTag(missing, "t1"))) {
        PaimonCatalogException error = assertThrows(PaimonCatalogException.class, action::run);
        assertEquals(PaimonCatalogException.Reason.NOT_FOUND, error.reason());
        assertEquals(PaimonCatalogException.Resource.TABLE, error.resource());
        assertEquals("missing_table", error.resourceName());
      }

      Identifier emptyTable = Identifier.create("db", "empty_table");
      wrapper.createTable(emptyTable, schema());
      PaimonCatalogException noSnapshot =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.createTag(emptyTable, "tag1", null, null));
      assertEquals(PaimonCatalogException.Reason.NOT_FOUND, noSnapshot.reason());
      assertEquals(PaimonCatalogException.Resource.SNAPSHOT, noSnapshot.resource());
      assertEquals("latest", noSnapshot.resourceName());
    }
  }

  @Test
  void testRegisterTableValidatesLocationAgainstWarehouse() {
    Catalog catalog = mock(Catalog.class);
    Options options = Options.fromMap(Map.of("warehouse", "s3://bucket/warehouse"));
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", options, catalog)) {
      Identifier table = Identifier.create("db", "t");
      for (String invalid :
          List.of(
              "",
              "file:///tmp/t",
              "s3://bucket/warehouse",
              "s3://bucket/warehouse/",
              "s3://other-bucket/warehouse/db/t",
              "s3://bucket/warehouse_other/db/t",
              "s3://bucket/warehouse/../escape",
              "s3://bucket/warehouse/db/t?x=1")) {
        PaimonCatalogException error =
            assertThrows(PaimonCatalogException.class, () -> wrapper.registerTable(table, invalid));
        assertEquals(PaimonCatalogException.Reason.INVALID, error.reason());
      }
      verify(catalog, never()).registerTable(any(), any());
      String valid = "s3://bucket/warehouse/db/t";
      wrapper.registerTable(table, valid);
      verify(catalog).registerTable(table, valid);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void testCreateDatabaseAcceptsNullOptions() throws Exception {
    Catalog catalog = mock(Catalog.class);
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", new Options(), catalog)) {
      wrapper.createDatabase("db", null);
      verify(catalog).createDatabase("db", false, Collections.emptyMap());
    }
  }

  @Test
  void testBranchAndTagErrorResourcesAreDisambiguated() throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = mock(FileStoreTable.class);
    BranchManager branches = mock(BranchManager.class);
    when(catalog.getTable(Identifier.create("db", "t"))).thenReturn(table);
    when(table.branchManager()).thenReturn(branches);
    doThrow(new IllegalArgumentException("Branch name 'target' already exists."))
        .when(branches)
        .renameBranch("source", "target");
    doThrow(new IllegalArgumentException("Tag missing_tag doesn't exist."))
        .when(branches)
        .createBranch("feature", "missing_tag");
    doThrow(
            new IllegalArgumentException(
                "Cannot create tag because given snapshot #9 doesn't exist."))
        .when(table)
        .createTag("tag9", 9L);
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", new Options(), catalog)) {
      PaimonCatalogException renameConflict =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.renameBranch(Identifier.create("db", "t"), "source", "target"));
      assertEquals(PaimonCatalogException.Reason.ALREADY_EXISTS, renameConflict.reason());
      assertEquals(PaimonCatalogException.Resource.BRANCH, renameConflict.resource());
      assertEquals("target", renameConflict.resourceName());

      PaimonCatalogException missingFromTag =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.createBranch(Identifier.create("db", "t"), "feature", "missing_tag"));
      assertEquals(PaimonCatalogException.Reason.NOT_FOUND, missingFromTag.reason());
      assertEquals(PaimonCatalogException.Resource.TAG, missingFromTag.resource());
      assertEquals("missing_tag", missingFromTag.resourceName());

      PaimonCatalogException missingSnapshot =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.createTag(Identifier.create("db", "t"), "tag9", 9L, null));
      assertEquals(PaimonCatalogException.Reason.NOT_FOUND, missingSnapshot.reason());
      assertEquals(PaimonCatalogException.Resource.SNAPSHOT, missingSnapshot.resource());
      assertEquals("9", missingSnapshot.resourceName());
    }
  }

  @Test
  void testReservedTablePropertyThrowsInvalidCatalogException() {
    Catalog catalog = mock(Catalog.class);
    Options options = new Options();
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", options, catalog)) {
      Schema schema =
          new Schema(
              List.of(new DataField(0, "id", DataTypes.INT())),
              List.of(),
              List.of(),
              Map.of(PaimonCatalogWrapper.TABLE_UUID_OPTION, "spoofed"),
              null);
      PaimonCatalogException error =
          assertThrows(
              PaimonCatalogException.class,
              () -> wrapper.createTable(Identifier.create("db", "t"), schema));
      assertEquals(PaimonCatalogException.Reason.INVALID, error.reason());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void testCommitTableSucceedsWhenLatestHintFails(@TempDir Path warehouse) throws Exception {
    FileStoreTable table = mock(FileStoreTable.class);
    Catalog catalog = mock(Catalog.class);
    SnapshotManager snapshots = mock(SnapshotManager.class);
    SchemaManager schemas = mock(SchemaManager.class);
    FileIO fileIO = mock(FileIO.class);
    org.apache.paimon.fs.Path snapshotPath = new org.apache.paimon.fs.Path("snapshot-1");
    when(catalog.getTable(Identifier.create("db", "t"))).thenReturn(table);
    when(table.options()).thenReturn(Map.of(PaimonCatalogWrapper.TABLE_UUID_OPTION, "id-1"));
    when(table.location()).thenReturn(new org.apache.paimon.fs.Path(warehouse.toUri()));
    when(table.snapshotManager()).thenReturn(snapshots);
    when(table.schemaManager()).thenReturn(schemas);
    when(table.fileIO()).thenReturn(fileIO);
    when(table.catalogEnvironment()).thenReturn(CatalogEnvironment.empty());
    when(snapshots.latestSnapshot()).thenReturn(null);
    when(snapshots.snapshotPath(1L)).thenReturn(snapshotPath);
    when(schemas.schemaExists(0L)).thenReturn(true);
    when(fileIO.exists(snapshotPath)).thenReturn(false);
    when(fileIO.tryToWriteAtomic(eq(snapshotPath), any())).thenReturn(true);
    doThrow(new IOException("hint write failed")).when(snapshots).commitLatestHint(1L);
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", new Options(), catalog)) {
      assertTrue(wrapper.commitTable(Identifier.create("db", "t"), "id-1", null, snapshot("w")));
    }
  }

  @Test
  void testLoadSnapshotFallsBackToNumericTagName() throws Exception {
    try (PaimonCatalogWrapper wrapper = new PaimonCatalogWrapper("c", options())) {
      wrapper.createDatabase("db", Map.of());
      Identifier table = Identifier.create("db", "numeric_tag");
      wrapper.createTable(table, schema());
      String id = wrapper.getTable(table).id();
      assertTrue(wrapper.commitTable(table, id, null, snapshot("writer")));
      wrapper.createTag(table, "20261218", 1L, null);
      assertEquals(1L, wrapper.loadSnapshot(table, "20261218").id());
    }
  }

  private static Schema schema() {
    return new Schema(
        List.of(new DataField(0, "id", DataTypes.INT())), List.of(), List.of(), Map.of(), null);
  }

  private static Snapshot snapshot(String writer) {
    return snapshot(writer, 1L, 0L);
  }

  private static Snapshot snapshot(String writer, long id, long schemaId) {
    return new Snapshot(
        id,
        schemaId,
        "base",
        0L,
        "delta",
        0L,
        null,
        null,
        null,
        writer,
        null,
        0L,
        Snapshot.CommitKind.APPEND,
        0L,
        0L,
        0L,
        null,
        null,
        null,
        Map.of(),
        null,
        null);
  }
}
