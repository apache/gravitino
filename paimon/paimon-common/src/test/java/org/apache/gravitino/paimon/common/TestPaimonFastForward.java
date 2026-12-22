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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.FileSystemBranchManager;
import org.apache.paimon.utils.TagManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Exercises recovery and concurrent reads while the native branch manager replaces history. */
class TestPaimonFastForward {
  private static final Identifier MAIN = Identifier.create("db", "events");
  private static final Identifier DEV = new Identifier("db", "events", "dev");

  @TempDir Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"main", "preview"})
  void testInterruptedCopyRollsBackAndAllowsRetry(String branch) throws Exception {
    Identifier target = new Identifier("db", "events", branch);
    try (PaimonCatalogWrapper reader = setup(target)) {
      String oldId = reader.getTable(target).id();
      FileIO io = spy(new LocalFileIO());
      doThrow(new IOException("Failed to copy snapshots"))
          .when(io)
          .copyFiles(any(), argThat(path -> path.getName().equals("snapshot")), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, target, io)) {
        assertThrows(PaimonCatalogException.class, () -> ddl.fastForwardBranch(target, "dev"));
      }
      assertFalse(Files.exists(directory.resolve("db.db/events/.rest-forward")));
      assertNotEquals(oldId, reader.getTable(target).id());
      assertOriginal(reader, target);
      reader.fastForwardBranch(target, "dev");
      assertEquals("new", reader.loadLatestSnapshot(target).orElseThrow().commitUser());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"snapshot", "tag"})
  void testRestartRecoversMissingSchemaAndPartialCopy(String interruptedDirectory)
      throws Exception {
    Path root = directory.resolve("db.db/events");
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      reader.alterTable(DEV, List.of(SchemaChange.addColumn("extra", DataTypes.INT())));
      reader.createTag(DEV, "replacement", 1L, null);
      FileIO io = spy(new LocalFileIO());
      // Bypass the ordinary exception handler to model an abrupt process exit.
      AssertionError stopped = new AssertionError("Stopped during native copy");
      doThrow(stopped)
          .when(io)
          .copyFiles(any(), argThat(path -> path.getName().equals(interruptedDirectory)), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        assertSame(
            stopped, assertThrows(AssertionError.class, () -> ddl.fastForwardBranch(MAIN, "dev")));
      }
      assertTrue(Files.exists(root.resolve(".rest-forward/target")));
      if ("snapshot".equals(interruptedDirectory)) {
        assertFalse(Files.exists(root.resolve("schema/schema-0")));
      } else {
        assertTrue(Files.exists(root.resolve("schema/schema-1")));
      }
    }
    try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("restart", options())) {
      assertOriginal(restarted, MAIN);
      assertFalse(Files.exists(root.resolve(".rest-forward")));
      assertFalse(Files.exists(root.resolve("schema/schema-1")));
      restarted.fastForwardBranch(MAIN, "dev");
      assertEquals(1L, restarted.getFileTable(MAIN).schema().id());
      assertEquals("new", restarted.loadLatestSnapshot(MAIN).orElseThrow().commitUser());
      assertEquals(List.of("replacement"), restarted.listTags(MAIN));
    }
  }

  @Test
  void testDatabaseAndSnapshotOperationsWaitForNativeCopy() throws Exception {
    CountDownLatch deleted = new CountDownLatch(1);
    CountDownLatch resume = new CountDownLatch(1);
    FileIO io = spy(new LocalFileIO());
    doAnswer(
            call -> {
              deleted.countDown();
              assertTrue(resume.await(10, TimeUnit.SECONDS));
              return call.callRealMethod();
            })
        .when(io)
        .copyFiles(any(), argThat(path -> path.getName().equals("snapshot")), eq(true));
    try (PaimonCatalogWrapper reader = setup(MAIN);
        PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
      ExecutorService pool = Executors.newFixedThreadPool(7);
      try {
        Future<?> forward = pool.submit(() -> ddl.fastForwardBranch(MAIN, "dev"));
        assertTrue(deleted.await(10, TimeUnit.SECONDS));
        CountDownLatch started = new CountDownLatch(6);
        List<Future<String>> reads =
            List.of(
                pool.submit(
                    () -> {
                      started.countDown();
                      return reader.loadLatestSnapshot(MAIN).orElseThrow().commitUser();
                    }),
                pool.submit(
                    () -> {
                      started.countDown();
                      return reader
                          .loadLatestTableSnapshot(MAIN)
                          .orElseThrow()
                          .snapshot()
                          .commitUser();
                    }),
                pool.submit(
                    () -> {
                      started.countDown();
                      return reader.loadSnapshot(MAIN, "1").commitUser();
                    }),
                pool.submit(
                    () -> {
                      started.countDown();
                      return reader.listSnapshots(MAIN).get(0).commitUser();
                    }));
        Future<List<String>> listing =
            pool.submit(
                () -> {
                  started.countDown();
                  return reader.listTables("db");
                });
        Future<PaimonCatalogException> drop =
            pool.submit(
                () -> {
                  started.countDown();
                  return assertThrows(
                      PaimonCatalogException.class, () -> reader.dropDatabase("db"));
                });
        assertTrue(started.await(10, TimeUnit.SECONDS));
        assertThrows(TimeoutException.class, () -> listing.get(100, TimeUnit.MILLISECONDS));
        assertThrows(TimeoutException.class, () -> drop.get(100, TimeUnit.MILLISECONDS));
        for (Future<String> read : reads) {
          assertThrows(TimeoutException.class, () -> read.get(100, TimeUnit.MILLISECONDS));
        }
        resume.countDown();
        forward.get(10, TimeUnit.SECONDS);
        assertEquals(List.of("events"), listing.get(10, TimeUnit.SECONDS));
        assertEquals(
            PaimonCatalogException.Reason.INVALID, drop.get(10, TimeUnit.SECONDS).reason());
        for (Future<String> read : reads) {
          assertEquals("new", read.get(10, TimeUnit.SECONDS));
        }
      } finally {
        resume.countDown();
        pool.shutdownNow();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDropDatabaseRecoversTableWithMissingSchema(boolean listFirst) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileIO io = spy(new LocalFileIO());
      AssertionError stopped = new AssertionError("Stopped before copying snapshots");
      doThrow(stopped)
          .when(io)
          .copyFiles(any(), argThat(path -> path.getName().equals("snapshot")), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        assertSame(
            stopped, assertThrows(AssertionError.class, () -> ddl.fastForwardBranch(MAIN, "dev")));
      }
    }
    Path root = directory.resolve("db.db/events");
    assertTrue(Files.exists(root.resolve(".rest-forward/target")));
    assertFalse(Files.exists(root.resolve("schema/schema-0")));
    try (PaimonCatalogWrapper restarted = new PaimonCatalogWrapper("restart", options())) {
      if (listFirst) {
        assertEquals(List.of("events"), restarted.listTables("db"));
      }
      PaimonCatalogException failure =
          assertThrows(PaimonCatalogException.class, () -> restarted.dropDatabase("db"));
      assertEquals(PaimonCatalogException.Reason.INVALID, failure.reason());
      assertTrue(Files.exists(root.resolve("schema/schema-0")));
      assertFalse(Files.exists(root.resolve(".rest-forward")));
      assertOriginal(restarted, MAIN);
    }
  }

  @Test
  void testDropDatabasePreservesBackupWhenRecoveryFails() throws Exception {
    Path root = directory.resolve("db.db/events");
    Path backup = root.resolve(".rest-forward");
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      Files.createDirectories(backup);
      for (String name : List.of("schema", "snapshot", "tag")) {
        Files.move(root.resolve(name), backup.resolve(name));
      }
      Files.writeString(backup.resolve("target"), "main");
      // The marker and backup survive a restore failure, allowing the next request to retry.
      Files.writeString(root.resolve("schema"), "blocked");
      PaimonCatalogException failure =
          assertThrows(PaimonCatalogException.class, () -> reader.dropDatabase("db"));
      assertEquals(PaimonCatalogException.Reason.FAILURE, failure.reason());
      assertTrue(Files.exists(backup.resolve("target")));
      assertTrue(Files.exists(backup.resolve("schema/schema-0")));
      Files.delete(root.resolve("schema"));
      assertEquals(List.of("events"), reader.listTables("db"));
      assertOriginal(reader, MAIN);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"snapshot-2", "tag-original"})
  void testSilentDeleteFailureRestoresTarget(String name) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      write(reader.getFileTable(MAIN), "second", 3);
      FileIO io = spy(new LocalFileIO());
      doThrow(new IOException("Temporary delete failure"))
          .when(io)
          .delete(argThat(path -> path.getName().equals(name)), eq(false));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        PaimonCatalogException failure =
            assertThrows(PaimonCatalogException.class, () -> ddl.fastForwardBranch(MAIN, "dev"));
        assertEquals(PaimonCatalogException.Reason.FAILURE, failure.reason());
      }
      assertEquals("original", reader.loadSnapshot(MAIN, "1").commitUser());
      assertEquals("second", reader.loadLatestSnapshot(MAIN).orElseThrow().commitUser());
      assertEquals(List.of("original"), reader.listTags(MAIN));
      assertFalse(Files.exists(directory.resolve("db.db/events/.rest-forward")));
      reader.fastForwardBranch(MAIN, "dev");
      assertEquals(1, reader.listSnapshots(MAIN).size());
      assertEquals("new", reader.loadLatestSnapshot(MAIN).orElseThrow().commitUser());
      assertTrue(reader.listTags(MAIN).isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"snapshot", "schema", "tag"})
  void testSilentCopyFailureRestoresTarget(String directoryName) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      reader.createTag(DEV, "replacement", 1L, null);
      FileIO io = spy(new LocalFileIO());
      doAnswer(call -> null)
          .when(io)
          .copyFiles(any(), argThat(path -> path.getName().equals(directoryName)), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        PaimonCatalogException failure =
            assertThrows(PaimonCatalogException.class, () -> ddl.fastForwardBranch(MAIN, "dev"));
        assertEquals(PaimonCatalogException.Reason.FAILURE, failure.reason());
      }
      assertOriginal(reader, MAIN);
      assertFalse(Files.exists(directory.resolve("db.db/events/.rest-forward")));
    }
  }

  @Test
  void testFastForwardFromTagPreservesEarlierSnapshotsAndTags() throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      write(reader.getFileTable(MAIN), "second", 3);
      reader.createTag(MAIN, "fork", 2L, null);
      reader.createBranch(MAIN, "release", "fork");
      write(reader.getFileTable(new Identifier("db", "events", "release")), "third", 4);
      reader.fastForwardBranch(MAIN, "release");
      assertEquals("original", reader.loadSnapshot(MAIN, "1").commitUser());
      assertEquals("second", reader.loadSnapshot(MAIN, "2").commitUser());
      assertEquals("third", reader.loadLatestSnapshot(MAIN).orElseThrow().commitUser());
      assertEquals(List.of("fork", "original"), reader.listTags(MAIN));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testBranchDdlReportsStorageFailure(boolean rename) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileIO io = spy(new LocalFileIO());
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        PaimonCatalogException failure;
        if (rename) {
          doReturn(false).when(io).rename(any(), any());
          failure =
              assertThrows(
                  PaimonCatalogException.class, () -> ddl.renameBranch(MAIN, "dev", "newbranch"));
        } else {
          doThrow(new IOException("Temporary delete failure")).when(io).delete(any(), eq(true));
          failure = assertThrows(PaimonCatalogException.class, () -> ddl.dropBranch(MAIN, "dev"));
        }
        assertEquals(PaimonCatalogException.Reason.FAILURE, failure.reason());
        assertEquals(List.of("dev"), reader.listBranches(MAIN));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testTagDeletionMustReportStorageFailure(boolean throwsException) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      Catalog catalog = mock(Catalog.class);
      FileStoreTable table = spy(reader.getFileTable(MAIN));
      FileIO io = spy(new LocalFileIO());
      TagManager tags = new TagManager(io, table.location());
      if (throwsException) {
        doThrow(new IOException("Tag could not be deleted"))
            .when(io)
            .delete(eq(tags.tagPath("original")), eq(false));
      } else {
        doReturn(false).when(io).delete(eq(tags.tagPath("original")), eq(false));
      }
      when(table.tagManager()).thenReturn(tags);
      when(catalog.getTable(MAIN)).thenReturn(table);
      try (PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options(), catalog)) {
        PaimonCatalogException failure =
            assertThrows(PaimonCatalogException.class, () -> ddl.deleteTag(MAIN, "original"));
        assertEquals(PaimonCatalogException.Reason.FAILURE, failure.reason());
        assertEquals(List.of("original"), reader.listTags(MAIN));
      }
      reader.deleteTag(MAIN, "original");
      reader.deleteTag(MAIN, "original");
      assertTrue(reader.listTags(MAIN).isEmpty());
    }
  }

  @Test
  void testSilentBranchAndTagCreationFailure() throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      Catalog catalog = mock(Catalog.class);
      FileStoreTable table = spy(reader.getFileTable(MAIN));
      when(catalog.getTable(MAIN)).thenReturn(table);
      FileIO io = spy(new LocalFileIO());
      doAnswer(call -> null).when(io).copyFile(any(), any(), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        assertEquals(
            PaimonCatalogException.Reason.FAILURE,
            assertThrows(PaimonCatalogException.class, () -> ddl.createBranch(MAIN, "empty", null))
                .reason());
      }
      doAnswer(call -> null).when(table).createTag("lost", 1L);
      try (PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("ddl", options(), catalog)) {
        assertEquals(
            PaimonCatalogException.Reason.FAILURE,
            assertThrows(PaimonCatalogException.class, () -> ddl.createTag(MAIN, "lost", 1L, null))
                .reason());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"schema-0", "tag-original", "snapshot-1"})
  void testPartialBranchCreationFromTagIsReported(String skipped) throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileIO io = spy(new LocalFileIO());
      doAnswer(call -> null)
          .when(io)
          .copyFile(any(), argThat(path -> path.getName().equals(skipped)), eq(true));
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        assertEquals(
            PaimonCatalogException.Reason.FAILURE,
            assertThrows(
                    PaimonCatalogException.class,
                    () -> ddl.createBranch(MAIN, "release", "original"))
                .reason());
      }
      assertEquals(List.of("dev"), reader.listBranches(MAIN));
      reader.createBranch(MAIN, "release", "original");
      assertOriginal(reader, new Identifier("db", "events", "release"));
      assertOriginal(reader, MAIN);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testFailedSchemaCopyAllowsRetryWithoutRemovingExistingBranches(boolean throwsException)
      throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      reader.alterTable(MAIN, List.of(SchemaChange.addColumn("amount", DataTypes.INT())));
      FileIO io = spy(new LocalFileIO());
      if (throwsException) {
        doThrow(new IOException("Stopped after schema-0"))
            .when(io)
            .copyFile(any(), argThat(path -> path.getName().equals("schema-1")), eq(true));
      } else {
        doAnswer(call -> null)
            .when(io)
            .copyFile(any(), argThat(path -> path.getName().equals("schema-0")), eq(true));
      }
      try (PaimonCatalogWrapper ddl = withCopyFault(reader, MAIN, io)) {
        assertEquals(
            PaimonCatalogException.Reason.ALREADY_EXISTS,
            assertThrows(PaimonCatalogException.class, () -> ddl.createBranch(MAIN, "dev", null))
                .reason());
        assertEquals(
            PaimonCatalogException.Reason.FAILURE,
            assertThrows(PaimonCatalogException.class, () -> ddl.createBranch(MAIN, "retry", null))
                .reason());
      }
      assertEquals(List.of("dev"), reader.listBranches(MAIN));
      assertEquals("new", reader.loadLatestSnapshot(DEV).orElseThrow().commitUser());
      reader.createBranch(MAIN, "retry", null);
      assertEquals(1L, reader.getFileTable(new Identifier("db", "events", "retry")).schema().id());
    }
  }

  @Test
  void testIncompleteBackupStopsBeforeNativeCopy() throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileIO io = spy(new LocalFileIO());
      doAnswer(call -> null)
          .when(io)
          .copyFile(any(), argThat(path -> path.getName().equals("snapshot-1")), eq(true));
      PaimonFastForward forward = new PaimonFastForward(io, reader.getFileTable(MAIN).location());
      assertThrows(
          IOException.class,
          () ->
              forward.run(
                  "main",
                  "dev",
                  1L,
                  () -> {
                    throw new AssertionError(
                        "Native copy must not start with an incomplete backup");
                  }));
      assertFalse(forward.pending());
      assertOriginal(reader, MAIN);
      reader.fastForwardBranch(MAIN, "dev");
      assertEquals("new", reader.loadLatestSnapshot(MAIN).orElseThrow().commitUser());
    }
  }

  @Test
  void testIncompleteRestoreKeepsMarkerAndRetries() throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileStoreTable table = reader.getFileTable(MAIN);
      FileIO io = spy(new LocalFileIO());
      // The old and new snapshots have the same file name. Existence alone is insufficient.
      doAnswer(call -> null)
          .when(io)
          .copyFile(
              argThat(
                  path ->
                      path.getName().equals("snapshot-1")
                          && path.getParent().getParent().getName().equals(".rest-forward")),
              any(),
              eq(true));
      PaimonFastForward forward = new PaimonFastForward(io, table.location());
      IllegalStateException failed = new IllegalStateException("Stopped after copy");
      assertSame(
          failed,
          assertThrows(
              IllegalStateException.class,
              () ->
                  forward.run(
                      "main",
                      "dev",
                      1L,
                      () -> {
                        table.branchManager().fastForward("dev");
                        throw failed;
                      })));
      assertTrue(forward.pending());
      assertOriginal(reader, MAIN);
      assertFalse(forward.pending());
    }
  }

  @Test
  void testLegacyBranchPropertyCannotRedirectMain() throws Exception {
    try (PaimonCatalogWrapper reader = setup(MAIN)) {
      FileStoreTable table = reader.getFileTable(MAIN);
      Map<String, String> options = new HashMap<>(table.schema().options());
      options.put(CoreOptions.BRANCH.key(), "dev");
      FileStoreTable legacy = table.copy(table.schema().copy(options));
      assertEquals("new", legacy.snapshotManager().latestSnapshot().commitUser());
      Catalog catalog = mock(Catalog.class);
      when(catalog.getTable(MAIN)).thenReturn(legacy);
      try (PaimonCatalogWrapper ddl = new PaimonCatalogWrapper("legacy", options(), catalog)) {
        assertOriginal(ddl, MAIN);
        assertEquals("main", ddl.getFileTable(MAIN).coreOptions().branch());
        assertEquals("new", reader.loadLatestSnapshot(DEV).orElseThrow().commitUser());
      }
    }
  }

  private Options options() {
    return Options.fromMap(Map.of("warehouse", directory.toUri().toString()));
  }

  private PaimonCatalogWrapper setup(Identifier target) throws Exception {
    try (PaimonCatalogWrapper setup = new PaimonCatalogWrapper("setup", options())) {
      setup.createDatabase("db", Map.of());
      setup.createTable(MAIN, Schema.newBuilder().column("id", DataTypes.INT()).build());
      setup.createBranch(MAIN, "dev", null);
      if (!target.getBranchNameOrDefault().equals("main")) {
        setup.createBranch(MAIN, target.getBranchName(), null);
      }
      write(setup.getFileTable(target), "original", 1);
      write(setup.getFileTable(DEV), "new", 2);
      setup.createTag(target, "original", 1L, null);
    }
    return new PaimonCatalogWrapper("reader", options());
  }

  private PaimonCatalogWrapper withCopyFault(
      PaimonCatalogWrapper reader, Identifier target, FileIO io) throws Exception {
    Catalog catalog = mock(Catalog.class);
    FileStoreTable table = spy(reader.getFileTable(target));
    when(catalog.getTable(target)).thenReturn(table);
    FileSystemBranchManager manager =
        new FileSystemBranchManager(
            io,
            table.location(),
            table.snapshotManager(),
            table.tagManager(),
            table.schemaManager(),
            null);
    when(table.branchManager()).thenReturn(manager);
    return new PaimonCatalogWrapper("ddl", options(), catalog);
  }

  private static void write(FileStoreTable table, String user, int id) throws Exception {
    try (TableWriteImpl<?> write = table.newWrite(user);
        TableCommitImpl commit = table.newCommit(user)) {
      write.write(GenericRow.of(id));
      commit.commit(write.prepareCommit());
    }
  }

  private static void assertOriginal(PaimonCatalogWrapper reader, Identifier target) {
    assertEquals(
        "original", reader.loadLatestTableSnapshot(target).orElseThrow().snapshot().commitUser());
    assertEquals(List.of("original"), reader.listTags(target));
    assertEquals(0L, reader.getFileTable(target).schema().id());
  }
}
