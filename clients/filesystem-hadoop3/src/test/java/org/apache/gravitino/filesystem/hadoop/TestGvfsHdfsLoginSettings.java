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
package org.apache.gravitino.filesystem.hadoop;

import static org.apache.gravitino.catalog.hadoop.fs.Constants.CONFIG_RESOURCES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.hadoop.fs.Constants;
import org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProxy;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.AuthenticationConfig;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.KerberosConfig;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests that GVFS caches HDFS file systems under the login settings of their properties. */
public class TestGvfsHdfsLoginSettings {

  private static final String METALAKE = "metalake";
  private static final Path HDFS_PATH = new Path("hdfs://localhost:8020/fileset/a");
  private static final String SECRET_KEYTAB_URI = "http://user:secret@host/k.keytab";

  @TempDir File tempDir;

  private final List<BaseGVFSOperations> opened = new ArrayList<>();

  @AfterEach
  public void closeOperations() throws IOException {
    for (BaseGVFSOperations ops : opened) {
      ops.close();
    }
  }

  @Test
  public void testLoginSettingsSeparateFileSystemsOfOneAuthority() throws Exception {
    Map<String, String> kerberos =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@A.COM");
    LoginTrackingOps ops = newOps();
    FileSystem base = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(kerberos));
    // A property that is not a login setting does not split the file system.
    assertSame(
        base, ops.getActualFileSystemByPath(HDFS_PATH, with(kerberos, "gvfs.test.unrelated", "x")));

    // Each one differs from the first in one login setting. Listed here, not read from the code
    // under test, so that dropping a setting fails this test.
    List<Map<String, String>> variants =
        ImmutableList.of(
            with(kerberos, AuthenticationConfig.AUTH_TYPE_KEY, "simple"),
            with(kerberos, KerberosConfig.PRINCIPAL_KEY, "svc@B.COM"),
            with(kerberos, KerberosConfig.KEY_TAB_URI_KEY, "file:///etc/b.keytab"),
            with(kerberos, Constants.HADOOP_KRB5_CONF, "/etc/b-krb5.conf"),
            with(kerberos, CONFIG_RESOURCES, "/etc/b-core-site.xml"),
            with(kerberos, AuthenticationConfig.IMPERSONATION_ENABLE_KEY, "true"));
    Set<FileSystem> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    seen.add(base);
    for (Map<String, String> variant : variants) {
      FileSystem fs = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(variant));
      assertTrue(seen.add(fs), "Shared a file system with " + variant);
    }
    // Before the separator, simple drops the Kerberos principal and impersonation changes its flag;
    // the other Kerberos variants share the authority of the first and differ only after it.
    assertEquals(
        3,
        ops.internalFileSystemCache().asMap().keySet().stream()
            .map(key -> BaseGVFSOperations.withoutLoginSettings(key.authority()))
            .distinct()
            .count());
    assertEquals(7, ops.internalFileSystemCache().asMap().size());

    // A principal that only a config.resources file holds, through a variable of the properties.
    File resource =
        writeResource(
            "principal-site.xml",
            Constants.HADOOP_SECURITY_PRINCIPAL,
            "svc/${gvfs.test.host}@A.COM");
    Map<String, String> fromResources =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath(),
            "gvfs.test.host",
            "a");
    FileSystem hostA = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(fromResources));
    FileSystem hostB =
        ops.getActualFileSystemByPath(HDFS_PATH, with(fromResources, "gvfs.test.host", "b"));
    assertNotSame(hostA, hostB);

    // The same settings share one file system, including auth type differing only in case.
    assertSame(base, ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(kerberos)));
    assertSame(
        base,
        ops.getActualFileSystemByPath(
            HDFS_PATH, with(kerberos, AuthenticationConfig.AUTH_TYPE_KEY, "KERBEROS")));
  }

  @Test
  public void testAbsentAuthorityAndLiteralNullAuthorityStayDistinct() {
    LoginTrackingOps ops = newOps();
    Map<String, String> simple = ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "simple");

    FileSystem absent = ops.getActualFileSystemByPath(new Path("hdfs:///fileset/a"), simple);
    FileSystem literalNull =
        ops.getActualFileSystemByPath(new Path("hdfs://null/fileset/a"), simple);

    assertNotSame(absent, literalNull);
    assertEquals(2, ops.internalFileSystemCache().asMap().size());
  }

  @Test
  public void testNonHdfsPathResolvesNoLoginSettings() {
    LoginTrackingOps ops = newOps();
    FileSystem fs =
        ops.getActualFileSystemByPath(
            new Path(tempDir.toURI().toString()),
            new HashMap<>(ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "kerberos")));

    assertNotNull(fs);
    assertTrue(ops.resolved.isEmpty());
    assertTrue(ops.created.isEmpty());
    assertEquals(0, ops.internalLoginSettingsCache().asMap().size());
    String authority =
        Iterables.getOnlyElement(ops.internalFileSystemCache().asMap().keySet()).authority();
    assertTrue(
        authority == null || authority.indexOf(HDFSFileSystemProxy.LOGIN_SETTINGS_SEPARATOR) < 0);
  }

  @Test
  public void testColdLookupLogsInWithTheConfigurationItResolved() {
    LoginTrackingOps ops = newOps();
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());

    // Resolved once; the loader does not resolve again.
    assertEquals(1, ops.resolved.size());
    assertEquals(1, ops.created.size());
    assertSame(ops.resolved.get(0), ops.created.get(0));

    // Both caches hit: nothing is resolved or created.
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());
    assertEquals(1, ops.resolved.size());
    assertEquals(1, ops.created.size());
  }

  @Test
  public void testCachedSettingsLogInWithTheConfigurationTheyWereCheckedWith() {
    LoginTrackingOps ops = newOps();
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());
    // Settings hit, file system miss.
    ops.internalFileSystemCache().invalidateAll();
    ops.resolved.clear();
    ops.created.clear();

    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());

    // Resolved once in the loader to check the cached settings, and that configuration logs in;
    // recording only the last one would let a second resolution pass.
    assertEquals(1, ops.resolved.size());
    assertEquals(1, ops.created.size());
    assertSame(ops.resolved.get(0), ops.created.get(0));
  }

  @Test
  public void testSettingsCacheKeepsACopyOfTheProperties() {
    LoginTrackingOps ops = newOps();
    Map<String, String> properties = kerberosProperties();
    ops.getActualFileSystemByPath(HDFS_PATH, properties);

    properties.put("gvfs.test.changed", "later");

    assertNotNull(ops.internalLoginSettingsCache().getIfPresent(kerberosProperties()));
  }

  @Test
  public void testStaleSettingsAreReplacedAndTheLookupRetried() throws Exception {
    File resource =
        writeResource("principal-site.xml", Constants.HADOOP_SECURITY_PRINCIPAL, "svc/a@A.COM");
    Map<String, String> properties =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            CONFIG_RESOURCES,
            resource.getAbsolutePath());
    LoginTrackingOps ops = newOps();
    FileSystem first = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties));
    ops.internalFileSystemCache().invalidateAll();
    writeResource("principal-site.xml", Constants.HADOOP_SECURITY_PRINCIPAL, "svc/b@A.COM");

    FileSystem second = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties));

    assertNotSame(first, second);
    // The cold lookup, the failed check and the retry each resolved once.
    assertEquals(3, ops.resolved.size());
    assertEquals(2, ops.created.size());
    assertSame(ops.resolved.get(2), ops.created.get(1));
    assertEquals(
        "svc/b@A.COM",
        ops.internalLoginSettingsCache()
            .getIfPresent(properties)
            .settings
            .get(KerberosConfig.PRINCIPAL_KEY));
    String authority =
        Iterables.getOnlyElement(ops.internalFileSystemCache().asMap().keySet()).authority();
    assertTrue(authority.contains("svc%2Fb%40A.COM"), authority);
    assertEquals(
        "svc/b@localhost:8020?impersonation_enabled=false",
        BaseGVFSOperations.withoutLoginSettings(authority));
  }

  @Test
  public void testLookupFailsWhenTheSettingsKeepChanging() {
    Map<String, String> properties = ImmutableMap.copyOf(kerberosProperties());
    LoginTrackingOps ops = newOps();
    ops.internalLoginSettingsCache()
        .put(
            properties,
            new BaseGVFSOperations.HdfsLogin(
                null, ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "stale")));
    // As if another lookup cached stale settings again while this one checked the first ones, so
    // the retry fails the check too.
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          ops.internalLoginSettingsCache()
              .put(
                  properties,
                  new BaseGVFSOperations.HdfsLogin(
                      null, ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "stale again")));
        };

    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));

    assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
    assertTrue(e.getMessage().contains("changed while getting"), e.getMessage());
    assertNull(e.getCause());
    assertEquals(2, ops.resolved.size());
    assertTrue(ops.created.isEmpty());
  }

  @Test
  public void testUnreadableResourcesFailTheLookupWithThePath() throws Exception {
    // A file that does not exist does not fail the resolution; a malformed one does.
    File resource = writeRaw("broken-site.xml", "<configuration><property>");
    LoginTrackingOps ops = newOps();

    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () ->
                ops.getActualFileSystemByPath(
                    HDFS_PATH,
                    with(kerberosProperties(), CONFIG_RESOURCES, resource.getAbsolutePath())));

    assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
    assertNotNull(e.getCause());
    assertTrue(ops.created.isEmpty());
  }

  @Test
  public void testResourcesBrokenAfterCachingFailTheCheckWithThePath() throws Exception {
    File resource =
        writeResource("principal-site.xml", Constants.HADOOP_SECURITY_PRINCIPAL, "svc/a@A.COM");
    Map<String, String> properties =
        with(kerberosProperties(), CONFIG_RESOURCES, resource.getAbsolutePath());
    LoginTrackingOps ops = newOps();
    ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties));
    ops.internalFileSystemCache().invalidateAll();
    writeRaw("principal-site.xml", "<configuration><property>");

    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));

    assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
    assertNotNull(e.getCause());
    // The failure surfaces from the check; the cached settings are not removed for a retry.
    assertNotNull(ops.internalLoginSettingsCache().getIfPresent(properties));
    assertEquals(1, ops.created.size());
  }

  @Test
  public void testCreationFailureIsNotReportedAsAResolutionFailure() {
    LoginTrackingOps ops = newOps();
    RuntimeException failure = new IllegalStateException("login failed");
    ops.createFailure = failure;

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));

    assertSame(failure, e);
  }

  @Test
  public void testClosingDropsTheSettingsAndThosePutAfterwards() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem first = ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());
    assertEquals(1, ops.internalLoginSettingsCache().asMap().size());

    ops.close();
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    assertTrue(ops.cacheCleaner().isShutdown());
    verify(first, times(1)).close();

    // A lookup after close() is rejected and caches neither settings nor a FileSystem.
    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));
    assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
    assertTrue(e.getMessage().contains("closed"), e.getMessage());
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    assertEquals(1, ops.resolved.size());
    assertEquals(1, ops.created.size());
  }

  @Test
  public void testClosingWhileResolvingCachesNoSettings() {
    LoginTrackingOps ops = newOps();
    // Closes while the lookup resolves its settings, so the put sees the cache closed and
    // filesystem creation is rejected without leaking a FileSystem.
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          try {
            ops.close();
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        };

    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));

    assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
    assertTrue(e.getMessage().contains("closed"), e.getMessage());
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    // No FileSystem was created; late-creation close cleanup is covered by
    // testClosingWhileCreatingFileSystemClosesAndDropsIt.
    assertTrue(ops.created.isEmpty());
  }

  @Test
  public void testClosingWhileCreatingFileSystemClosesAndDropsIt() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem lateFs = mock(FileSystem.class);
    ops.nextFileSystem = lateFs;
    CountDownLatch enteredCreate = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    ops.beforeCreate =
        () -> {
          ops.beforeCreate = null;
          enteredCreate.countDown();
          try {
            assertTrue(closeCompleted.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        };

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<FileSystem> lookup =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));
      assertTrue(enteredCreate.await(10, TimeUnit.SECONDS));

      ops.close();
      closeCompleted.countDown();

      ExecutionException e =
          assertThrows(ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
      assertTrue(e.getCause() instanceof GravitinoRuntimeException);
      assertTrue(e.getCause().getMessage().contains("closed"), e.getCause().getMessage());
      assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
      assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
      assertTrue(ops.allCreatedFileSystems().isEmpty());
      assertTrue(ops.cacheCleaner().isShutdown());
      verify(lateFs, times(1)).close();
    } finally {
      closeCompleted.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testLateFileSystemCloseFailureIsSuppressedOnClosedError() throws Exception {
    for (Exception closeError :
        Arrays.asList(new IOException("late io close"), new IllegalStateException("late rt"))) {
      LoginTrackingOps ops = newOps();
      FileSystem lateFs = mock(FileSystem.class);
      doThrow(closeError).when(lateFs).close();
      ops.nextFileSystem = lateFs;
      CountDownLatch enteredCreate = new CountDownLatch(1);
      CountDownLatch closeCompleted = new CountDownLatch(1);
      ops.beforeCreate =
          () -> {
            ops.beforeCreate = null;
            enteredCreate.countDown();
            try {
              assertTrue(closeCompleted.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new RuntimeException(e);
            }
          };

      ExecutorService pool = Executors.newSingleThreadExecutor();
      try {
        Future<FileSystem> lookup =
            pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));
        assertTrue(enteredCreate.await(10, TimeUnit.SECONDS));

        ops.close();
        closeCompleted.countDown();

        ExecutionException e =
            assertThrows(ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
        assertTrue(e.getCause() instanceof GravitinoRuntimeException);
        assertTrue(e.getCause().getMessage().contains("closed"), e.getCause().getMessage());
        assertEquals(1, e.getCause().getSuppressed().length);
        assertSame(closeError, e.getCause().getSuppressed()[0]);
        assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
        assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
        assertTrue(ops.allCreatedFileSystems().isEmpty());
        verify(lateFs, times(1)).close();
      } finally {
        closeCompleted.countDown();
        pool.shutdownNow();
      }
    }
  }

  @Test
  public void testClosingAfterTrackingBeforeCachingDropsEntryAndClosesOnce() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem trackedFs = mock(FileSystem.class);
    ops.nextFileSystem = trackedFs;
    CountDownLatch enteredAfterTrack = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    ops.afterTrack =
        () -> {
          ops.afterTrack = null;
          enteredAfterTrack.countDown();
          try {
            assertTrue(closeCompleted.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        };

    ExecutorService pool = Executors.newSingleThreadExecutor();
    try {
      Future<FileSystem> lookup =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));
      assertTrue(enteredAfterTrack.await(10, TimeUnit.SECONDS));

      ops.close();
      closeCompleted.countDown();

      ExecutionException e =
          assertThrows(ExecutionException.class, () -> lookup.get(10, TimeUnit.SECONDS));
      assertTrue(e.getCause() instanceof GravitinoRuntimeException);
      assertTrue(e.getCause().getMessage().contains("closed"), e.getCause().getMessage());
      assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
      assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
      assertTrue(ops.allCreatedFileSystems().isEmpty());
      verify(trackedFs, times(1)).close();
    } finally {
      closeCompleted.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testClosingTwiceKeepsBothCachesEmpty() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem fs = ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());

    ops.close();
    ops.close();

    verify(fs, times(1)).close();
    assertEquals(0, ops.internalLoginSettingsCache().asMap().size());
    assertEquals(0, ops.internalFileSystemCache().asMap().size());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
  }

  @Test
  public void testHdfsFileSystemLogsInWithTheGivenConfiguration() throws Exception {
    // The real proxy, with simple authentication: creating it does not reach the NameNode.
    BaseGVFSOperations ops = new DefaultGVFSOperations(newConf());
    opened.add(ops);
    Map<String, String> properties = ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "simple");
    Configuration hadoopConf = HDFSFileSystemProxy.hadoopConfiguration(properties);

    try (FileSystem fs =
        ops.createHdfsFileSystem(new Path("hdfs://localhost:1/x"), properties, hadoopConf)) {
      // A proxy that resolved the configuration again would hold another instance.
      assertSame(hadoopConf, fs.getConf());
    }
  }

  @Test
  public void testConcurrentMissesShareOneLoginSettingsResolution() throws Exception {
    LoginTrackingOps ops = newOps();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ops.beforeResolve =
        () -> {
          entered.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        };

    Map<String, String> properties = kerberosProperties();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<FileSystem> first =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      Future<FileSystem> second =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      awaitInFlightWaiter(ops, properties);
      release.countDown();

      FileSystem fs1 = first.get(10, TimeUnit.SECONDS);
      FileSystem fs2 = second.get(10, TimeUnit.SECONDS);
      assertSame(fs1, fs2);
      assertEquals(1, ops.resolved.size());
      assertEquals(1, ops.created.size());
      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testConcurrentCallersSharingOneResolutionDoNotShareOneConfiguration()
      throws Exception {
    LoginTrackingOps ops = newOps();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          entered.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        };

    // Two distinct HDFS paths with the same properties: both share the single-flight login
    // resolution, then miss distinct file system cache keys and must each log in with their own
    // Configuration instance.
    Map<String, String> properties = kerberosProperties();
    Path pathA = new Path("hdfs://nn1:8020/fileset/a");
    Path pathB = new Path("hdfs://nn2:8020/fileset/b");
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<FileSystem> first =
          pool.submit(() -> ops.getActualFileSystemByPath(pathA, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      Future<FileSystem> second =
          pool.submit(() -> ops.getActualFileSystemByPath(pathB, new HashMap<>(properties)));
      awaitInFlightWaiter(ops, properties);
      release.countDown();

      FileSystem fs1 = first.get(10, TimeUnit.SECONDS);
      FileSystem fs2 = second.get(10, TimeUnit.SECONDS);
      assertNotSame(fs1, fs2);
      assertEquals(2, ops.created.size());
      assertNotSame(ops.created.get(0), ops.created.get(1));
      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testConcurrentWaiterReportsFailureWithOwnPathAndRecovers() throws Exception {
    LoginTrackingOps ops = newOps();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    RuntimeException rootFailure = new IllegalStateException("broken xml");
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          entered.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          throw rootFailure;
        };

    Map<String, String> properties = kerberosProperties();
    Path pathA = new Path("hdfs://nn1:8020/fileset/a");
    Path pathB = new Path("hdfs://nn2:8020/fileset/b");
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<FileSystem> first =
          pool.submit(() -> ops.getActualFileSystemByPath(pathA, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      Future<FileSystem> second =
          pool.submit(() -> ops.getActualFileSystemByPath(pathB, new HashMap<>(properties)));
      awaitInFlightWaiter(ops, properties);
      release.countDown();

      ExecutionException e1 =
          assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
      assertTrue(e1.getCause() instanceof GravitinoRuntimeException);
      assertTrue(e1.getCause().getMessage().contains(pathA.toString()), e1.getCause().getMessage());
      assertSame(rootFailure, e1.getCause().getCause());

      ExecutionException e2 =
          assertThrows(ExecutionException.class, () -> second.get(10, TimeUnit.SECONDS));
      assertTrue(e2.getCause() instanceof GravitinoRuntimeException);
      assertTrue(e2.getCause().getMessage().contains(pathB.toString()), e2.getCause().getMessage());
      assertSame(rootFailure, e2.getCause().getCause());

      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
      // A subsequent lookup after the failed resolution recovers cleanly.
      FileSystem recovered = ops.getActualFileSystemByPath(pathA, new HashMap<>(properties));
      assertNotNull(recovered);
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testInterruptedWaiterRestoresInterruptFlagWithoutBreakingOwner() throws Exception {
    LoginTrackingOps ops = newOps();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          entered.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
        };

    Map<String, String> properties = kerberosProperties();
    ExecutorService pool = Executors.newSingleThreadExecutor();
    AtomicBoolean interruptedFlagObserved = new AtomicBoolean();
    AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
    try {
      Future<FileSystem> owner =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));

      Thread waiter =
          new Thread(
              () -> {
                try {
                  GravitinoRuntimeException e =
                      assertThrows(
                          GravitinoRuntimeException.class,
                          () ->
                              ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
                  assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
                  assertTrue(e.getCause() instanceof InterruptedException);
                  interruptedFlagObserved.set(Thread.currentThread().isInterrupted());
                } catch (Throwable t) {
                  waiterFailure.set(t);
                }
              });
      waiter.start();
      awaitInFlightWaiter(ops, properties);
      waiter.interrupt();
      waiter.join(10_000);
      assertFalse(waiter.isAlive(), "The waiter did not finish");
      if (waiterFailure.get() != null) {
        throw new AssertionError("The waiter failed", waiterFailure.get());
      }
      assertTrue(interruptedFlagObserved.get());

      release.countDown();
      assertNotNull(owner.get(10, TimeUnit.SECONDS));
      assertEquals(1, ops.resolved.size());
      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
      // The owner still cached its settings, so the next lookup resolves nothing.
      assertNotNull(ops.internalLoginSettingsCache().getIfPresent(properties));
      ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties));
      assertEquals(1, ops.resolved.size());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testConcurrentWaiterRethrowsTheErrorOfTheOwner() throws Exception {
    LoginTrackingOps ops = newOps();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ResolutionError rootFailure = new ResolutionError("resolution failed");
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          entered.countDown();
          try {
            assertTrue(release.await(10, TimeUnit.SECONDS));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          throw rootFailure;
        };

    Map<String, String> properties = kerberosProperties();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<FileSystem> first =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      Future<FileSystem> second =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      awaitInFlightWaiter(ops, properties);
      release.countDown();

      // Errors are not wrapped, neither for the owner nor for the waiter.
      ExecutionException e1 =
          assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
      assertSame(rootFailure, e1.getCause());
      ExecutionException e2 =
          assertThrows(ExecutionException.class, () -> second.get(10, TimeUnit.SECONDS));
      assertSame(rootFailure, e2.getCause());
      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  public void testClosingRightBeforeThePutDropsTheSettings() {
    LoginTrackingOps ops = newOps();
    // Closes after the put saw the cache open, so only the check after the put can remove them.
    ops.beforePut =
        () -> {
          ops.beforePut = null;
          try {
            ops.close();
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        };

    GravitinoRuntimeException e =
        assertThrows(
            GravitinoRuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));

    assertTrue(e.getMessage().contains("closed"), e.getMessage());
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    assertTrue(ops.created.isEmpty());
  }

  @Test
  public void testSettingsCacheTakesTheExpiryOfTheFileSystemCache() {
    Configuration conf = newConf();
    conf.setLong(
        GravitinoVirtualFileSystemConfiguration
            .FS_GRAVITINO_FILESET_CACHE_EVICTION_MILLS_AFTER_ACCESS_KEY,
        12345L);
    LoginTrackingOps ops = newOps(conf);

    assertEquals(
        12345L,
        ops.internalFileSystemCache()
            .policy()
            .expireAfterAccess()
            .get()
            .getExpiresAfter(TimeUnit.MILLISECONDS));
    assertEquals(
        12345L,
        ops.internalLoginSettingsCache()
            .policy()
            .expireAfterAccess()
            .get()
            .getExpiresAfter(TimeUnit.MILLISECONDS));
    assertEquals(1000L, ops.internalLoginSettingsCache().policy().eviction().get().getMaximum());
  }

  @Test
  public void testExpiredSettingsAreRemovedWithoutAnyLookup() {
    Configuration conf = newConf();
    conf.setLong(
        GravitinoVirtualFileSystemConfiguration
            .FS_GRAVITINO_FILESET_CACHE_EVICTION_MILLS_AFTER_ACCESS_KEY,
        200L);
    LoginTrackingOps ops = newOps(conf);
    ops.internalLoginSettingsCache()
        .put(
            kerberosProperties(),
            new BaseGVFSOperations.HdfsLogin(
                null, ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "kerberos")));

    // asMap().isEmpty() runs no cache maintenance, so without a scheduler the expired entry stays.
    Awaitility.await()
        .atMost(10, TimeUnit.SECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .until(() -> ops.internalLoginSettingsCache().asMap().isEmpty());
  }

  @Test
  public void testFailingToCloseAFileSystemStillDropsTheSettings() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem fs1 = mock(FileSystem.class);
    FileSystem fs2 = mock(FileSystem.class);
    FileSystem fs3 = mock(FileSystem.class);
    RuntimeException failure1 = new RuntimeException("close failed 1");
    RuntimeException failure2 = new RuntimeException("close failed 2");
    doThrow(failure1).when(fs1).close();
    doThrow(failure2).when(fs2).close();

    ops.nextFileSystem = fs1;
    assertSame(
        fs1,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-fail-1:8020/fileset/a"), kerberosProperties()));
    ops.nextFileSystem = fs2;
    assertSame(
        fs2,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-fail-2:8020/fileset/a"), kerberosProperties()));
    ops.nextFileSystem = fs3;
    assertSame(
        fs3,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-fail-3:8020/fileset/a"), kerberosProperties()));
    assertEquals(1, ops.internalLoginSettingsCache().asMap().size());

    RuntimeException e = assertThrows(RuntimeException.class, ops::close);

    // Iteration order of allCreatedFileSystems is unspecified, so check the unordered failure pair.
    assertEquals(1, e.getSuppressed().length);
    Set<Throwable> failures = Collections.newSetFromMap(new IdentityHashMap<>());
    failures.add(e);
    failures.add(e.getSuppressed()[0]);
    assertTrue(failures.contains(failure1));
    assertTrue(failures.contains(failure2));
    verify(fs1, times(1)).close();
    verify(fs2, times(1)).close();
    verify(fs3, times(1)).close();
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    assertTrue(ops.cacheCleaner().isShutdown());
    assertTrue(ops.cacheCleaner().awaitTermination(5, TimeUnit.SECONDS));
  }

  @Test
  public void testCloseRethrowsErrorAfterClosingRemainingFileSystems() throws Exception {
    LoginTrackingOps ops = newOps();
    FileSystem fs1 = mock(FileSystem.class);
    FileSystem fs2 = mock(FileSystem.class);
    FileSystem fs3 = mock(FileSystem.class);
    ResolutionError error1 = new ResolutionError("fatal close error 1");
    ResolutionError error2 = new ResolutionError("fatal close error 2");
    doThrow(error1).when(fs1).close();
    doThrow(error2).when(fs2).close();

    ops.nextFileSystem = fs1;
    assertSame(
        fs1,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-error-1:8020/fileset/a"), kerberosProperties()));
    ops.nextFileSystem = fs2;
    assertSame(
        fs2,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-error-2:8020/fileset/a"), kerberosProperties()));
    ops.nextFileSystem = fs3;
    assertSame(
        fs3,
        ops.getActualFileSystemByPath(
            new Path("hdfs://close-error-3:8020/fileset/a"), kerberosProperties()));

    ResolutionError thrown = assertThrows(ResolutionError.class, ops::close);

    // Two failing FSs ensure iteration order cannot mask aborting the close loop on Error.
    assertEquals(1, thrown.getSuppressed().length);
    Set<Throwable> errors = Collections.newSetFromMap(new IdentityHashMap<>());
    errors.add(thrown);
    errors.add(thrown.getSuppressed()[0]);
    assertTrue(errors.contains(error1));
    assertTrue(errors.contains(error2));
    verify(fs1, times(1)).close();
    verify(fs2, times(1)).close();
    verify(fs3, times(1)).close();
    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
    assertTrue(ops.cacheCleaner().isShutdown());
    assertTrue(ops.cacheCleaner().awaitTermination(5, TimeUnit.SECONDS));
  }

  @Test
  public void testCloseWithCloseOnEvictionClosesCachedFileSystemOnce() throws Exception {
    Configuration conf = newConf();
    conf.setBoolean(
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_CACHE_CLOSE_ON_EVICTION_KEY,
        true);
    LoginTrackingOps ops = newOps(conf);
    FileSystem fs = mock(FileSystem.class);
    ops.nextFileSystem = fs;
    Path path = new Path("hdfs://close-on-eviction-once-nn:8020/fileset/a");

    try (LogCapture capture = new LogCapture()) {
      assertSame(fs, ops.getActualFileSystemByPath(path, kerberosProperties()));

      ops.close();
      ops.internalFileSystemCache().cleanUp();

      // Wait until the async removal listener has executed for this entry before asserting count.
      assertLoggedWithoutLoginSettings(
          capture, Level.DEBUG, "Removing FileSystem from cache", expectedLoggedAuthority(path));
      assertTrue(ForkJoinPool.commonPool().awaitQuiescence(10, TimeUnit.SECONDS));
    }

    verify(fs, times(1)).close();
    assertTrue(ops.internalFileSystemCache().asMap().isEmpty());
    assertTrue(ops.allCreatedFileSystems().isEmpty());
  }

  @Test
  public void testGvfsCloseRemovesFromHadoopCacheWhenOperationsCloseThrows() throws Exception {
    Configuration gvfsConf = newConf();
    gvfsConf.set("fs.gvfs.impl", GravitinoVirtualFileSystem.class.getName());
    gvfsConf.setBoolean("fs.gvfs.impl.disable.cache", false);
    gvfsConf.set(
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_HOOK_CLASS,
        ThrowingCloseHook.class.getName());
    URI gvfsUri = URI.create("gvfs://fileset");

    FileSystem gvfs1 = FileSystem.get(gvfsUri, gvfsConf);
    FileSystem gvfs2 = null;
    GravitinoVirtualFileSystem gravitinoFs = (GravitinoVirtualFileSystem) gvfs1;
    ThrowingCloseHook hook = (ThrowingCloseHook) gravitinoFs.getHook();
    FileSystem trackedFs = mock(FileSystem.class);
    try {
      RuntimeException hookFailure = new IllegalStateException("hook close failed");
      hook.closeFailure = hookFailure;

      RuntimeException opsFailure = new IllegalStateException("fs close failed");
      doThrow(opsFailure).when(trackedFs).close();
      gravitinoFs.getOperations().allCreatedFileSystems().add(trackedFs);

      RuntimeException thrown = assertThrows(RuntimeException.class, gvfs1::close);

      assertSame(hookFailure, thrown);
      assertEquals(1, thrown.getSuppressed().length);
      assertSame(opsFailure, thrown.getSuppressed()[0]);
      verify(trackedFs, times(1)).close();
      assertTrue(gravitinoFs.getOperations().cacheCleaner().isShutdown());

      // super.close() removed gvfs1 from Hadoop's FileSystem.CACHE, so FileSystem.get returns a
      // fresh open instance instead of the permanently closed gvfs1.
      gvfs2 = FileSystem.get(gvfsUri, gvfsConf);
      assertNotSame(gvfs1, gvfs2);
    } finally {
      hook.closeFailure = null;
      gravitinoFs.getOperations().allCreatedFileSystems().remove(trackedFs);
      try {
        gvfs1.close();
      } finally {
        if (gvfs2 != null && gvfs2 != gvfs1) {
          gvfs2.close();
        }
      }
    }
  }

  @Test
  public void testGvfsCloseIgnoresSelfSuppressionWhenStagesThrowSameException() throws Exception {
    RuntimeException shared = new IllegalStateException("shared failure");
    Configuration gvfsConf = newConf();
    gvfsConf.set(
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_HOOK_CLASS,
        ThrowingCloseHook.class.getName());
    GravitinoVirtualFileSystem gvfs =
        new GravitinoVirtualFileSystem() {
          @Override
          public boolean exists(Path f) {
            return true;
          }

          @Override
          public boolean delete(Path f, boolean recursive) {
            throw shared;
          }
        };
    gvfs.initialize(URI.create("gvfs://fileset"), gvfsConf);
    ThrowingCloseHook hook = (ThrowingCloseHook) gvfs.getHook();
    hook.closeFailure = shared;
    FileSystem trackedFs = mock(FileSystem.class);
    doThrow(shared).when(trackedFs).close();
    gvfs.getOperations().allCreatedFileSystems().add(trackedFs);
    assertTrue(gvfs.deleteOnExit(new Path("gvfs://fileset/c/s/f/x")));

    RuntimeException thrown = assertThrows(RuntimeException.class, gvfs::close);

    assertSame(shared, thrown);
    assertEquals(0, thrown.getSuppressed().length);
    verify(trackedFs, times(1)).close();
    assertTrue(gvfs.getOperations().cacheCleaner().isShutdown());
  }

  @Test
  public void testClosingAfterFailedHdfsLoginShutsDownCacheCleaner() throws Exception {
    LoginTrackingOps ops = newOps();
    RuntimeException failure = new IllegalStateException("login failed");
    ops.createFailure = failure;

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () -> ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties()));
    assertSame(failure, e);
    assertEquals(1, ops.internalLoginSettingsCache().asMap().size());
    // Caching the resolved settings before login fails schedules expiry on cacheCleaner.
    Awaitility.await()
        .atMost(5, TimeUnit.SECONDS)
        .pollInterval(20, TimeUnit.MILLISECONDS)
        .until(() -> ops.cacheCleaner().getPoolSize() > 0);

    ops.close();

    assertTrue(ops.internalLoginSettingsCache().asMap().isEmpty());
    assertTrue(ops.cacheCleaner().isShutdown());
    assertTrue(ops.cacheCleaner().awaitTermination(5, TimeUnit.SECONDS));
  }

  @Test
  public void testRemovalLogLeavesOutTheLoginSettings() {
    // A host no other test uses, so that a late removal from another test is not selected.
    Path path = new Path("hdfs://redaction-debug-nn:8020/fileset/a");
    LoginTrackingOps ops = newOps();
    try (LogCapture capture = new LogCapture()) {
      ops.getActualFileSystemByPath(path, propertiesWithSecretKeytab());
      ops.internalFileSystemCache().invalidateAll();

      // The removal listener runs on another thread.
      assertLoggedWithoutLoginSettings(
          capture, Level.DEBUG, "Removing FileSystem from cache", expectedLoggedAuthority(path));
    }
  }

  @Test
  public void testCloseFailureLogLeavesOutTheLoginSettings() {
    Configuration conf = newConf();
    conf.setBoolean(
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_FILESET_CACHE_CLOSE_ON_EVICTION_KEY,
        true);
    LoginTrackingOps ops = newOps(conf);
    FileSystem fs = mock(FileSystem.class);
    try {
      doThrow(new IOException("close failed")).when(fs).close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    ops.nextFileSystem = fs;
    // A host no other test uses, so that a late close failure from another test is not selected.
    Path path = new Path("hdfs://redaction-error-nn:8020/fileset/a");
    try (LogCapture capture = new LogCapture()) {
      ops.getActualFileSystemByPath(path, propertiesWithSecretKeytab());
      ops.internalFileSystemCache().invalidateAll();

      assertLoggedWithoutLoginSettings(
          capture, Level.ERROR, "Failed to close cached FileSystem", expectedLoggedAuthority(path));
    }
  }

  private static void awaitInFlightWaiter(BaseGVFSOperations ops, Map<String, String> properties)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      CompletableFuture<BaseGVFSOperations.HdfsLogin> inFlight =
          ops.inFlightHdfsLoginResolutions.get(properties);
      if (inFlight != null && inFlight.getNumberOfDependents() > 0) {
        return;
      }
      Thread.sleep(5);
    }
    throw new AssertionError("Timed out waiting for second thread to join in-flight resolution");
  }

  @Test
  public void testWithoutLoginSettingsStripsEncodedSettings() {
    Map<String, String> settings =
        ImmutableMap.of(
            AuthenticationConfig.AUTH_TYPE_KEY,
            "kerberos",
            KerberosConfig.PRINCIPAL_KEY,
            "svc@A.COM",
            KerberosConfig.KEY_TAB_URI_KEY,
            "http://secret:token@host/svc.keytab");
    String encoded = HDFSFileSystemProxy.encodeLoginSettings(settings);
    String authority =
        HDFSFileSystemProxy.loginSettingsToAuthority(
            "svc@localhost:8020?impersonation_enabled=false", encoded);

    assertEquals(
        "svc@localhost:8020?impersonation_enabled=false",
        BaseGVFSOperations.withoutLoginSettings(authority));
    assertEquals("plain-authority", BaseGVFSOperations.withoutLoginSettings("plain-authority"));
    assertEquals(
        "prefix|part",
        BaseGVFSOperations.withoutLoginSettings(
            HDFSFileSystemProxy.loginSettingsToAuthority("prefix|part", encoded)));
    assertNull(BaseGVFSOperations.withoutLoginSettings(null));
  }

  private LoginTrackingOps newOps() {
    return newOps(newConf());
  }

  private LoginTrackingOps newOps(Configuration conf) {
    LoginTrackingOps ops = new LoginTrackingOps(conf);
    opened.add(ops);
    return ops;
  }

  // An HDFS lookup whose resolved settings hold a keytab URI with a password in it.
  private static Map<String, String> propertiesWithSecretKeytab() {
    return with(kerberosProperties(), KerberosConfig.KEY_TAB_URI_KEY, SECRET_KEYTAB_URI);
  }

  // The principal without its realm, then the authority of the path and the impersonation flag.
  private static String expectedLoggedAuthority(Path path) {
    return "svc@" + path.toUri().getAuthority() + "?impersonation_enabled=false";
  }

  // Waits for a message with the prefix and the authority of this test, then checks that every
  // such message stops the authority before the login settings. The selection does not require
  // ", user=" right after the authority, so that a message that leaks the settings is selected and
  // fails here rather than timing out.
  private static void assertLoggedWithoutLoginSettings(
      LogCapture capture, Level level, String prefix, String authority) {
    String selector = "authority=" + authority;
    List<String> selected =
        Awaitility.await()
            .atMost(10, TimeUnit.SECONDS)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(() -> capture.messages(level, prefix, selector), list -> !list.isEmpty());
    for (String message : selected) {
      assertTrue(message.contains(selector + ", user="), message);
      assertFalse(message.contains("secret"), message);
      assertFalse(message.indexOf(HDFSFileSystemProxy.LOGIN_SETTINGS_SEPARATOR) >= 0, message);
    }
  }

  private static Configuration newConf() {
    Configuration conf = new Configuration();
    conf.set(GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_CLIENT_METALAKE_KEY, METALAKE);
    conf.set(
        GravitinoVirtualFileSystemConfiguration.FS_GRAVITINO_SERVER_URI_KEY,
        "http://localhost:8090");
    return conf;
  }

  private static Map<String, String> kerberosProperties() {
    return with(
        ImmutableMap.of(AuthenticationConfig.AUTH_TYPE_KEY, "kerberos"),
        KerberosConfig.PRINCIPAL_KEY,
        "svc@A.COM");
  }

  private static Map<String, String> with(Map<String, String> base, String key, String value) {
    Map<String, String> result = new HashMap<>(base);
    result.put(key, value);
    return result;
  }

  private File writeResource(String name, String key, String value) throws IOException {
    return writeRaw(
        name,
        "<configuration><property><name>"
            + key
            + "</name><value>"
            + value
            + "</value></property></configuration>");
  }

  private File writeRaw(String name, String content) throws IOException {
    File file = new File(tempDir, name);
    Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  /** Records the configurations resolved and logged in with, and creates no real file system. */
  private static class LoginTrackingOps extends DefaultGVFSOperations {
    private final List<Configuration> resolved = new CopyOnWriteArrayList<>();
    private final List<Configuration> created = new CopyOnWriteArrayList<>();
    @Nullable private volatile Runnable beforeResolve;
    @Nullable private volatile Runnable beforePut;
    @Nullable private volatile Runnable beforeCreate;
    @Nullable private volatile Runnable afterTrack;
    @Nullable private volatile RuntimeException createFailure;
    // Returned by the next creation instead of a fresh mock.
    @Nullable private volatile FileSystem nextFileSystem;

    LoginTrackingOps(Configuration configuration) {
      super(configuration);
    }

    @Override
    void beforePutLoginSettings() {
      if (beforePut != null) {
        beforePut.run();
      }
    }

    @Override
    void afterTrackCreatedFileSystem() {
      if (afterTrack != null) {
        afterTrack.run();
      }
    }

    @Override
    HdfsLogin resolveHdfsLogin(Map<String, String> properties) {
      if (beforeResolve != null) {
        beforeResolve.run();
      }
      HdfsLogin login = super.resolveHdfsLogin(properties);
      resolved.add(login.configuration);
      return login;
    }

    @Override
    FileSystem createHdfsFileSystem(
        Path path, Map<String, String> properties, Configuration hadoopConf) {
      if (beforeCreate != null) {
        beforeCreate.run();
      }
      if (createFailure != null) {
        throw createFailure;
      }
      created.add(hadoopConf);
      FileSystem next = nextFileSystem;
      nextFileSystem = null;
      return next != null ? next : mock(FileSystem.class);
    }
  }

  /** Hook whose close() can throw an injected unchecked exception to test GVFS shutdown cleanup. */
  public static final class ThrowingCloseHook extends NoOpHook {
    @Nullable volatile RuntimeException closeFailure;

    @Override
    public void close() {
      RuntimeException failure = closeFailure;
      closeFailure = null;
      if (failure != null) {
        throw failure;
      }
    }
  }

  /** An Error of this test, so that the one rethrown cannot be one the JVM threw. */
  private static final class ResolutionError extends Error {
    ResolutionError(String message) {
      super(message);
    }
  }

  /** Captures what BaseGVFSOperations logs at DEBUG and above, until closed. */
  private static final class LogCapture implements AutoCloseable {
    private static final String LOGGER_NAME = BaseGVFSOperations.class.getName();

    private final List<LogEvent> events = new CopyOnWriteArrayList<>();
    private final LoggerContext context;
    @Nullable private final LoggerConfig previous;

    LogCapture() {
      context =
          (LoggerContext) LogManager.getContext(BaseGVFSOperations.class.getClassLoader(), false);
      previous = context.getConfiguration().getLoggers().get(LOGGER_NAME);
      Appender appender = mock(Appender.class);
      when(appender.getName()).thenReturn("gvfsLoginSettingsCapture");
      when(appender.isStarted()).thenReturn(true);
      doAnswer(
              invocation -> {
                events.add(((LogEvent) invocation.getArgument(0)).toImmutable());
                return null;
              })
          .when(appender)
          .append(any(LogEvent.class));
      LoggerConfig loggerConfig = new LoggerConfig(LOGGER_NAME, Level.DEBUG, true);
      loggerConfig.addAppender(appender, Level.DEBUG, null);
      context.getConfiguration().removeLogger(LOGGER_NAME);
      context.getConfiguration().addLogger(LOGGER_NAME, loggerConfig);
      context.updateLoggers();
    }

    // The messages at the level that start with the prefix and contain the fragment.
    List<String> messages(Level level, String prefix, String fragment) {
      List<String> messages = new ArrayList<>();
      for (LogEvent event : events) {
        String message = event.getMessage().getFormattedMessage();
        if (level.equals(event.getLevel())
            && message.startsWith(prefix)
            && message.contains(fragment)) {
          messages.add(message);
        }
      }
      return messages;
    }

    @Override
    public void close() {
      context.getConfiguration().removeLogger(LOGGER_NAME);
      if (previous != null) {
        context.getConfiguration().addLogger(LOGGER_NAME, previous);
      }
      context.updateLoggers();
    }
  }
}
