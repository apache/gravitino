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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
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
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.gravitino.catalog.hadoop.fs.Constants;
import org.apache.gravitino.catalog.hadoop.fs.HDFSFileSystemProxy;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.AuthenticationConfig;
import org.apache.gravitino.catalog.hadoop.fs.kerberos.KerberosConfig;
import org.apache.gravitino.exceptions.GravitinoRuntimeException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests that GVFS caches HDFS file systems under the login settings of their properties. */
public class TestGvfsHdfsLoginSettings {

  private static final String METALAKE = "metalake";
  private static final Path HDFS_PATH = new Path("hdfs://localhost:8020/fileset/a");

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

    // Each one differs from the first in one setting that the authority of the path leaves out.
    // Listed here, not read from the code under test, so that dropping a setting fails this test.
    List<Map<String, String>> variants =
        ImmutableList.of(
            with(kerberos, AuthenticationConfig.AUTH_TYPE_KEY, "simple"),
            with(kerberos, KerberosConfig.PRINCIPAL_KEY, "svc@B.COM"),
            with(kerberos, KerberosConfig.KEY_TAB_URI_KEY, "file:///etc/b.keytab"),
            with(kerberos, Constants.HADOOP_KRB5_CONF, "/etc/b-krb5.conf"),
            with(kerberos, CONFIG_RESOURCES, "/etc/b-core-site.xml"));
    Set<FileSystem> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    seen.add(base);
    for (Map<String, String> variant : variants) {
      FileSystem fs = ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(variant));
      assertTrue(seen.add(fs), "Shared a file system with " + variant);
    }
    // The five Kerberos variants all share one authority before the separator, while simple drops
    // the Kerberos principal from its resolved settings.
    assertEquals(
        2,
        ops.internalFileSystemCache().asMap().keySet().stream()
            .map(key -> BaseGVFSOperations.withoutLoginSettings(key.authority()))
            .distinct()
            .count());
    assertEquals(6, ops.internalFileSystemCache().asMap().size());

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

    // Resolved once, on the calling thread; the loader does not resolve again.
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
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());
    assertEquals(1, ops.internalLoginSettingsCache().asMap().size());

    ops.close();
    assertEquals(0, ops.internalLoginSettingsCache().asMap().size());

    // A lookup that puts settings after close() removes them, as their keys may hold secrets.
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());
    assertEquals(0, ops.internalLoginSettingsCache().asMap().size());
  }

  @Test
  public void testClosingDuringALookupDropsTheSettingsItPuts() {
    LoginTrackingOps ops = newOps();
    // Closes while the lookup resolves its settings, before it puts them.
    ops.beforeResolve =
        () -> {
          ops.beforeResolve = null;
          try {
            ops.close();
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        };

    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());

    assertEquals(0, ops.internalLoginSettingsCache().asMap().size());
  }

  @Test
  public void testClosingTwiceKeepsBothCachesEmpty() throws Exception {
    LoginTrackingOps ops = newOps();
    ops.getActualFileSystemByPath(HDFS_PATH, kerberosProperties());

    ops.close();
    ops.close();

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
    try {
      Future<FileSystem> owner =
          pool.submit(() -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
      assertTrue(entered.await(10, TimeUnit.SECONDS));

      Thread waiter =
          new Thread(
              () -> {
                GravitinoRuntimeException e =
                    assertThrows(
                        GravitinoRuntimeException.class,
                        () -> ops.getActualFileSystemByPath(HDFS_PATH, new HashMap<>(properties)));
                assertTrue(e.getMessage().contains(HDFS_PATH.toString()), e.getMessage());
                assertTrue(e.getCause() instanceof InterruptedException);
                interruptedFlagObserved.set(Thread.currentThread().isInterrupted());
              });
      waiter.start();
      awaitInFlightWaiter(ops, properties);
      waiter.interrupt();
      waiter.join(10_000);
      assertTrue(interruptedFlagObserved.get());

      release.countDown();
      assertNotNull(owner.get(10, TimeUnit.SECONDS));
      assertEquals(1, ops.resolved.size());
      assertTrue(ops.inFlightHdfsLoginResolutions.isEmpty());
    } finally {
      release.countDown();
      pool.shutdownNow();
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
    assertNull(BaseGVFSOperations.withoutLoginSettings(null));
  }

  private LoginTrackingOps newOps() {
    LoginTrackingOps ops = new LoginTrackingOps(newConf());
    opened.add(ops);
    return ops;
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
    @Nullable private volatile RuntimeException createFailure;

    LoginTrackingOps(Configuration configuration) {
      super(configuration);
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
      if (createFailure != null) {
        throw createFailure;
      }
      created.add(hadoopConf);
      return mock(FileSystem.class);
    }
  }
}
