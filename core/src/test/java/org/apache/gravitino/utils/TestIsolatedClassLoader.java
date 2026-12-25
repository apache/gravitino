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

package org.apache.gravitino.utils;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests class isolation and shared-class visibility across context-classloader changes. */
public class TestIsolatedClassLoader {

  private static final String PROVIDER = "org.apache.gravitino.oss.fixture.LazyProvider";
  private static final String EXTERNAL_CLASS = "org.example.classloader.ExternalClass";

  @TempDir private static Path tempDir;

  private static URL fixtureJar;

  private IsolatedClassLoader classLoader;
  private Method isCatalogClassMethod;

  /** Builds classes outside the application classpath, including a lazily resolved dependency. */
  @BeforeAll
  public static void createFixtureJar() throws IOException {
    Path sources = Files.createDirectories(tempDir.resolve("sources"));
    Path classes = Files.createDirectories(tempDir.resolve("classes"));
    Path provider = sources.resolve("LazyProvider.java");
    Path dependency = sources.resolve("LazyDependency.java");
    Path external = sources.resolve("ExternalClass.java");
    Files.write(
        provider,
        ("package org.apache.gravitino.oss.fixture;"
                + "public class LazyProvider {"
                + "  public String value() { return LazyDependency.value(); }"
                + "}")
            .getBytes(StandardCharsets.UTF_8));
    Files.write(
        dependency,
        ("package org.apache.gravitino.oss.fixture;"
                + "public class LazyDependency {"
                + "  public static String value() { return \"loaded\"; }"
                + "}")
            .getBytes(StandardCharsets.UTF_8));
    Files.write(
        external,
        ("package org.example.classloader;"
                + "public class ExternalClass {"
                + "  public static String value() { return \"external\"; }"
                + "}")
            .getBytes(StandardCharsets.UTF_8));
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    Assertions.assertNotNull(compiler, "The classloader tests require a JDK");
    Assertions.assertEquals(
        0,
        compiler.run(
            null,
            null,
            null,
            "-proc:none",
            "-d",
            classes.toString(),
            provider.toString(),
            dependency.toString(),
            external.toString()));
    Path jarPath = tempDir.resolve("classloader-fixture.jar");
    try (Stream<Path> files = Files.walk(classes);
        JarOutputStream jar = new JarOutputStream(Files.newOutputStream(jarPath))) {
      for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
        jar.putNextEntry(new JarEntry(classes.relativize(file).toString().replace('\\', '/')));
        Files.copy(file, jar);
        jar.closeEntry();
      }
    }
    fixtureJar = jarPath.toUri().toURL();
  }

  @BeforeEach
  public void setUp() throws Exception {
    classLoader =
        new IsolatedClassLoader(
            Collections.emptyList(), Collections.emptyList(), Collections.emptyList());
    isCatalogClassMethod =
        IsolatedClassLoader.class.getDeclaredMethod("isCatalogClass", String.class);
    isCatalogClassMethod.setAccessible(true);
  }

  @Test
  public void testClassNotFoundExceptionDoesNotWrapProbeMiss() {
    // Probe-driven callers such as Janino expect a plain ClassNotFoundException for misses
    // so they can continue trying the next candidate name.
    ClassNotFoundException exception =
        Assertions.assertThrows(
            ClassNotFoundException.class,
            () -> classLoader.withClassLoader(cl -> cl.loadClass("UnknownProbeClass")));

    Assertions.assertNull(exception.getCause());
  }

  @Test
  public void testHivePackageRecognizedAsCatalogClass() throws Exception {
    // org.apache.gravitino.hive.* was moved from catalog.hive.* by HiveClient refactoring.
    // These must be treated as catalog classes so they are loaded by the IsolatedClassLoader,
    // not the server classloader. Otherwise their compiler-generated $1 synthetic classes
    // (from switch-on-enum) fail to load and the JVM permanently caches the failure.
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.hive.client.HiveExceptionConverter"));
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.hive.client.HiveExceptionConverter$1"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.hive.client.HiveClientPool"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.hive.HiveClientFactory"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.hive.SomeOtherClass"));
  }

  @Test
  public void testCatalogHivePackageRecognizedAsCatalogClass() throws Exception {
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.catalog.hive.HiveCatalogCapability"));
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.catalog.hive.HiveCatalogCapability$1"));
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.catalog.hive.HiveCatalogOperations"));
  }

  @Test
  public void testOtherCatalogPackagesRecognizedAsCatalogClass() throws Exception {
    Assertions.assertTrue(
        isCatalogClass("org.apache.gravitino.catalog.lakehouse.iceberg.IcebergCatalog"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.catalog.jdbc.JdbcCatalog"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.catalog.kafka.KafkaCatalog"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.catalog.fileset.FilesetCatalog"));
    Assertions.assertTrue(isCatalogClass("org.apache.gravitino.catalog.model.ModelCatalog"));
  }

  @Test
  public void testNonCatalogPackagesNotRecognizedAsCatalogClass() throws Exception {
    // Server-side / shared classes must NOT be treated as catalog classes.
    Assertions.assertFalse(isCatalogClass("org.apache.gravitino.connector.BaseCatalog"));
    Assertions.assertFalse(isCatalogClass("org.apache.gravitino.NameIdentifier"));
    Assertions.assertFalse(isCatalogClass("org.apache.gravitino.catalog.SomeSharedClass"));
    Assertions.assertFalse(isCatalogClass("java.lang.String"));
    Assertions.assertFalse(isCatalogClass("org.slf4j.Logger"));
  }

  /** Keytab file names are reused across catalog reloads only if all catalog loaders share them. */
  @Test
  public void testCatalogLoadersShareKeytabNames() throws Exception {
    // Even a catalog loader whose own class path holds the class gets the server's copy.
    URL common = KeytabNames.class.getProtectionDomain().getCodeSource().getLocation();
    try (IsolatedClassLoader loader =
        new IsolatedClassLoader(
            Collections.singletonList(common), Collections.emptyList(), Collections.emptyList())) {
      Assertions.assertSame(
          KeytabNames.class,
          loader.withClassLoader(cl -> cl.loadClass(KeytabNames.class.getName())));
      // The shared closer pool must come from the server loader so reloaded catalogs share one
      // thread cap.
      Assertions.assertSame(
          SharedCloseExecutor.class,
          loader.withClassLoader(cl -> cl.loadClass(SharedCloseExecutor.class.getName())));
    }
  }

  /** A nested loader must keep its cold dependencies loadable after the context owner closes. */
  @Test
  public void testNestedLoaderSurvivesContextLoaderClose() throws Exception {
    IsolatedClassLoader nested;
    try (IsolatedClassLoader first = newFixtureLoader()) {
      loadProvider(first);
      nested = first.withClassLoader(ignored -> newFixtureLoader());
    }
    try (IsolatedClassLoader second = nested) {
      Assertions.assertEquals("loaded", loadValue(second));
    }
  }

  /** Independent isolated loaders must not reuse provider classes from an open context owner. */
  @Test
  public void testNestedLoaderDoesNotReuseContextProvider() throws Exception {
    try (IsolatedClassLoader first = newFixtureLoader()) {
      Class<?> firstProvider = loadProvider(first);
      try (IsolatedClassLoader second = first.withClassLoader(ignored -> newFixtureLoader())) {
        Class<?> secondProvider = first.withClassLoader(ignored -> loadProvider(second));
        Assertions.assertNotSame(firstProvider, secondProvider);
        Assertions.assertEquals("loaded", loadValue(second));
      }
    }
  }

  /** A later context switch must not change the parent of a loader created on a clean thread. */
  @Test
  public void testFirstUseIgnoresClosedContextLoader() throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    ClassLoader closedContext;
    try (IsolatedClassLoader first = newFixtureLoader()) {
      closedContext = first.withClassLoader(cl -> cl.loadClass(PROVIDER).getClassLoader());
    }
    try (IsolatedClassLoader second = newFixtureLoader()) {
      Thread.currentThread().setContextClassLoader(closedContext);
      Assertions.assertEquals("loaded", loadValue(second));
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  /** A thread still carrying a closed catalog loader must be able to initialize another catalog. */
  @Test
  public void testConstructionIgnoresClosedContextLoader() throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    ClassLoader closedContext;
    try (IsolatedClassLoader first = newFixtureLoader()) {
      closedContext = first.withClassLoader(cl -> cl.loadClass(PROVIDER).getClassLoader());
    }
    try {
      Thread.currentThread().setContextClassLoader(closedContext);
      try (IsolatedClassLoader second = newFixtureLoader()) {
        Assertions.assertEquals("loaded", loadValue(second));
      }
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  /** Explicit noncatalog context loaders continue to supply their shared application classes. */
  @Test
  public void testCustomContextLoaderRemainsVisible() throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    try (URLClassLoader custom = new URLClassLoader(new URL[] {fixtureJar}, original)) {
      Thread.currentThread().setContextClassLoader(custom);
      try (IsolatedClassLoader isolated =
          new IsolatedClassLoader(
              Collections.emptyList(), Collections.emptyList(), Collections.emptyList())) {
        Thread.currentThread().setContextClassLoader(original);
        Object value =
            isolated.withClassLoader(
                cl -> cl.loadClass(EXTERNAL_CLASS).getMethod("value").invoke(null));
        Assertions.assertEquals("external", value);
      }
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  /** A context cleared during resource cleanup falls back to the Gravitino application loader. */
  @Test
  public void testNullContextLoaderCanLoadSharedClasses() throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    try {
      Thread.currentThread().setContextClassLoader(null);
      try (IsolatedClassLoader isolated = newFixtureLoader()) {
        Assertions.assertSame(
            ThrowableFunction.class,
            isolated.withClassLoader(cl -> cl.loadClass(ThrowableFunction.class.getName())));
      }
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  /**
   * Releasing a different pool key must not make the surviving entry's cold classes unavailable.
   */
  @Test
  public void testNestedPoolEntrySurvivesDifferentKeyRelease() throws Exception {
    try (ClassLoaderPool pool = new ClassLoaderPool()) {
      PooledClassLoaderEntry first =
          pool.acquire(
              new ClassLoaderKey("fileset", Map.of("fs.defaultFS", "file:///first")),
              this::newFixtureLoader);
      loadProvider(first.classLoader());
      PooledClassLoaderEntry second =
          first
              .classLoader()
              .withClassLoader(
                  ignored ->
                      pool.acquire(
                          new ClassLoaderKey("fileset", Map.of("fs.defaultFS", "file:///second")),
                          this::newFixtureLoader));
      pool.release(first);
      try {
        Assertions.assertEquals("loaded", loadValue(second.classLoader()));
      } finally {
        pool.release(second);
      }
    }
  }

  @Test
  public void testBuildClassLoaderAddsSharedLibGroupOnce() throws Exception {
    Path root = Files.createTempDirectory(tempDir, "shared-libs");
    Path sharedLibsDir = root.resolve(IsolatedClassLoader.SHARED_LIBS_DIR);
    Path sharedJar =
        Files.createDirectories(sharedLibsDir.resolve("fixture"))
            .resolve("classloader-fixture.jar");
    Files.copy(Paths.get(fixtureJar.toURI()), sharedJar);
    Path catalogLibs = Files.createDirectories(root.resolve("catalogs/fileset/libs"));
    Path authorizationLibs = Files.createDirectories(root.resolve("authorizations/ranger/libs"));
    Files.write(
        catalogLibs.resolve(IsolatedClassLoader.SHARED_LIBS_MANIFEST),
        Arrays.asList("# shared library groups", "", "fixture"),
        StandardCharsets.UTF_8);
    Files.write(
        authorizationLibs.resolve(IsolatedClassLoader.SHARED_LIBS_MANIFEST),
        Collections.singletonList(" fixture "),
        StandardCharsets.UTF_8);

    try (IsolatedClassLoader loader =
        IsolatedClassLoader.buildClassLoader(
            Arrays.asList(catalogLibs.toString(), authorizationLibs.toString()),
            sharedLibsDir.toFile())) {
      Assertions.assertEquals("loaded", loadValue(loader));
      URL[] urls = loader.getInternalClassLoader().getURLs();
      URL expected = sharedJar.toFile().toURI().toURL();
      Assertions.assertEquals(
          1,
          Arrays.stream(urls).filter(url -> url.equals(expected)).count(),
          Arrays.toString(urls));
    }
  }

  @Test
  public void testBuildClassLoaderRejectsMissingSharedLibGroup() throws Exception {
    Path root = Files.createTempDirectory(tempDir, "missing-shared-group");
    Path libs = Files.createDirectories(root.resolve("libs"));
    Files.createDirectories(root.resolve("shared-libs/empty-group"));
    File sharedLibsDir = root.resolve("shared-libs").toFile();

    for (String group : Arrays.asList("no-such-group", "empty-group")) {
      Files.write(
          libs.resolve(IsolatedClassLoader.SHARED_LIBS_MANIFEST),
          Collections.singletonList(group),
          StandardCharsets.UTF_8);
      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  IsolatedClassLoader.buildClassLoader(
                      Collections.singletonList(libs.toString()), sharedLibsDir));
      Assertions.assertTrue(exception.getMessage().contains(group), exception.getMessage());
    }
  }

  @Test
  public void testBuildClassLoaderRejectsInvalidSharedLibGroup() throws Exception {
    Path root = Files.createTempDirectory(tempDir, "invalid-shared-group");
    Path libs = Files.createDirectories(root.resolve("libs"));
    Path outside = Files.createDirectories(root.resolve("outside"));
    Files.copy(Paths.get(fixtureJar.toURI()), outside.resolve("classloader-fixture.jar"));
    Files.write(
        libs.resolve(IsolatedClassLoader.SHARED_LIBS_MANIFEST),
        Collections.singletonList("../outside"),
        StandardCharsets.UTF_8);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                IsolatedClassLoader.buildClassLoader(
                    Collections.singletonList(libs.toString()),
                    root.resolve("shared-libs").toFile()));
    Assertions.assertTrue(exception.getMessage().contains("../outside"), exception.getMessage());
  }

  @Test
  public void testBuildClassLoaderRequiresSharedLibsDirForManifest() throws Exception {
    Path libs = Files.createTempDirectory(tempDir, "no-shared-libs-dir");
    Files.write(
        libs.resolve(IsolatedClassLoader.SHARED_LIBS_MANIFEST),
        Collections.singletonList("fixture"),
        StandardCharsets.UTF_8);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                IsolatedClassLoader.buildClassLoader(
                    Collections.singletonList(libs.toString()), null));
    Assertions.assertTrue(
        exception.getMessage().contains("GRAVITINO_HOME"), exception.getMessage());
  }

  /**
   * Closing a loader closes the resource streams it opened, but not those of another loader that
   * reads the same jar.
   */
  @Test
  public void testCloseLoaderClosesOnlyItsOwnResourceStreams() throws Exception {
    String resource = PROVIDER.replace('.', '/') + ".class";
    IsolatedClassLoader first = newFixtureLoader();
    IsolatedClassLoader second = newFixtureLoader();
    try (InputStream firstStream = first.withClassLoader(cl -> cl.getResourceAsStream(resource));
        InputStream secondStream = second.withClassLoader(cl -> cl.getResourceAsStream(resource))) {
      Assertions.assertNotNull(firstStream);
      Assertions.assertNotNull(secondStream);

      first.close();

      Assertions.assertThrows(IOException.class, firstStream::read);
      Assertions.assertTrue(secondStream.readAllBytes().length > 0);
    } finally {
      second.close();
    }
  }

  @Test
  public void testClosedResourceStreamIsNoLongerTracked() throws Exception {
    String resource = PROVIDER.replace('.', '/') + ".class";
    try (IsolatedClassLoader loader = newFixtureLoader()) {
      for (int i = 0; i < 3; i++) {
        try (InputStream stream = loader.withClassLoader(cl -> cl.getResourceAsStream(resource))) {
          Assertions.assertTrue(stream.readAllBytes().length > 0);
        }
      }
      Field field =
          loader.getInternalClassLoader().getClass().getDeclaredField("openResourceStreams");
      field.setAccessible(true);
      Assertions.assertTrue(((Set<?>) field.get(loader.getInternalClassLoader())).isEmpty());
    }
  }

  private boolean isCatalogClass(String name) throws Exception {
    return (boolean) isCatalogClassMethod.invoke(classLoader, name);
  }

  private IsolatedClassLoader newFixtureLoader() {
    return new IsolatedClassLoader(
        Collections.singletonList(fixtureJar), Collections.emptyList(), Collections.emptyList());
  }

  private Class<?> loadProvider(IsolatedClassLoader loader) throws Exception {
    return loader.withClassLoader(cl -> cl.loadClass(PROVIDER));
  }

  private Object loadValue(IsolatedClassLoader loader) throws Exception {
    return loader.withClassLoader(
        cl -> {
          Class<?> provider = cl.loadClass(PROVIDER);
          return provider
              .getMethod("value")
              .invoke(provider.getDeclaredConstructor().newInstance());
        });
  }
}
