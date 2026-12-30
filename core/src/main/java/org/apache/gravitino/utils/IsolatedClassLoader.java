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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import java.io.Closeable;
import java.io.File;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.WeakHashMap;
import javax.annotation.Nullable;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.JavaVersion;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.SystemUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * IsolatedClassLoader provides a mechanism for creating an isolated class loader that allows
 * controlled loading of classes from specified jars and shared classes from the base class loader.
 */
public class IsolatedClassLoader implements Closeable {

  public static final Class<?> CUSTOM_CLASS_LOADER_CLASS =
      IsolatedClassLoader.CustomURLClassLoader.class;

  /**
   * Name of the optional manifest in a library directory that lists the shared library groups the
   * directory uses, one group name per line. The binary package keeps a single copy of the jars
   * needed by several plugins (for example the shaded Hadoop client) under {@code
   * $GRAVITINO_HOME/shared-libs/<group>}, and adds all the jars of each listed group to the class
   * loader. Blank lines and lines starting with {@code #} are ignored.
   */
  public static final String SHARED_LIBS_MANIFEST = "shared-libs.txt";

  /** Name of the directory under {@code GRAVITINO_HOME} that holds the shared library groups. */
  public static final String SHARED_LIBS_DIR = "shared-libs";

  private static final Logger LOG = LoggerFactory.getLogger(IsolatedClassLoader.class);

  private final List<URL> execJars;

  private final List<String> sharedClasses;

  private final List<String> barrierClasses;

  private URLClassLoader classLoader;

  private final ClassLoader baseClassLoader;

  /**
   * Constructs an IsolatedClassLoader with the provided parameters.
   *
   * @param execJars List of URLs representing the executable jars to load classes from.
   * @param sharedClasses List of fully qualified class names to be shared with the base class
   *     loader.
   * @param barrierClasses List of fully qualified class names to be loaded in an isolated manner.
   */
  public IsolatedClassLoader(
      List<URL> execJars, List<String> sharedClasses, List<String> barrierClasses) {
    this.execJars = execJars;
    this.sharedClasses = sharedClasses;
    this.barrierClasses = barrierClasses;
    this.baseClassLoader = getBaseClassLoader();
  }

  /**
   * Executes the provided function within the isolated class loading context.
   *
   * @param fn The function to be executed within the isolated class loading context.
   * @param <T> The return type of the function.
   * @return The result of the executed function.
   * @throws Exception if an error occurs during the execution.
   */
  public <T> T withClassLoader(ThrowableFunction<ClassLoader, T> fn) throws Exception {
    ClassLoader original = Thread.currentThread().getContextClassLoader();
    Thread.currentThread().setContextClassLoader(classLoader());
    try {
      return fn.apply(classLoader());
    } finally {
      Thread.currentThread().setContextClassLoader(original);
    }
  }

  /**
   * Executes the provided function within the isolated class loading context and wraps any
   * exception, for more, please refer to {@link #withClassLoader(ThrowableFunction)}.
   *
   * @param fn The function to be executed within the isolated class loading context.
   * @param exceptionClass The exception class to be wrapped.
   * @param <E> The exception type.
   * @param <T> The type of value return by this method
   * @return The return value of the fn that executed within the classloader.
   */
  public <T, E extends RuntimeException> T withClassLoader(
      ThrowableFunction<ClassLoader, T> fn, Class<E> exceptionClass) {
    try {
      return withClassLoader(fn);
    } catch (Exception e) {
      if (exceptionClass.isInstance(e)) {
        throw (E) e;
      }
      throw new RuntimeException(e);
    }
  }

  /**
   * Executes {@code fn} within the isolated class loading context, rethrowing any of the given
   * {@code passthroughExceptions} unchanged and wrapping everything else in a {@link
   * RuntimeException}.
   *
   * @param fn The function to be executed within the isolated class loading context.
   * @param passthroughExceptions Exception types to rethrow as-is instead of wrapping.
   * @param <T> The type of value returned by this method.
   * @return The return value of the fn that executed within the classloader.
   */
  @SafeVarargs
  public final <T> T withClassLoader(
      ThrowableFunction<ClassLoader, T> fn,
      Class<? extends RuntimeException>... passthroughExceptions) {
    try {
      return withClassLoader(fn);
    } catch (Exception e) {
      for (Class<? extends RuntimeException> exceptionClass : passthroughExceptions) {
        if (exceptionClass.isInstance(e)) {
          throw (RuntimeException) e;
        }
      }
      throw new RuntimeException(e);
    }
  }

  /**
   * Builds an isolated class loader from the jars and resources in the given paths. The shared
   * library groups listed in their {@link #SHARED_LIBS_MANIFEST} are resolved under {@code
   * $GRAVITINO_HOME/shared-libs}.
   *
   * @param libAndResourcesPaths The paths of the libraries and resources.
   * @return The isolated class loader.
   */
  public static IsolatedClassLoader buildClassLoader(List<String> libAndResourcesPaths) {
    return buildClassLoaderWithBarriers(libAndResourcesPaths, Collections.emptyList());
  }

  /** Builds a loader that defines its own copies of the given parent classes. */
  public static IsolatedClassLoader buildClassLoaderWithBarriers(
      List<String> libAndResourcesPaths, List<String> barrierClasses) {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    return buildClassLoader(
        libAndResourcesPaths,
        StringUtils.isBlank(gravitinoHome) ? null : new File(gravitinoHome, SHARED_LIBS_DIR),
        barrierClasses);
  }

  /**
   * Builds an isolated class loader from the jars and resources in the given paths, resolving the
   * shared library groups listed in their {@link #SHARED_LIBS_MANIFEST} under the given directory.
   *
   * @param libAndResourcesPaths The paths of the libraries and resources.
   * @param sharedLibsDir The directory that holds the shared library groups, or null if unknown.
   * @return The isolated class loader.
   */
  @VisibleForTesting
  static IsolatedClassLoader buildClassLoader(
      List<String> libAndResourcesPaths, @Nullable File sharedLibsDir) {
    return buildClassLoader(libAndResourcesPaths, sharedLibsDir, Collections.emptyList());
  }

  private static IsolatedClassLoader buildClassLoader(
      List<String> libAndResourcesPaths,
      @Nullable File sharedLibsDir,
      List<String> barrierClasses) {
    // Listing all the classPath under the package path and build the isolated class loader.
    List<URL> classPathContents = Lists.newArrayList();
    // Several paths of one class loader (e.g. a catalog and its authorization plugin) may use the
    // same shared library group, add it only once.
    Set<String> addedGroups = new HashSet<>();
    for (String path : libAndResourcesPaths) {
      File folder = new File(path);
      if (!folder.exists() || !folder.isDirectory() || !folder.canRead() || !folder.canExecute()) {
        throw new IllegalArgumentException(
            String.format("Invalid package path: %s in %s", path, libAndResourcesPaths));
      }

      // Add all the jar under the folder to classpath.
      Arrays.stream(folder.listFiles())
          .filter(f -> f.getName().endsWith(".jar"))
          .forEach(
              f -> {
                try {
                  classPathContents.add(f.toURI().toURL());
                } catch (MalformedURLException e) {
                  LOG.warn("Failed to read jar file: {}", f.getAbsolutePath(), e);
                }
              });

      // Add the jars of the shared library groups listed in the manifest, if any.
      addSharedLibGroups(folder, sharedLibsDir, addedGroups, classPathContents);

      // Add itself to the classpath.
      try {
        classPathContents.add(folder.toURI().toURL());
      } catch (MalformedURLException e) {
        LOG.warn("Failed to read directory: {}", folder.getAbsolutePath(), e);
      }
    }

    return new IsolatedClassLoader(classPathContents, Collections.emptyList(), barrierClasses);
  }

  /**
   * Returns the internal URLClassLoader used by this IsolatedClassLoader. This is used by {@link
   * ClassLoaderPool} for resource cleanup (e.g., JDBC driver deregistration, ThreadLocal cleanup).
   *
   * @return The internal URLClassLoader, or null if not yet initialized.
   */
  public URLClassLoader getInternalClassLoader() {
    return classLoader;
  }

  /** Closes the class loader. */
  @Override
  public void close() {
    try {
      if (classLoader != null) {
        classLoader.close();
        classLoader = null;
      }
    } catch (Exception e) {
      LOG.warn("Failed to close classloader", e);
    }
  }

  class CustomURLClassLoader extends URLClassLoader {
    private final ClassLoader baseClassLoader;

    // The resource streams this loader opened without the JarFile cache and the caller has not
    // closed yet, closed together with this loader. Weak, so an abandoned stream can still be
    // garbage collected.
    private final Set<InputStream> openResourceStreams =
        Collections.newSetFromMap(new WeakHashMap<>());

    private boolean closed = false;

    public CustomURLClassLoader(URL[] urls, ClassLoader parent, ClassLoader baseClassLoader) {
      super(urls, parent);
      this.baseClassLoader = baseClassLoader;
    }

    @Override
    public InputStream getResourceAsStream(String name) {
      URL url = getResource(name);
      if (url == null) {
        return null;
      }

      try {
        // Jars in a shared directory are opened by several class loaders. URLClassLoader reads
        // resources through the JVM-wide JarFile cache and closes those cached JarFiles in close(),
        // so closing one catalog's loader could break a resource read of another one. Read the
        // resource without the cache: the JarFile is then closed together with the stream, and
        // this loader closes the streams it opened when it is closed itself. Each call opens the
        // jar again; class loading itself does not go through this method.
        URLConnection connection = url.openConnection();
        connection.setUseCaches(false);
        InputStream stream = new ResourceStream(connection.getInputStream());
        synchronized (openResourceStreams) {
          if (!closed) {
            openResourceStreams.add(stream);
            return stream;
          }
        }
        stream.close();
        return null;
      } catch (IOException e) {
        LOG.debug("Failed to read resource {} from {}", name, url, e);
        return null;
      }
    }

    @Override
    public void close() throws IOException {
      List<InputStream> streams;
      synchronized (openResourceStreams) {
        closed = true;
        streams = new ArrayList<>(openResourceStreams);
        openResourceStreams.clear();
      }
      for (InputStream stream : streams) {
        try {
          stream.close();
        } catch (IOException e) {
          LOG.warn("Failed to close a resource stream of the class loader", e);
        }
      }
      super.close();
    }

    /** A resource stream that this loader stops tracking once the caller closes it. */
    private class ResourceStream extends FilterInputStream {
      private ResourceStream(InputStream in) {
        super(in);
      }

      @Override
      public void close() throws IOException {
        try {
          super.close();
        } finally {
          synchronized (openResourceStreams) {
            openResourceStreams.remove(this);
          }
        }
      }
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      Class<?> clazz = findLoadedClass(name);

      try {
        return clazz == null ? doLoadClass(name, resolve) : clazz;
      } catch (ClassNotFoundException e) {
        // Probe-driven callers, such as Janino, use a plain ClassNotFoundException as a
        // signal that the current candidate name missed and they should try the next one.
        // Wrapping it with a cause changes that signal into a fatal loading failure.
        throw e;
      } catch (Exception e) {
        throw new ClassNotFoundException("Failed to load " + name, e);
      }
    }

    private Class<?> doLoadClass(String name, boolean resolve) throws Exception {
      if (isBarrierClass(name)) {
        // For barrier classes, copy the class bytecode and reconstruct the class.
        if (LOG.isDebugEnabled()) {
          LOG.debug("barrier class: {}", name);
        }
        byte[] bytes = loadClassBytes(name);
        synchronized (getClassLoadingLock(name)) {
          Class<?> loaded = findLoadedClass(name);
          return loaded != null ? loaded : defineClass(name, bytes, 0, bytes.length);
        }

      } else if (!isSharedClass(name)) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("isolated class: {} - {}", name, getResources(classToPath(name)));
        }
        return super.loadClass(name, resolve);

      } else {
        // For shared classes, delegate to base classloader.
        if (LOG.isDebugEnabled()) {
          LOG.debug("shared class: {}", name);
        }
        try {
          return baseClassLoader.loadClass(name);
        } catch (ClassNotFoundException e) {
          // Fall through.
          return super.loadClass(name, resolve);
        }
      }
    }
  }

  private synchronized URLClassLoader classLoader() {
    if (classLoader != null) {
      return classLoader;
    }

    this.classLoader =
        new CustomURLClassLoader(execJars.toArray(new URL[0]), baseClassLoader, baseClassLoader);
    return classLoader;
  }

  /** Returns the parent a new isolated loader will delegate to. */
  public static ClassLoader getBaseClassLoader() {
    // Catalog loaders have independent lifecycles. Retaining one as a shared base or parent
    // would reuse its provider classes even after its JARs have been closed.
    ClassLoader base = Thread.currentThread().getContextClassLoader();
    while (base instanceof CustomURLClassLoader) {
      base = ((CustomURLClassLoader) base).baseClassLoader;
    }
    return base == null ? IsolatedClassLoader.class.getClassLoader() : base;
  }

  /**
   * Checks if a given class name belongs to a shared class.
   *
   * @param name The fully qualified class name.
   * @return true if the class is shared, false otherwise.
   */
  private boolean isSharedClass(String name) {
    return name.startsWith("org.slf4j")
        || name.startsWith("org.apache.log4j")
        || name.startsWith("org.apache.logging.log4j")
        || name.startsWith("java.")
        || !isCatalogClass(name)
        || sharedClasses.stream().anyMatch(name::startsWith);
  }

  /**
   * Checks if a given class name belongs to a catalog class.
   *
   * @param name The fully qualified class name.
   * @return true if the class is a catalog class, false otherwise.
   */
  private boolean isCatalogClass(String name) {
    // org.apache.gravitino.hive.* covers classes moved to the shared hive-metastore-common
    // module by the HiveClient refactoring (e.g. HiveExceptionConverter). Without this prefix
    // those classes are treated as shared and loaded by the server classloader; their
    // compiler-generated synthetic classes (e.g. $1 from switch-on-enum) are then requested
    // from the server classloader which cannot find them, causing a permanent
    // NoClassDefFoundError that is cached by the JVM for the lifetime of the process.
    return name.startsWith("org.apache.gravitino.hive.")
        || name.startsWith("org.apache.gravitino.catalog.hive.")
        || name.startsWith("org.apache.gravitino.catalog.lakehouse.")
        || name.startsWith("org.apache.gravitino.catalog.jdbc.")
        || name.startsWith("org.apache.gravitino.catalog.mysql.")
        || name.startsWith("org.apache.gravitino.catalog.postgresql.")
        || name.startsWith("org.apache.gravitino.catalog.doris.")
        || name.startsWith("org.apache.gravitino.catalog.fileset.")
        || name.startsWith("org.apache.gravitino.catalog.model.")
        || name.startsWith("org.apache.gravitino.catalog.kafka.");
  }

  /**
   * Checks if a given class name belongs to a barrier class.
   *
   * @param name The fully qualified class name.
   * @return true if the class is a barrier class, false otherwise.
   */
  private boolean isBarrierClass(String name) {
    // We need to add more later on when we have more catalog implementations.
    return barrierClasses.stream().anyMatch(name::startsWith);
  }

  private ClassLoader getRootClassLoader() throws Exception {
    if (SystemUtils.isJavaVersionAtLeast(JavaVersion.JAVA_9)) {
      // In Java 9, the boot classloader can see few JDK classes. The intended parent
      // classloader for delegation is now the platform classloader.
      // See http://java9.wtf/class-loading/
      return (ClassLoader) ClassLoader.class.getMethod("getPlatformClassLoader").invoke(null);
    } else {
      return null;
    }
  }

  private byte[] loadClassBytes(String name) throws Exception {
    try (InputStream io = baseClassLoader.getResourceAsStream(classToPath(name))) {
      if (io != null) {
        return IOUtils.toByteArray(io);
      } else {
        throw new ClassNotFoundException("Class not found: " + name);
      }
    }
  }

  private String classToPath(String name) {
    return name.replaceAll("\\.", "/") + ".class";
  }

  private static void addSharedLibGroups(
      File folder,
      @Nullable File sharedLibsDir,
      Set<String> addedGroups,
      List<URL> classPathContents) {
    File manifest = new File(folder, SHARED_LIBS_MANIFEST);
    if (!manifest.isFile()) {
      return;
    }

    List<String> lines;
    try {
      lines = Files.readAllLines(manifest.toPath(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new IllegalArgumentException(
          String.format("Failed to read shared libs manifest: %s", manifest.getAbsolutePath()), e);
    }

    for (String line : lines) {
      String group = line.trim();
      if (group.isEmpty() || group.startsWith("#") || !addedGroups.add(group)) {
        continue;
      }

      if (!group.matches("[A-Za-z0-9._-]+") || group.startsWith(".")) {
        throw new IllegalArgumentException(
            String.format(
                "Invalid shared library group '%s' in %s", group, manifest.getAbsolutePath()));
      }
      if (sharedLibsDir == null) {
        throw new IllegalArgumentException(
            String.format(
                "GRAVITINO_HOME is not set, cannot find shared library group '%s' listed in %s",
                group, manifest.getAbsolutePath()));
      }

      File groupDir = new File(sharedLibsDir, group);
      File[] jars = groupDir.listFiles(f -> f.isFile() && f.getName().endsWith(".jar"));
      if (jars == null || jars.length == 0) {
        throw new IllegalArgumentException(
            String.format(
                "Shared library group '%s' listed in %s has no jars in %s",
                group, manifest.getAbsolutePath(), groupDir.getAbsolutePath()));
      }

      Arrays.sort(jars);
      for (File jar : jars) {
        try {
          classPathContents.add(jar.toURI().toURL());
        } catch (MalformedURLException e) {
          throw new IllegalArgumentException(
              String.format("Invalid shared jar path: %s", jar.getAbsolutePath()), e);
        }
      }
    }
  }
}
