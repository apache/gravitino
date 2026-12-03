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
package org.apache.gravitino.bundles;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import org.slf4j.LoggerFactory;

/** Helpers for the tests of an Iceberg bundle jar, which is loaded in an isolated class loader. */
final class IcebergBundleTestSupport {

  static final File BUNDLE = new File(System.getProperty("shadowJarPath"));

  /**
   * The IPv4 loopback address. Every listener and connection of the tests uses it, so that they
   * agree also with -Djava.net.preferIPv6Addresses=true.
   */
  static final InetAddress LOOPBACK = loopback();

  private IcebergBundleTestSupport() {}

  private static InetAddress loopback() {
    try {
      return InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Creates a class loader that sees the bundle jar, slf4j and the jars of the given classes (for
   * example the Iceberg API), and nothing else from the test class path.
   */
  static URLClassLoader newLoader(Class<?>... extra) throws Exception {
    List<URL> urls = new ArrayList<>();
    urls.add(BUNDLE.toURI().toURL());
    urls.add(LoggerFactory.class.getProtectionDomain().getCodeSource().getLocation());
    for (Class<?> type : extra) {
      urls.add(type.getProtectionDomain().getCodeSource().getLocation());
    }
    // The ordinary test class path also contains the unshaded libraries, so the bundle is loaded
    // in isolation from the application class loader.
    return new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader());
  }

  /** Returns the class files of the bundle whose class file major version is greater than max. */
  static Map<String, Integer> classesAbove(int max, String... exemptPrefixes) throws IOException {
    Map<String, Integer> result = new TreeMap<>();
    try (JarFile jar = new JarFile(BUNDLE)) {
      for (JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        String name = entry.getName();
        if (!name.endsWith(".class") || startsWithAny(name, exemptPrefixes)) {
          continue;
        }
        try (InputStream in = jar.getInputStream(entry)) {
          byte[] header = new byte[8];
          assertEquals(8, in.read(header), name);
          int major = ((header[6] & 0xff) << 8) | (header[7] & 0xff);
          if (major > max) {
            result.put(name, major);
          }
        }
      }
    }
    return result;
  }

  static boolean startsWithAny(String name, String... prefixes) {
    for (String prefix : prefixes) {
      if (name.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  static void assertNotMultiRelease() throws IOException {
    try (JarFile jar = new JarFile(BUNDLE)) {
      Manifest manifest = jar.getManifest();
      assertFalse(
          manifest != null
              && "true".equalsIgnoreCase(manifest.getMainAttributes().getValue("Multi-Release")),
          "The bundle must not be multi-release");
      List<String> versions = new ArrayList<>();
      jar.stream()
          .map(JarEntry::getName)
          .filter(n -> n.startsWith("META-INF/versions/"))
          .forEach(versions::add);
      assertTrue(versions.isEmpty(), "Multi-release classes must be excluded: " + versions);
    }
  }

  static boolean hasEntryStartingWith(String prefix) throws IOException {
    try (JarFile jar = new JarFile(BUNDLE)) {
      return jar.stream().anyMatch(e -> e.getName().startsWith(prefix));
    }
  }

  /** Returns the natives (shared libraries) in the bundle. */
  static Set<String> nativeLibraries() throws IOException {
    Set<String> result = new TreeSet<>();
    try (JarFile jar = new JarFile(BUNDLE)) {
      jar.stream()
          .map(JarEntry::getName)
          .filter(n -> n.matches(".*\\.(so|dylib|dll|jnilib)$"))
          .forEach(result::add);
    }
    return result;
  }

  /** Returns the version of every pom.properties of the artifact, keyed by the entry name. */
  static Map<String, String> versionsOf(String groupId, String artifactId) throws IOException {
    Map<String, String> versions = new TreeMap<>();
    try (JarFile jar = new JarFile(BUNDLE)) {
      String entryName = "META-INF/maven/" + groupId + "/" + artifactId + "/pom.properties";
      for (JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        if (entry.getName().equals(entryName)) {
          Properties properties = new Properties();
          try (InputStream in = jar.getInputStream(entry)) {
            properties.load(in);
          }
          versions.put(entry.getName(), properties.getProperty("version"));
        }
      }
    }
    return versions;
  }

  /** Compares dotted versions such as 2.18.11 or 4.2.18.Final numerically. */
  static int compareVersions(String version, String minimum) {
    String[] left = version.split("[.-]");
    String[] right = minimum.split("[.-]");
    for (int i = 0; i < right.length; i++) {
      int l = i < left.length ? Integer.parseInt(left[i]) : 0;
      int r = Integer.parseInt(right[i]);
      if (l != r) {
        return Integer.compare(l, r);
      }
    }
    return 0;
  }

  /**
   * Returns the classes with the given prefix that refer to a class under the relocated prefix that
   * the bundle does not contain. A relocated class can only come from the bundle itself, so a
   * missing one fails with a NoClassDefFoundError at runtime.
   */
  static Map<String, Set<String>> missingRelocatedReferences(
      String relocated, String... ignoredPrefixes) throws IOException {
    Map<String, Set<String>> missing = new TreeMap<>();
    try (JarFile jar = new JarFile(BUNDLE)) {
      Set<String> bundled = new TreeSet<>();
      jar.stream().map(JarEntry::getName).forEach(bundled::add);
      for (JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        String name = entry.getName();
        if (!name.endsWith(".class") || name.startsWith("META-INF/")) {
          continue;
        }
        try (InputStream in = jar.getInputStream(entry)) {
          for (String reference : referencedClasses(in)) {
            if (reference.startsWith(relocated)
                && !startsWithAny(reference, ignoredPrefixes)
                && !bundled.contains(reference + ".class")) {
              missing.computeIfAbsent(reference, k -> new TreeSet<>()).add(name);
            }
          }
        }
      }
    }
    return missing;
  }

  /** Returns the classes in the constant pool of a class file, as internal names. */
  static Set<String> referencedClasses(InputStream classFile) throws IOException {
    DataInputStream in = new DataInputStream(classFile);
    in.readInt(); // magic
    in.readUnsignedShort(); // minor version
    in.readUnsignedShort(); // major version
    int count = in.readUnsignedShort();
    String[] utf8 = new String[count];
    int[] classNames = new int[count];
    for (int i = 1; i < count; i++) {
      int tag = in.readUnsignedByte();
      switch (tag) {
        case 1: // Utf8
          utf8[i] = in.readUTF();
          break;
        case 7: // Class
          classNames[i] = in.readUnsignedShort();
          break;
        case 8: // String
        case 16: // MethodType
        case 19: // Module
        case 20: // Package
          in.readUnsignedShort();
          break;
        case 15: // MethodHandle
          in.readUnsignedByte();
          in.readUnsignedShort();
          break;
        case 3: // Integer
        case 4: // Float
        case 9: // Fieldref
        case 10: // Methodref
        case 11: // InterfaceMethodref
        case 12: // NameAndType
        case 17: // Dynamic
        case 18: // InvokeDynamic
          in.readInt();
          break;
        case 5: // Long
        case 6: // Double
          in.readLong();
          i++;
          break;
        default:
          throw new IOException("Unknown constant pool tag " + tag);
      }
    }
    Set<String> classes = new TreeSet<>();
    for (int index : classNames) {
      if (index != 0) {
        // Array classes are written as descriptors, for example [Lorg/example/Type;.
        classes.add(utf8[index].replaceFirst("^\\[+L?", "").replaceFirst(";$", ""));
      }
    }
    return classes;
  }

  static byte[] readAll(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[4096];
    for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
      out.write(buffer, 0, n);
    }
    return out.toByteArray();
  }
}
