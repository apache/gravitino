/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.bundles;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks that the GCS connector, the Google API and auth clients and the Gravitino GCS classes in
 * the gcp bundle only link against relocated classes that the bundle contains, and never against
 * the unrelocated Jackson, which the bundle does not contain. A relocated class can only come from
 * the bundle itself, so a missing one fails with a {@link NoClassDefFoundError} at runtime, for
 * example when a new Hadoop release starts to use a library that the bundle does not package.
 */
class TestGcpBundleConnectorLinkage {
  private static final File BUNDLE = new File(System.getProperty("shadowJarPath"));
  private static final String RELOCATED = "org/apache/gravitino/gcp/shaded/";
  private static final String[] CONNECTOR = {
    "com/google/cloud/hadoop/",
    "com/google/api/",
    "com/google/auth/",
    "org/apache/gravitino/gcs/",
    RELOCATED
  };

  @Test
  void testRelocatedReferencesAreBundled() throws IOException {
    Map<String, Set<String>> missing = new TreeMap<>();
    try (JarFile jar = new JarFile(BUNDLE)) {
      Set<String> bundled = new TreeSet<>();
      jar.stream().map(JarEntry::getName).forEach(bundled::add);
      for (JarEntry entry : (Iterable<JarEntry>) jar.stream()::iterator) {
        String name = entry.getName();
        if (!name.endsWith(".class") || Arrays.stream(CONNECTOR).noneMatch(name::startsWith)) {
          continue;
        }
        try (InputStream in = jar.getInputStream(entry)) {
          for (String reference : referencedClasses(in)) {
            boolean relocatedMissing =
                reference.startsWith(RELOCATED) && !bundled.contains(reference + ".class");
            if (relocatedMissing || reference.startsWith("com/fasterxml/")) {
              missing.computeIfAbsent(reference, k -> new TreeSet<>()).add(name);
            }
          }
        }
      }
    }
    assertTrue(missing.isEmpty(), "Missing relocated or unrelocated Jackson classes: " + missing);
  }

  // An object type in a field, parameter or return type descriptor or in a generic signature, for
  // example Lcom/example/Type; or Lcom/example/Type<. Not preceded by a name character, so a plain
  // internal name that contains an L is not matched.
  private static final Pattern DESCRIPTOR_TYPE =
      Pattern.compile("(?<![A-Za-z0-9_$/])L([A-Za-z0-9_$/]+)[;<]");

  /**
   * A class that refers to an unrelocated Jackson class only in the return type of a method, so the
   * type is in a descriptor and not in a class entry of the constant pool.
   */
  @Test
  void testTypesInDescriptorsAreFound(@TempDir Path dir) throws Exception {
    Path sources = dir.resolve("src");
    Files.createDirectories(sources.resolve("com/fasterxml/jackson/core"));
    Files.write(
        sources.resolve("com/fasterxml/jackson/core/Stub.java"),
        "package com.fasterxml.jackson.core; public class Stub {}"
            .getBytes(StandardCharsets.UTF_8));
    Files.write(
        sources.resolve("Fixture.java"),
        ("public class Fixture {" + " com.fasterxml.jackson.core.Stub create() { return null; } }")
            .getBytes(StandardCharsets.UTF_8));
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    assertNotNull(compiler, "The tests need a JDK");
    Path classes = Files.createDirectories(dir.resolve("classes"));
    assertEquals(
        0,
        compiler.run(
            null,
            null,
            null,
            "-d",
            classes.toString(),
            sources.resolve("Fixture.java").toString(),
            sources.resolve("com/fasterxml/jackson/core/Stub.java").toString()));

    try (InputStream in = Files.newInputStream(classes.resolve("Fixture.class"))) {
      assertTrue(
          referencedClasses(in).contains("com/fasterxml/jackson/core/Stub"),
          "A type that is only in a method descriptor was not found");
    }
  }

  /**
   * Returns the classes that a class file refers to, as internal names: the class entries of the
   * constant pool and the object types in all descriptors and signatures.
   */
  private static Set<String> referencedClasses(InputStream classFile) throws IOException {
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
    for (String value : utf8) {
      if (value != null) {
        Matcher matcher = DESCRIPTOR_TYPE.matcher(value);
        while (matcher.find()) {
          classes.add(matcher.group(1));
        }
      }
    }
    for (int index : classNames) {
      if (index != 0) {
        // Array classes are written as descriptors, for example [Lorg/example/Type;.
        classes.add(utf8[index].replaceFirst("^\\[+L?", "").replaceFirst(";$", ""));
      }
    }
    return classes;
  }
}
