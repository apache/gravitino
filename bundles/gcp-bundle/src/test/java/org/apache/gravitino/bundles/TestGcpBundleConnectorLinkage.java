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
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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

  /**
   * A class that refers to an unrelocated Jackson class only in the return type of a method, so the
   * type is in a descriptor and not in a class entry of the constant pool.
   */
  @Test
  void testTypesInDescriptorsAreFound(@TempDir Path dir) throws Exception {
    Set<String> references =
        compileAndReadReferencedClasses(
            dir,
            "public class Fixture { com.fasterxml.jackson.core.Stub create() { return null; } }");
    assertTrue(
        references.contains("com/fasterxml/jackson/core/Stub"),
        "A type that is only in a method return descriptor was not found");
  }

  /**
   * Separate fixtures whose only Jackson reference is in a method parameter descriptor (including
   * immediately after primitives or primitive arrays), a generic parameter signature, or a field
   * descriptor, so return-type detection cannot mask a failure.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "public class Fixture { void accept(int n, com.fasterxml.jackson.core.Stub value) {} }",
        "public class Fixture { void accept(int[] nums, boolean flag,"
            + " com.fasterxml.jackson.core.Stub value) {} }",
        "public class Fixture { void accept(int n,"
            + " java.util.List<com.fasterxml.jackson.core.Stub> values) {} }",
        "public class Fixture { com.fasterxml.jackson.core.Stub field; }"
      })
  void testTypesInParameterAndFieldDescriptorsAreFound(String fixtureSource, @TempDir Path dir)
      throws Exception {
    Set<String> references = compileAndReadReferencedClasses(dir, fixtureSource);
    assertTrue(
        references.contains("com/fasterxml/jackson/core/Stub"),
        "A type in a parameter or field descriptor was not found for: " + fixtureSource);
  }

  private static Set<String> compileAndReadReferencedClasses(Path dir, String fixtureSource)
      throws Exception {
    Path sources = dir.resolve("src");
    Files.createDirectories(sources.resolve("com/fasterxml/jackson/core"));
    Files.write(
        sources.resolve("com/fasterxml/jackson/core/Stub.java"),
        "package com.fasterxml.jackson.core; public class Stub {}"
            .getBytes(StandardCharsets.UTF_8));
    Files.write(sources.resolve("Fixture.java"), fixtureSource.getBytes(StandardCharsets.UTF_8));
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
      return referencedClasses(in);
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
        addTypesFromDescriptorOrSignature(value, classes);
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

  private static void addTypesFromDescriptorOrSignature(String value, Set<String> classes) {
    if (value.isEmpty()) {
      return;
    }
    DescriptorSignatureParser parser = new DescriptorSignatureParser(value);
    if (parser.parse()) {
      classes.addAll(parser.classes);
    }
  }

  /**
   * Minimal recursive-descent parser for JVM field/method descriptors and generic signatures (JVMS
   * §4.3, §4.7.9.1) so adjacent primitive and object descriptors such as {@code
   * (ILcom/example/Type;)V} are parsed token by token.
   */
  private static final class DescriptorSignatureParser {
    private final String input;
    private final Set<String> classes = new LinkedHashSet<>();
    private int pos;

    private DescriptorSignatureParser(String input) {
      this.input = input;
    }

    private boolean parse() {
      char first = input.charAt(0);
      if (first == '<') {
        if (!parseTypeParameters() || pos >= input.length()) {
          return false;
        }
        return input.charAt(pos) == '(' ? parseMethodSignatureTail() : parseClassSignatureTail();
      }
      if (first == '(') {
        return parseMethodSignatureTail();
      }
      if (first == 'L') {
        return parseClassSignatureTail();
      }
      if (first == 'V') {
        pos++;
        return pos == input.length();
      }
      return parseJavaTypeSignature() && pos == input.length();
    }

    private boolean parseMethodSignatureTail() {
      if (!consume('(')) {
        return false;
      }
      while (pos < input.length() && input.charAt(pos) != ')') {
        if (!parseJavaTypeSignature()) {
          return false;
        }
      }
      if (!consume(')') || pos >= input.length()) {
        return false;
      }
      if (input.charAt(pos) == 'V') {
        pos++;
      } else if (!parseJavaTypeSignature()) {
        return false;
      }
      while (pos < input.length()) {
        if (!consume('^') || pos >= input.length()) {
          return false;
        }
        char c = input.charAt(pos);
        if (c == 'L') {
          if (!parseClassTypeSignature()) {
            return false;
          }
        } else if (c == 'T') {
          if (!parseTypeVariableSignature()) {
            return false;
          }
        } else {
          return false;
        }
      }
      return true;
    }

    private boolean parseClassSignatureTail() {
      if (!parseClassTypeSignature()) {
        return false;
      }
      while (pos < input.length()) {
        if (!parseClassTypeSignature()) {
          return false;
        }
      }
      return true;
    }

    private boolean parseTypeParameters() {
      if (!consume('<')) {
        return false;
      }
      if (pos >= input.length() || input.charAt(pos) == '>') {
        return false;
      }
      while (pos < input.length() && input.charAt(pos) != '>') {
        if (!parseIdentifier() || !consume(':')) {
          return false;
        }
        if (pos < input.length() && isReferenceStart(input.charAt(pos))) {
          if (!parseReferenceTypeSignature()) {
            return false;
          }
        }
        while (pos < input.length() && input.charAt(pos) == ':') {
          pos++;
          if (!parseReferenceTypeSignature()) {
            return false;
          }
        }
      }
      return consume('>');
    }

    private boolean parseJavaTypeSignature() {
      if (pos >= input.length()) {
        return false;
      }
      if (isBaseType(input.charAt(pos))) {
        pos++;
        return true;
      }
      return parseReferenceTypeSignature();
    }

    private boolean parseReferenceTypeSignature() {
      if (pos >= input.length()) {
        return false;
      }
      switch (input.charAt(pos)) {
        case 'L':
          return parseClassTypeSignature();
        case 'T':
          return parseTypeVariableSignature();
        case '[':
          pos++;
          return parseJavaTypeSignature();
        default:
          return false;
      }
    }

    private boolean parseClassTypeSignature() {
      if (!consume('L')) {
        return false;
      }
      String name = readInternalName();
      if (name == null) {
        return false;
      }
      classes.add(name);
      if (pos < input.length() && input.charAt(pos) == '<' && !parseTypeArguments()) {
        return false;
      }
      while (pos < input.length() && input.charAt(pos) == '.') {
        pos++;
        int start = pos;
        if (!parseIdentifier()) {
          return false;
        }
        name = name + '$' + input.substring(start, pos);
        classes.add(name);
        if (pos < input.length() && input.charAt(pos) == '<' && !parseTypeArguments()) {
          return false;
        }
      }
      return consume(';');
    }

    private boolean parseTypeArguments() {
      if (!consume('<')) {
        return false;
      }
      if (pos >= input.length() || input.charAt(pos) == '>') {
        return false;
      }
      while (pos < input.length() && input.charAt(pos) != '>') {
        char c = input.charAt(pos);
        if (c == '*') {
          pos++;
        } else {
          if (c == '+' || c == '-') {
            pos++;
          }
          if (!parseReferenceTypeSignature()) {
            return false;
          }
        }
      }
      return consume('>');
    }

    private boolean parseTypeVariableSignature() {
      return consume('T') && parseIdentifier() && consume(';');
    }

    private boolean parseIdentifier() {
      int start = pos;
      while (pos < input.length() && isIdentifierChar(input.charAt(pos))) {
        pos++;
      }
      return pos > start;
    }

    private String readInternalName() {
      int start = pos;
      boolean segmentNonEmpty = false;
      while (pos < input.length()) {
        char c = input.charAt(pos);
        if (c == '/') {
          if (!segmentNonEmpty) {
            return null;
          }
          segmentNonEmpty = false;
          pos++;
        } else if (isIdentifierChar(c)) {
          segmentNonEmpty = true;
          pos++;
        } else {
          break;
        }
      }
      return segmentNonEmpty ? input.substring(start, pos) : null;
    }

    private boolean consume(char expected) {
      if (pos >= input.length() || input.charAt(pos) != expected) {
        return false;
      }
      pos++;
      return true;
    }

    private static boolean isBaseType(char c) {
      return c == 'B' || c == 'C' || c == 'D' || c == 'F' || c == 'I' || c == 'J' || c == 'S'
          || c == 'Z';
    }

    private static boolean isReferenceStart(char c) {
      return c == 'L' || c == 'T' || c == '[';
    }

    private static boolean isIdentifierChar(char c) {
      return !Character.isWhitespace(c)
          && c != '.'
          && c != ';'
          && c != '['
          && c != '/'
          && c != '<'
          && c != '>'
          && c != ':';
    }
  }
}
