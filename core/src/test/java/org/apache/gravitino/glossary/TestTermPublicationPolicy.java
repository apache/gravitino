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

package org.apache.gravitino.glossary;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests discovery with actual provider declarations on the server context class loader. */
public class TestTermPublicationPolicy {
  /** Test policy requiring approval. */
  public static class Deferred implements TermPublicationPolicy {
    @Override
    public boolean requiresApproval(String metalake) {
      return true;
    }
  }

  /** Second distinct provider for the ambiguous registration case. */
  public static class Other extends Deferred {}

  @Test
  void testDiscovery(@TempDir Path root) throws IOException {
    Path services = Files.createDirectories(root.resolve("META-INF/services"));
    Path registration = services.resolve(TermPublicationPolicy.class.getName());
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    try (URLClassLoader loader = new URLClassLoader(new URL[] {root.toUri().toURL()}, previous)) {
      thread.setContextClassLoader(loader);
      assertFalse(TermPublicationPolicy.load().requiresApproval("lake"));
      Files.writeString(registration, Deferred.class.getName());
      assertInstanceOf(Deferred.class, TermPublicationPolicy.load());
      Files.writeString(registration, Deferred.class.getName() + "\n" + Other.class.getName());
      assertThrows(IllegalStateException.class, TermPublicationPolicy::load);
    } finally {
      thread.setContextClassLoader(previous);
    }
  }
}
