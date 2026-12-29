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
package org.apache.gravitino.stats.storage;

import io.netty.util.Version;
import java.nio.charset.StandardCharsets;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Verifies that the Arrow memory backend brought in by lance-core works on the single Netty version
 * of the build. Arrow ships a patched copy of some netty-buffer classes, so a Netty upgrade has to
 * be validated against the real allocator and not only against the resolved dependency versions.
 */
public class TestArrowNettyMemory {

  private static final String EXPECTED_NETTY_VERSION_PROPERTY = "gravitino.expected.netty.version";

  @Test
  public void testNettyArtifactsUseTheBuildVersion() {
    String expected = System.getProperty(EXPECTED_NETTY_VERSION_PROPERTY);
    Assertions.assertNotNull(
        expected, "System property " + EXPECTED_NETTY_VERSION_PROPERTY + " must be set by Gradle");

    Assertions.assertEquals(
        expected, Version.identify().get("netty-buffer").artifactVersion(), "netty-buffer");
    Assertions.assertEquals(
        expected, Version.identify().get("netty-common").artifactVersion(), "netty-common");
  }

  @Test
  public void testArrowNettyBackendIsOnTheClasspath() throws Exception {
    // Arrow picks the Netty allocation manager when these classes are present; the second one is
    // Arrow's patched copy of a netty-buffer class and is the most sensitive to Netty upgrades.
    Assertions.assertNotNull(Class.forName("org.apache.arrow.memory.netty.NettyAllocationManager"));
    Assertions.assertNotNull(Class.forName("io.netty.buffer.PooledByteBufAllocatorL"));
  }

  @Test
  public void testAllocateReadAndReleaseBuffer() {
    try (BufferAllocator allocator = new RootAllocator();
        ArrowBuf buf = allocator.buffer(4096)) {
      Assertions.assertTrue(buf.capacity() >= 4096);
      for (int i = 0; i < 1024; i++) {
        buf.setInt(i * 4L, i);
      }
      for (int i = 0; i < 1024; i++) {
        Assertions.assertEquals(i, buf.getInt(i * 4L));
      }
      Assertions.assertTrue(allocator.getAllocatedMemory() >= 4096);
    }
  }

  @Test
  public void testAllocatorReleasesAllMemory() {
    BufferAllocator allocator = new RootAllocator();
    try (ArrowBuf buf = allocator.buffer(1 << 20)) {
      buf.setLong(0, 42L);
      Assertions.assertEquals(42L, buf.getLong(0));
    }
    Assertions.assertEquals(0L, allocator.getAllocatedMemory());
    allocator.close();
  }

  @Test
  public void testVectorsOnNettyBackedMemory() {
    try (BufferAllocator allocator = new RootAllocator();
        IntVector ints = new IntVector("ints", allocator);
        VarCharVector strings = new VarCharVector("strings", allocator)) {
      int rows = 10_000;
      ints.allocateNew(rows);
      strings.allocateNew(rows);
      for (int i = 0; i < rows; i++) {
        ints.setSafe(i, i);
        strings.setSafe(i, ("value-" + i).getBytes(StandardCharsets.UTF_8));
      }
      ints.setValueCount(rows);
      strings.setValueCount(rows);

      Assertions.assertEquals(rows, ints.getValueCount());
      Assertions.assertEquals(rows - 1, ints.get(rows - 1));
      Assertions.assertEquals(
          "value-9999", new String(strings.get(rows - 1), StandardCharsets.UTF_8));
    }
  }
}
