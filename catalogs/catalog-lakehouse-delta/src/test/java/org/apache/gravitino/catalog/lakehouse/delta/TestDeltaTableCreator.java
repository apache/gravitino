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
package org.apache.gravitino.catalog.lakehouse.delta;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import java.io.IOException;
import java.nio.file.Files;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestDeltaTableCreator {
  @TempDir java.nio.file.Path warehouse;
  final Configuration config = new Configuration();
  final Engine engine = DefaultEngine.create(config);
  final StructType schema = new StructType().add("id", LongType.LONG);
  final Transform[] partitions = new Transform[0];

  @Test
  void retriesOnlyItsOwnUnregisteredCommit() throws IOException {
    Path path = DeltaTableCreator.location(warehouse.toUri().toString(), "sales", "orders");
    Files.createDirectories(warehouse.resolve("sales/orders/_delta_log"));
    assertEquals(
        0,
        DeltaTableCreator.create(engine, config, path, "original", schema, partitions)
            .getVersion(engine));
    assertEquals(
        0,
        DeltaTableCreator.create(engine, config, path, "original", schema, partitions)
            .getVersion(engine));
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaTableCreator.create(engine, config, path, "other", schema, partitions));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DeltaTableCreator.create(
                engine, config, path, "original", schema.add("extra", LongType.LONG), partitions));
  }

  @Test
  void rejectsOccupiedLocationAndUnsupportedPartition() throws IOException {
    Files.writeString(warehouse.resolve("existing"), "keep");
    Path path = new Path(warehouse.toUri());
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaTableCreator.create(engine, config, path, "original", schema, partitions));
    assertEquals("keep", Files.readString(warehouse.resolve("existing")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DeltaTableCreator.create(
                engine, config, path, "original", schema, new Transform[] {Transforms.year("id")}));
  }

  @Test
  void requiresWarehouseAndKeepsTableWithinIt() {
    assertEquals(
        "s3a://bucket/sales/orders",
        DeltaTableCreator.location("s3a://bucket", "sales", "orders").toString());
    assertThrows(
        IllegalArgumentException.class, () -> DeltaTableCreator.location(null, "sales", "orders"));
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaTableCreator.location("relative", "sales", "orders"));
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaTableCreator.location("s3a://bucket/root", "..", "orders"));
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaTableCreator.location("s3a://bucket/root", "sales", "/elsewhere"));
  }
}
