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
package org.apache.gravitino.maintenance.jobs.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.maintenance.optimizer.common.PartitionEntryImpl;
import org.apache.gravitino.maintenance.optimizer.recommender.job.PartitionUtils;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link IcebergTableMetadata}. */
public class TestIcebergTableMetadata {

  @Test
  public void testIdentityPartitionWhereUsesSharedPartitionUtils() {
    Schema schema =
        new Schema(
            NestedField.required(1, "id", org.apache.iceberg.types.Types.IntegerType.get()),
            NestedField.required(2, "region", org.apache.iceberg.types.Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("region").build();

    Column[] columns = IcebergTableMetadata.columns(schema);
    Transform[] partitioning = IcebergTableMetadata.partitioning(spec, schema);

    assertEquals(2, columns.length);
    assertEquals("region", columns[1].name());
    assertEquals(Types.StringType.get(), columns[1].dataType());
    assertEquals(1, partitioning.length);
    assertTrue(partitioning[0] instanceof Transform.SingleFieldTransform);

    String where =
        PartitionUtils.getWhereClauseForPartitions(
            List.of(PartitionPath.of(List.of(new PartitionEntryImpl("region", "due")))),
            columns,
            partitioning,
            "ice");
    assertEquals("(`region` = 'due')", where);
  }

  @Test
  public void testDayPartitionAndVoidFieldAreConverted() {
    Schema schema =
        new Schema(
            NestedField.required(1, "id", org.apache.iceberg.types.Types.IntegerType.get()),
            NestedField.optional(
                2, "event_ts", org.apache.iceberg.types.Types.TimestampType.withoutZone()),
            NestedField.required(3, "region", org.apache.iceberg.types.Types.StringType.get()));
    PartitionSpec spec =
        PartitionSpec.builderFor(schema).alwaysNull("region").day("event_ts").build();

    Transform[] partitioning = IcebergTableMetadata.partitioning(spec, schema);
    assertEquals(1, partitioning.length);

    PartitionPath scoped =
        IcebergTableMetadata.withoutVoidFields(
            PartitionPath.of(
                List.of(
                    new PartitionEntryImpl("region_null", "ignored"),
                    new PartitionEntryImpl("event_ts_day", "2026-01-01"))),
            spec);
    assertEquals(1, scoped.entries().size());
    assertEquals("2026-01-01", scoped.entries().get(0).partitionValue());

    String where =
        PartitionUtils.getWhereClauseForPartitions(
            List.of(scoped), IcebergTableMetadata.columns(schema), partitioning, "ice");
    assertEquals("(`ice`.system.days(`event_ts`) = DATE '2026-01-01')", where);
  }
}
