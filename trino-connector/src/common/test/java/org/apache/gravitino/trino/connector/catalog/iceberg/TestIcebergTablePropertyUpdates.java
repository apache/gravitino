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

package org.apache.gravitino.trino.connector.catalog.iceberg;

import static io.trino.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.trino.spi.TrinoException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TestIcebergTablePropertyUpdates {
  private final IcebergMetadataAdapter adapter =
      new IcebergMetadataAdapter(List.of(), IcebergPropertyMeta.TABLE_PROPERTY_META, List.of());

  @Test
  void testFileFormat() {
    assertEquals(
        Map.of("write.format.default", "orc"),
        adapter.toGravitinoTablePropertyUpdates(Map.of("format", Optional.of("OrC"))));
    assertEquals(
        Map.of("write.format.default", "parquet"),
        adapter.toGravitinoTablePropertyUpdates(Map.of("format", Optional.empty())));
    assertEquals(
        INVALID_TABLE_PROPERTY.toErrorCode(),
        assertThrows(
                TrinoException.class,
                () -> adapter.toGravitinoTablePropertyUpdates(Map.of("format", Optional.of("csv"))))
            .getErrorCode());
  }

  @Test
  void testRejectLocationBeforeApplyingFormat() {
    for (Optional<Object> location :
        List.of(Optional.<Object>of("s3://bucket/new-path"), Optional.empty())) {
      assertEquals(
          NOT_SUPPORTED.toErrorCode(),
          assertThrows(
                  TrinoException.class,
                  () ->
                      adapter.toGravitinoTablePropertyUpdates(
                          Map.of("format", Optional.of("orc"), "location", location)))
              .getErrorCode());
    }
  }

  @Test
  void testRejectLayoutChangesIncludingResetsAndMixedUpdates() {
    for (String property : List.of("partitioning", "sorted_by")) {
      assertEquals(
          NOT_SUPPORTED.toErrorCode(),
          assertThrows(
                  TrinoException.class,
                  () -> adapter.toGravitinoTablePropertyUpdates(Map.of(property, Optional.empty())))
              .getErrorCode());
      assertEquals(
          NOT_SUPPORTED.toErrorCode(),
          assertThrows(
                  TrinoException.class,
                  () ->
                      adapter.toGravitinoTablePropertyUpdates(
                          Map.of(
                              property, Optional.of(List.of("col")), "format", Optional.of("orc"))))
              .getErrorCode());
    }
  }
}
