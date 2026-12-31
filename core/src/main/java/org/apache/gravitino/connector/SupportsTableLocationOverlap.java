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
package org.apache.gravitino.connector;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * A server-internal, connector-side capability for catalogs that can detect existing tables whose
 * storage locations overlap candidate table properties (for example, Iceberg's {@code location},
 * {@code write.data.path}, and {@code write.metadata.path}).
 *
 * <p>The Gravitino authorization layer queries this capability during table creation and alteration
 * so that setting a storage location overlapping another live table requires read access to that
 * overlapping table.
 */
@Evolving
public interface SupportsTableLocationOverlap {

  /**
   * Finds existing tables (other than {@code targetTable}) in this catalog whose storage locations
   * overlap any candidate storage location specified in {@code properties}.
   *
   * @param targetTable The destination table identifier ({@code metalake.catalog.schema.table}) to
   *     exclude from matches.
   * @param properties Candidate table properties supplied by a create or alter request.
   * @return Identifiers ({@code metalake.catalog.schema.table}) of overlapping live tables, or an
   *     empty list when no overlap exists.
   */
  List<NameIdentifier> findOverlappingTables(
      NameIdentifier targetTable, Map<String, String> properties);

  /**
   * Finds existing tables (other than {@code targetTable}) whose storage locations overlap any
   * candidate storage location across multiple property batches (for example, repeated property
   * updates within one alter request) in a single discovery pass when supported.
   *
   * @param targetTable The destination table identifier ({@code metalake.catalog.schema.table}) to
   *     exclude from matches.
   * @param propertyBatches Candidate property maps supplied by a create or alter request.
   * @return Deduplicated identifiers of overlapping live tables, or an empty list when no overlap
   *     exists.
   */
  default List<NameIdentifier> findOverlappingTables(
      NameIdentifier targetTable, List<Map<String, String>> propertyBatches) {
    if (propertyBatches == null || propertyBatches.isEmpty()) {
      return List.of();
    }
    Set<NameIdentifier> matches = new LinkedHashSet<>();
    for (Map<String, String> batch : propertyBatches) {
      if (batch != null && !batch.isEmpty()) {
        List<NameIdentifier> found = findOverlappingTables(targetTable, batch);
        if (found != null) {
          matches.addAll(found);
        }
      }
    }
    return List.copyOf(matches);
  }
}
