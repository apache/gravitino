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

import java.util.List;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.Evolving;

/**
 * A server-internal, connector-side capability that discovers live tables in the same catalog whose
 * storage locations overlap requested table location properties (such as {@code location}, {@code
 * write.data.path}, or {@code write.metadata.path}).
 *
 * <p>This is a {@link CatalogOperations} mixin consulted by Gravitino's authorization layer before
 * executing table create or alter operations so callers cannot point a table at another table's
 * storage directory without read access to that table.
 */
@Evolving
public interface SupportsTableLocationOverlap {

  /**
   * Finds live tables other than {@code targetTable} in this catalog whose storage locations
   * overlap any of the location properties supplied in {@code properties}.
   *
   * @param targetTable The table identifier being created or altered ({@code
   *     metalake.catalog.schema.table}).
   * @param properties The candidate table properties or property updates to inspect.
   * @return Overlapping live table identifiers in the same catalog, each formatted as {@code
   *     metalake.catalog.schema.table}.
   */
  List<NameIdentifier> findOverlappingTables(
      NameIdentifier targetTable, Map<String, String> properties);
}
