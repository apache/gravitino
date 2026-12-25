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
package org.apache.gravitino.catalog;

import com.google.common.collect.ImmutableBiMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.SupportsExternalId;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;

/** Connector identities stored privately with a registration's column snapshot. */
public final class ExternalTableIdentity {
  private static final String PREFIX = "gravitino.internal.identity.v1.";
  private static final String TABLE = PREFIX + "table";
  private static final String COLUMN = PREFIX + "column.";
  static final ExternalTableIdentity NONE = new ExternalTableIdentity(null, ImmutableBiMap.of());

  @Nullable private final String tableId;
  private final ImmutableBiMap<String, String> fields;

  private ExternalTableIdentity(@Nullable String tableId, ImmutableBiMap<String, String> fields) {
    this.tableId = tableId;
    this.fields = fields;
  }

  /**
   * Reads the external table identity from the stored registration.
   *
   * @param entity the registered table
   * @return its external identity, or null for legacy or unsupported registrations
   */
  @Nullable
  public static String storedId(TableEntity entity) {
    return entity.properties().get(TABLE);
  }

  // Read both table and column IDs from the very same connector snapshot before DTO conversion.
  static ExternalTableIdentity from(Table table) {
    if (!(table instanceof SupportsExternalId source)) {
      return NONE;
    }
    String id = source.externalId();
    Column[] columns = table.columns();
    if (id == null || columns == null) {
      return NONE;
    }
    ImmutableBiMap.Builder<String, String> fields = ImmutableBiMap.builder();
    for (Column column : columns) {
      if (!(column instanceof SupportsExternalId field)) {
        return NONE;
      }
      String fieldId = field.externalId();
      if (fieldId == null) {
        return NONE;
      }
      fields.put(column.name(), fieldId);
    }
    return new ExternalTableIdentity(id, fields.build());
  }

  boolean replaces(TableEntity entity) {
    String previous = storedId(entity);
    return tableId != null && previous != null && !tableId.equals(previous);
  }

  Map<String, String> properties(Map<String, String> previous, List<ColumnEntity> columns) {
    if (tableId == null) {
      return previous;
    }
    Map<String, String> properties = new HashMap<>(previous);
    properties.keySet().removeIf(key -> key.startsWith(PREFIX));
    properties.put(TABLE, tableId);
    for (ColumnEntity column : columns) {
      String id = fields.get(column.name());
      if (id != null) {
        properties.put(COLUMN + column.id(), id);
      }
    }
    return properties;
  }

  Map<String, String> changes(TableEntity entity, Map<String, String> fallback) {
    if (tableId == null || storedId(entity) == null) {
      // Existing installations have no IDs until their first load or pre-commit bootstrap.
      return fallback;
    }
    if (replaces(entity)) {
      throw new IllegalStateException("External identity changed for " + entity.nameIdentifier());
    }
    Map<String, String> changes = new HashMap<>();
    for (ColumnEntity column : entity.columns()) {
      String field = entity.properties().get(COLUMN + column.id());
      // Missing IDs denote a drop, even if the source reused the old name.
      String current = field == null ? null : fields.inverse().get(field);
      if (!column.name().equals(current)) {
        changes.put(column.name(), current);
      }
    }
    return changes;
  }
}
