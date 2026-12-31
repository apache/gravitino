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
 *
 */
package org.apache.gravitino.lance.common.utils;

import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_STORAGE_OPTIONS_PREFIX;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_FORMAT;
import static org.apache.gravitino.lance.common.utils.LanceConstants.LANCE_TABLE_REGISTER;

import com.google.common.base.Preconditions;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.gravitino.rel.Table;

/** Utility methods for Lance storage properties. */
public final class LancePropertiesUtils {

  private LancePropertiesUtils() {
    // Utility class.
  }

  /**
   * Returns whether the supplied table format identifies a Lance table.
   *
   * @param tableFormat the table format, which may be null
   * @return true when the format is Lance, ignoring case
   */
  public static boolean isLanceTableFormat(String tableFormat) {
    return LANCE_TABLE_FORMAT.equalsIgnoreCase(tableFormat);
  }

  /**
   * Returns whether the table's data is externally owned.
   *
   * <p>Registered Lance tables are external even when an older registration omitted or incorrectly
   * stored the external flag. Other formats retain their explicit external flag semantics.
   *
   * @param tableProperties the stored table properties
   * @return true for an explicitly external table or a registered Lance table
   */
  public static boolean isExternalTable(Map<String, String> tableProperties) {
    return Boolean.parseBoolean(tableProperties.get(Table.PROPERTY_EXTERNAL))
        || isRegisteredLanceTable(tableProperties);
  }

  /**
   * Makes registered Lance table properties explicitly external without changing the input map.
   *
   * @param tableProperties the table properties
   * @return a copy with external=true for a registered Lance table, or the input when unchanged
   */
  public static Map<String, String> normalizeTableProperties(Map<String, String> tableProperties) {
    if (!isRegisteredLanceTable(tableProperties)
        || "true".equals(tableProperties.get(Table.PROPERTY_EXTERNAL))) {
      return tableProperties;
    }
    Map<String, String> normalized = new LinkedHashMap<>(tableProperties);
    normalized.put(Table.PROPERTY_EXTERNAL, "true");
    return normalized;
  }

  /**
   * Extracts Lance storage options from a property map.
   *
   * @param tableProperties the source properties
   * @return the Lance storage options without the `lance.storage.` prefix
   * @throws IllegalArgumentException if a property key is exactly `lance.storage.`
   */
  public static Map<String, String> getLanceStorageOptions(Map<String, String> tableProperties) {
    if (tableProperties == null || tableProperties.isEmpty()) {
      return Map.of();
    }

    return tableProperties.entrySet().stream()
        .filter(entry -> entry.getKey().startsWith(LANCE_STORAGE_OPTIONS_PREFIX))
        .collect(
            Collectors.toMap(
                entry -> {
                  String propertyKey = entry.getKey();
                  Preconditions.checkArgument(
                      !LANCE_STORAGE_OPTIONS_PREFIX.equals(propertyKey),
                      "Lance storage option key cannot be empty: %s",
                      propertyKey);
                  return propertyKey.substring(LANCE_STORAGE_OPTIONS_PREFIX.length());
                },
                Map.Entry::getValue,
                (left, right) -> right,
                LinkedHashMap::new));
  }

  /**
   * Resolves the effective Lance storage options. If the table sets any {@code lance.storage.*}
   * properties, only the table storage options are used; otherwise, the catalog storage options are
   * inherited.
   *
   * <p>Catalog and table storage options are never merged key-by-key. Table properties come from
   * the table creator, while catalog storage options usually hold the server's credentials. Merging
   * them would allow a table to combine catalog credentials with table-supplied routing or network
   * options (such as {@code endpoint} or proxy settings), causing the server to send signed
   * requests with catalog credentials to a location the table creator chose.
   *
   * @param catalogProperties the catalog properties
   * @param tableProperties the table properties
   * @return the effective storage options
   */
  public static Map<String, String> resolveLanceStorageOptions(
      Map<String, String> catalogProperties, Map<String, String> tableProperties) {
    Map<String, String> tableStorageOptions = getLanceStorageOptions(tableProperties);
    if (!tableStorageOptions.isEmpty()) {
      return new LinkedHashMap<>(tableStorageOptions);
    }
    return new LinkedHashMap<>(getLanceStorageOptions(catalogProperties));
  }

  /**
   * Converts Lance storage options to table properties.
   *
   * <p>The input map should use unprefixed Lance storage option keys. The returned map prefixes
   * each key with {@code lance.storage.}. A {@code null} input returns an empty map.
   *
   * @param storageOptions the unprefixed Lance storage options
   * @return the table properties with Lance storage option prefixes
   */
  public static Map<String, String> toTableProperties(Map<String, String> storageOptions) {
    return storageOptions == null
        ? Map.of()
        : storageOptions.entrySet().stream()
            .collect(
                Collectors.toMap(
                    entry -> LANCE_STORAGE_OPTIONS_PREFIX + entry.getKey(), Map.Entry::getValue));
  }

  private static boolean isRegisteredLanceTable(Map<String, String> tableProperties) {
    return isLanceTableFormat(tableProperties.get(Table.PROPERTY_TABLE_FORMAT))
        && Boolean.parseBoolean(tableProperties.get(LANCE_TABLE_REGISTER));
  }
}
