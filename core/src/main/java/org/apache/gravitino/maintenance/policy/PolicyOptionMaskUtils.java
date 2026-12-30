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
package org.apache.gravitino.maintenance.policy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.connector.PropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;
import org.apache.gravitino.secret.SecretPropertyUtils;

/**
 * Masks Iceberg maintenance policy {@code jobOptions} and {@code updaterOptions} for API responses.
 *
 * <p>Declared Iceberg catalog keys and Iceberg client keys follow the catalog {@code hidden} flag.
 * Undeclared keys still use {@link SecretPropertyUtils#isSensitivePropertyKey(String)}. Secret
 * manager URN values are always masked.
 */
public final class PolicyOptionMaskUtils {

  private static final String SPARK_SQL_CATALOG_PREFIX = "spark.sql.catalog.";

  private static final PropertiesMetadata CATALOG_METADATA =
      IcebergCatalogOptionPropertiesMetadata.INSTANCE;

  private static final PropertiesMetadata CLIENT_METADATA =
      IcebergClientPropertiesMetadata.INSTANCE;

  private PolicyOptionMaskUtils() {}

  /**
   * Returns a masked copy of {@code options}, or the original map when nothing needs masking.
   *
   * @param options policy option bag, may be null
   * @return masked options, an empty map when {@code options} is null, or the original map when
   *     unchanged
   */
  public static Map<String, String> maskOptionMap(@Nullable Map<String, String> options) {
    if (options == null || options.isEmpty()) {
      return options == null ? Collections.emptyMap() : options;
    }
    Map<String, String> masked = new LinkedHashMap<>();
    boolean changed = false;
    for (Map.Entry<String, String> entry : options.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (shouldMask(key, value)) {
        masked.put(key, HiddenPropertyMaskUtils.MASKED_VALUE);
        changed = true;
      } else {
        masked.put(key, value);
      }
    }
    return changed ? Collections.unmodifiableMap(masked) : options;
  }

  static boolean shouldMask(@Nullable String key, @Nullable String value) {
    if (key == null) {
      return false;
    }
    if (SecretPropertyUtils.isSecretProperty(key, value)) {
      return true;
    }
    PropertyEntry<?> declared = findDeclaredEntry(key);
    if (declared != null) {
      return declared.isHidden();
    }
    return SecretPropertyUtils.isSensitivePropertyKey(key);
  }

  @Nullable
  private static PropertyEntry<?> findDeclaredEntry(String key) {
    for (String candidate : lookupKeys(key)) {
      PropertyEntry<?> catalogEntry = findIgnoreCase(CATALOG_METADATA, candidate);
      if (catalogEntry != null) {
        return catalogEntry;
      }
      PropertyEntry<?> clientEntry = findIgnoreCase(CLIENT_METADATA, candidate);
      if (clientEntry != null) {
        return clientEntry;
      }
    }
    return null;
  }

  private static List<String> lookupKeys(String key) {
    List<String> keys = new ArrayList<>();
    keys.add(key);
    if (key.length() <= SPARK_SQL_CATALOG_PREFIX.length()
        || !key.regionMatches(
            true, 0, SPARK_SQL_CATALOG_PREFIX, 0, SPARK_SQL_CATALOG_PREFIX.length())) {
      return keys;
    }
    String rest = key.substring(SPARK_SQL_CATALOG_PREFIX.length());
    int dot = rest.indexOf('.');
    while (dot >= 0 && dot < rest.length() - 1) {
      keys.add(rest.substring(dot + 1));
      dot = rest.indexOf('.', dot + 1);
    }
    return keys;
  }

  @Nullable
  private static PropertyEntry<?> findIgnoreCase(PropertiesMetadata metadata, String key) {
    if (metadata.containsProperty(key)) {
      return metadata.getPropertyEntry(key);
    }
    String lowerKey = key.toLowerCase(Locale.ROOT);
    PropertyEntry<?> prefixMatch = null;
    int prefixLength = -1;
    for (PropertyEntry<?> entry : metadata.propertyEntries().values()) {
      String name = entry.getName();
      if (name.equalsIgnoreCase(key)) {
        return entry;
      }
      if (entry.isPrefix()
          && lowerKey.startsWith(name.toLowerCase(Locale.ROOT))
          && name.length() > prefixLength) {
        prefixMatch = entry;
        prefixLength = name.length();
      }
    }
    return prefixMatch;
  }
}
