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

package org.apache.gravitino.flink.connector.catalog;

import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_CLIENT_CONFIG;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_METALAKE;
import static org.apache.gravitino.flink.connector.store.GravitinoCatalogStoreFactoryOptions.GRAVITINO_URI;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.catalog.CommonCatalogOptions;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.TableFactoryUtil;
import org.apache.gravitino.client.GravitinoClientConfiguration;

/** The Gravitino server, metalake, and client configuration of a catalog manager. */
@Internal
public final class CatalogManagerSettings {
  private final String uri;
  private final String metalake;
  private final Map<String, String> clientConfig;

  private CatalogManagerSettings(String uri, String metalake, Map<String, String> clientConfig) {
    this.uri = uri;
    this.metalake = metalake;
    this.clientConfig = clientConfig;
  }

  /**
   * Creates settings from their values.
   *
   * @param uri Gravitino server uri
   * @param metalake metalake name
   * @param clientConfig Gravitino client properties
   * @return the settings
   */
  public static CatalogManagerSettings of(
      String uri, String metalake, Map<String, String> clientConfig) {
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(uri), "Gravitino uri cannot be null or empty");
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(metalake), "MetalakeName cannot be null or empty");
    Preconditions.checkNotNull(clientConfig, "GravitinoClientConfig cannot be null");
    return new CatalogManagerSettings(uri, metalake, ImmutableMap.copyOf(clientConfig));
  }

  /**
   * Creates settings from the options of a Gravitino catalog store, without the store prefix.
   *
   * @param storeOptions the catalog store options
   * @return the settings
   */
  public static CatalogManagerSettings fromStoreOptions(ReadableConfig storeOptions) {
    String uri = storeOptions.get(GRAVITINO_URI);
    String metalake = storeOptions.get(GRAVITINO_METALAKE);
    Preconditions.checkArgument(
        uri != null && metalake != null,
        "Both %s and %s must be set",
        GRAVITINO_URI.key(),
        GRAVITINO_METALAKE.key());
    return of(uri, metalake, clientConfig(storeOptions));
  }

  /**
   * Returns the settings of the Gravitino catalog store that a session configuration selects.
   *
   * @param sessionConfiguration the configuration that Flink passes to catalog factories
   * @param classLoader the class loader of the session
   * @return the settings, or null if the session does not use the Gravitino catalog store
   */
  @Nullable
  public static CatalogManagerSettings fromSessionConfiguration(
      ReadableConfig sessionConfiguration, ClassLoader classLoader) {
    if (!isGravitinoCatalogStore(sessionConfiguration)) {
      return null;
    }
    Configuration configuration = Configuration.fromMap(sessionConfiguration.toMap());
    Map<String, String> storeOptions =
        TableFactoryUtil.buildCatalogStoreFactoryContext(configuration, classLoader).getOptions();
    return fromStoreOptions(Configuration.fromMap(storeOptions));
  }

  /**
   * Returns the settings of the Gravitino catalog store of the session that creates a catalog.
   *
   * @param context the context of the catalog factory
   * @return the settings, or null if the session does not use the Gravitino catalog store
   */
  @Nullable
  public static CatalogManagerSettings fromCatalogContext(CatalogFactory.Context context) {
    return fromSessionConfiguration(context.getConfiguration(), context.getClassLoader());
  }

  /**
   * Returns the Gravitino client properties, including authentication entries.
   *
   * @return the immutable client properties
   */
  public Map<String, String> clientConfig() {
    return clientConfig;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof CatalogManagerSettings)) {
      return false;
    }
    CatalogManagerSettings that = (CatalogManagerSettings) o;
    return uri.equals(that.uri)
        && metalake.equals(that.metalake)
        && clientConfig.equals(that.clientConfig);
  }

  @Override
  public int hashCode() {
    return Objects.hash(uri, metalake, clientConfig);
  }

  @Override
  public String toString() {
    return "CatalogManagerSettings{metalake='" + metalake + "'}";
  }

  static boolean isGravitinoCatalogStore(@Nullable ReadableConfig sessionConfiguration) {
    if (sessionConfiguration == null) {
      return false;
    }
    Configuration configuration = Configuration.fromMap(sessionConfiguration.toMap());
    return GRAVITINO.equals(configuration.get(CommonCatalogOptions.TABLE_CATALOG_STORE_KIND));
  }

  String uri() {
    return uri;
  }

  String metalake() {
    return metalake;
  }

  private static Map<String, String> clientConfig(ReadableConfig storeOptions) {
    return storeOptions.get(GRAVITINO_CLIENT_CONFIG).entrySet().stream()
        .collect(
            Collectors.toMap(
                entry ->
                    GravitinoClientConfiguration.GRAVITINO_CLIENT_CONFIG_PREFIX + entry.getKey(),
                Map.Entry::getValue,
                (oldVal, newVal) -> newVal));
  }
}
