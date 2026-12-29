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
package org.apache.gravitino.catalog.clickhouse;

import static org.apache.gravitino.connector.PropertyEntry.enumImmutablePropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringOptionalPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringPropertyEntry;
import static org.apache.gravitino.connector.PropertyEntry.stringReservedPropertyEntry;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.collections4.BidiMap;
import org.apache.commons.collections4.bidimap.TreeBidiMap;
import org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.ClusterConstants;
import org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.DistributedTableConstants;
import org.apache.gravitino.catalog.clickhouse.ClickHouseConstants.TableConstants;
import org.apache.gravitino.catalog.jdbc.JdbcTablePropertiesMetadata;
import org.apache.gravitino.connector.PropertyEntry;

public class ClickHouseTablePropertiesMetadata extends JdbcTablePropertiesMetadata {
  public static final String GRAVITINO_ENGINE_KEY = TableConstants.ENGINE;
  public static final String CLICKHOUSE_ENGINE_KEY = TableConstants.ENGINE_UPPER;

  /** Property key for the structured ClickHouse projection definitions. */
  public static final String CLICKHOUSE_PROJECTIONS_KEY = "clickhouse.projections";

  // The following two properties are mapped to ClickHouse table properties and can be used by
  // tables with different engines.
  public static final PropertyEntry<String> COMMENT_PROPERTY_ENTRY =
      stringReservedPropertyEntry(COMMENT_KEY, "The table comment", true);
  public static final PropertyEntry<ENGINE> ENGINE_PROPERTY_ENTRY =
      enumImmutablePropertyEntry(
          GRAVITINO_ENGINE_KEY,
          "The table engine",
          false,
          ENGINE.class,
          ENGINE.MERGETREE,
          false,
          false);

  // The following two are for cluster tables
  public static final PropertyEntry<String> CLUSTER_NAME_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          ClusterConstants.CLUSTER_NAME,
          "The cluster name for DDL operations, for example, creating on cluster tables",
          false,
          "",
          false);
  public static final PropertyEntry<String> ON_CLUSTER_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          ClusterConstants.ON_CLUSTER,
          "Whether to use 'ON CLUSTER' clause when creating tables in ClickHouse",
          false,
          "",
          false);

  // The following is for ClickHouse GraphiteMergeTree engine
  public static final PropertyEntry<String> GRAPHITE_CONFIG_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          TableConstants.GRAPHITE_CONFIG,
          "The graphite_rollup config element name for GraphiteMergeTree engine",
          false,
          "",
          false);

  // The following three are for ClickHouse Distributed engine
  public static final PropertyEntry<String> CLUSTER_REMOTE_DATABASE_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          DistributedTableConstants.REMOTE_DATABASE,
          "The remote database name for ClickHouse distributed tables",
          false,
          "",
          false);
  public static final PropertyEntry<String> CLUSTER_REMOTE_TABLE_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          DistributedTableConstants.REMOTE_TABLE,
          "The remote table name for ClickHouse distributed tables",
          false,
          "",
          false);
  public static final PropertyEntry<String> CLUSTER_SHARDING_KEY_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          DistributedTableConstants.SHARDING_KEY,
          "The sharding key for ClickHouse distributed tables",
          false,
          "",
          false);

  /** Parameters accepted by the supported parameterized MergeTree engines. */
  public static final PropertyEntry<String> ENGINE_PARAMETERS_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          TableConstants.ENGINE_PARAMETERS,
          "Parameters supplied when creating, and restored when loading, ReplacingMergeTree, "
              + "SummingMergeTree, CollapsingMergeTree, and VersionedCollapsingMergeTree tables. "
              + "Use graphite.config for GraphiteMergeTree.",
          false,
          "",
          false);

  /**
   * ClickHouse's canonical native partition expression as returned by system.tables.partition_key.
   * Read-only: populated when loading a table, exposing an empty string for unpartitioned tables so
   * that the property key is always present.
   */
  public static final PropertyEntry<String> PARTITION_KEY_PROPERTY_ENTRY =
      stringPropertyEntry(
          TableConstants.PARTITION_KEY,
          "The canonical native partition expression of a ClickHouse table",
          false,
          true,
          "",
          false,
          true);

  /**
   * Structured ClickHouse projection definitions. This property is immutable because this connector
   * supports projection metadata round-tripping during table creation, not ALTER.
   */
  public static final PropertyEntry<String> CLICKHOUSE_PROJECTIONS_PROPERTY_ENTRY =
      stringOptionalPropertyEntry(
          CLICKHOUSE_PROJECTIONS_KEY,
          "Structured ClickHouse projection definitions for table creation",
          true,
          null,
          false);

  private static final Map<String, PropertyEntry<?>> PROPERTIES_METADATA =
      createPropertiesMetadata();

  public static final BidiMap<String, String> GRAVITINO_CONFIG_TO_CLICKHOUSE =
      createGravitinoConfigToClickhouse();

  private static BidiMap<String, String> createGravitinoConfigToClickhouse() {
    BidiMap<String, String> map = new TreeBidiMap<>();
    map.put(GRAVITINO_ENGINE_KEY, CLICKHOUSE_ENGINE_KEY);
    return map;
  }

  private static Map<String, PropertyEntry<?>> createPropertiesMetadata() {
    Map<String, PropertyEntry<?>> map = new HashMap<>();
    // For all tables with different engines
    map.put(COMMENT_PROPERTY_ENTRY.getName(), COMMENT_PROPERTY_ENTRY);
    map.put(ENGINE_PROPERTY_ENTRY.getName(), ENGINE_PROPERTY_ENTRY);
    // For ClickHouse GraphiteMergeTree engine
    map.put(GRAPHITE_CONFIG_PROPERTY_ENTRY.getName(), GRAPHITE_CONFIG_PROPERTY_ENTRY);
    // For ClickHouse Distributed engine
    map.put(ON_CLUSTER_PROPERTY_ENTRY.getName(), ON_CLUSTER_PROPERTY_ENTRY);
    map.put(CLUSTER_NAME_PROPERTY_ENTRY.getName(), CLUSTER_NAME_PROPERTY_ENTRY);
    map.put(
        CLUSTER_REMOTE_DATABASE_PROPERTY_ENTRY.getName(), CLUSTER_REMOTE_DATABASE_PROPERTY_ENTRY);
    map.put(CLUSTER_REMOTE_TABLE_PROPERTY_ENTRY.getName(), CLUSTER_REMOTE_TABLE_PROPERTY_ENTRY);
    map.put(CLUSTER_SHARDING_KEY_PROPERTY_ENTRY.getName(), CLUSTER_SHARDING_KEY_PROPERTY_ENTRY);
    map.put(ENGINE_PARAMETERS_PROPERTY_ENTRY.getName(), ENGINE_PARAMETERS_PROPERTY_ENTRY);
    map.put(PARTITION_KEY_PROPERTY_ENTRY.getName(), PARTITION_KEY_PROPERTY_ENTRY);
    map.put(CLICKHOUSE_PROJECTIONS_PROPERTY_ENTRY.getName(), CLICKHOUSE_PROJECTIONS_PROPERTY_ENTRY);

    return Collections.unmodifiableMap(map);
  }

  /** refer https://clickhouse.com/docs/en/engines/table-engines */
  public enum ENGINE {
    // MergeTree
    MERGETREE("MergeTree", true, true),
    REPLACINGMERGETREE("ReplacingMergeTree", true, true),
    SUMMINGMERGETREE("SummingMergeTree", true, true),
    AGGREGATINGMERGETREE("AggregatingMergeTree", true, true),
    COLLAPSINGMERGETREE("CollapsingMergeTree", true, true),
    VERSIONEDCOLLAPSINGMERGETREE("VersionedCollapsingMergeTree", true, true),
    GRAPHITEMERGETREE("GraphiteMergeTree", true, true),

    // Log
    TINYLOG("TinyLog"),
    STRIPELOG("StripeLog"),
    LOG("Log"),

    // Integration Engines
    ODBC("ODBC"),
    JDBC("JDBC"),
    MySQL("MySQL"),
    MONGODB("MongoDB"),
    Redis("Redis"),
    HDFS("HDFS"),
    S3("S3"),
    KAFKA("Kafka"),
    EMBEDDEDROCKSDB("EmbeddedRocksDB"),
    RABBITMQ("RabbitMQ"),
    POSTGRESQL("PostgreSQL"),
    S3QUEUE("S3Queue"),
    TIMESERIES("TimeSeries"),

    // Special Engines
    DISTRIBUTED("Distributed"),
    DICTIONARY("Dictionary"),
    MERGE("Merge"),
    FILE("File"),
    NULL("Null"),
    SET("Set"),
    JOIN("Join"),
    URL("URL"),
    VIEW("View"),
    MEMORY("Memory"),
    BUFFER("Buffer"),
    KEEPER_MAP("KeeperMap");

    private final String value;
    private final boolean requireOrderBy;
    private final boolean acceptPartition;

    ENGINE(String value) {
      this.value = value;
      this.requireOrderBy = false;
      this.acceptPartition = false;
    }

    ENGINE(String value, boolean requireOrderBy) {
      this.value = value;
      this.requireOrderBy = requireOrderBy;
      this.acceptPartition = false;
    }

    ENGINE(String value, boolean requireOrderBy, boolean acceptPartition) {
      this.value = value;
      this.requireOrderBy = requireOrderBy;
      this.acceptPartition = acceptPartition;
    }

    public String getValue() {
      return value;
    }

    public boolean isRequireOrderBy() {
      return requireOrderBy;
    }

    public boolean acceptPartition() {
      return acceptPartition;
    }

    public static ENGINE fromString(String engineText) {
      for (ENGINE engine : ENGINE.values()) {
        if (engine.value.equalsIgnoreCase(engineText)) {
          return engine;
        }
      }
      throw new IllegalArgumentException("Unknown ClickHouse engine: " + engineText);
    }
  }

  @Override
  protected Map<String, PropertyEntry<?>> specificPropertyEntries() {
    return PROPERTIES_METADATA;
  }

  @Override
  public Map<String, String> transformToJdbcProperties(Map<String, String> properties) {
    // Reuse the parent implementation to filter out the internal gravitino.identifier property.
    Map<String, String> transformed = new HashMap<>(super.transformToJdbcProperties(properties));
    // partition-key is read-only metadata; never write it back to ClickHouse.
    transformed.remove(TableConstants.PARTITION_KEY);
    // Rename the engine key to the ClickHouse-specific form.
    String engine = transformed.remove(GRAVITINO_ENGINE_KEY);
    if (engine != null) {
      transformed.put(CLICKHOUSE_ENGINE_KEY, engine);
    }
    return Collections.unmodifiableMap(transformed);
  }

  @Override
  public Map<String, String> convertFromJdbcProperties(Map<String, String> properties) {
    BidiMap<String, String> clickhouseConfigToGravitino =
        GRAVITINO_CONFIG_TO_CLICKHOUSE.inverseBidiMap();
    Map<String, String> converted = new HashMap<>();
    properties.forEach(
        (key, value) -> converted.put(clickhouseConfigToGravitino.getOrDefault(key, key), value));
    return Collections.unmodifiableMap(converted);
  }
}
