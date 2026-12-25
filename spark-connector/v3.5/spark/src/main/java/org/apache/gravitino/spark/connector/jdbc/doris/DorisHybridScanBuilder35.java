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

package org.apache.gravitino.spark.connector.jdbc.doris;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import org.apache.doris.spark.client.DorisFrontendClient;
import org.apache.doris.spark.config.DorisConfig;
import org.apache.doris.spark.config.DorisOptions;
import org.apache.doris.spark.read.DorisScanBuilder;
import org.apache.doris.spark.rest.models.Field;
import org.apache.doris.spark.util.SchemaConvertors;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownAggregates;
import org.apache.spark.sql.connector.read.SupportsPushDownLimit;
import org.apache.spark.sql.connector.read.SupportsPushDownOffset;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownTopN;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/** Coordinates the official Doris detail reader with Spark's JDBC query planner. */
final class DorisHybridScanBuilder35
    implements ScanBuilder,
        SupportsPushDownRequiredColumns,
        SupportsPushDownV2Filters,
        SupportsPushDownLimit,
        SupportsPushDownAggregates,
        SupportsPushDownTopN,
        SupportsPushDownOffset {

  private final DorisScanBuilder nativeBuilder;
  private final JDBCScanBuilder jdbcBuilder;
  private final BooleanSupplier schemaMatches;
  private final Set<String> timestampColumns = new HashSet<>();
  private boolean useJdbc;
  private Integer pushedUpperBound;
  private Predicate[] pushedPredicates = new Predicate[0];

  DorisHybridScanBuilder35(
      DorisScanBuilder nativeBuilder,
      JDBCScanBuilder jdbcBuilder,
      StructType schema,
      BooleanSupplier schemaMatches) {
    this.nativeBuilder = nativeBuilder;
    this.jdbcBuilder = jdbcBuilder;
    this.schemaMatches = schemaMatches;
    for (StructField field : schema.fields()) {
      if (DataTypes.TimestampType.equals(field.dataType())
          || DataTypes.TimestampNTZType.equals(field.dataType())) {
        timestampColumns.add(field.name().toLowerCase(Locale.ROOT));
      }
    }
  }

  static ScanBuilder create(
      JDBCScanBuilder jdbcBuilder,
      Identifier identifier,
      StructType schema,
      Map<String, String> nativeOptions,
      JdbcCredential credential) {
    Map<String, String> options = new HashMap<>(nativeOptions);
    // Flight SQL embeds the identifier directly in SQL, including reserved table names.
    String table =
        "thrift".equalsIgnoreCase(options.get("doris.read.mode"))
            ? identifier.toString()
            : "`" + identifier.namespace()[0] + "`.`" + identifier.name() + "`";
    options.put("doris.table.identifier", table);
    options.put("doris.user", credential.jdbcUser());
    options.put("doris.password", credential.jdbcPassword());
    try {
      DorisConfig config = DorisConfig.fromMap(options, false);
      // Spark negotiates filters before it decides whether to push global operations to JDBC.
      return new DorisHybridScanBuilder35(
          new DorisScanBuilder(config, schema),
          jdbcBuilder,
          schema,
          () -> matchesPhysicalSchema(identifier, schema, config));
    } catch (Exception e) {
      throw new IllegalArgumentException("Unable to initialize the Doris native reader");
    }
  }

  static boolean matchesPhysicalSchema(
      Identifier identifier, StructType schema, DorisConfig config) {
    try {
      // The native reader matches projected names exactly. The JDBC baseline permits certain
      // aliases and case differences, so compare the connector's physical schema first.
      DorisFrontendClient frontend = new DorisFrontendClient(config);
      try {
        List<Field> columns =
            frontend.getTableSchema(identifier.namespace()[0], identifier.name()).getProperties();
        return schemasCompatible(
            schema, columns, config.getValue(DorisOptions.DORIS_READ_ARRAY_NATIVE_TYPE));
      } finally {
        frontend.close();
      }
    } catch (Exception e) {
      // Third-party exception messages can contain catalog options or vended credentials.
      throw new IllegalArgumentException("Unable to validate the Doris native schema");
    }
  }

  static boolean schemasCompatible(StructType schema, List<Field> columns, boolean arrayNative)
      throws Exception {
    if (schema.size() != columns.size()) {
      return false;
    }
    for (int i = 0; i < columns.size(); i++) {
      Field column = columns.get(i);
      StructField logical = schema.fields()[i];
      String name = logical.name();
      if (name.contains("`") || name.contains(".") || !name.equals(column.getName())) {
        return false;
      }
      DataType physical =
          SchemaConvertors.toCatalystType(
              column.getType(), column.getPrecision(), column.getScale(), arrayNative);
      if (!logical.dataType().equals(physical)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public Scan build() {
    return useJdbc || !schemaMatches.getAsBoolean() ? jdbcBuilder.build() : nativeBuilder.build();
  }

  @Override
  public void pruneColumns(StructType requiredSchema) {
    jdbcBuilder.pruneColumns(requiredSchema);
    // The Doris connector retains its full schema for an empty projection.
    useJdbc |= requiredSchema.isEmpty();
    // Native timestamp decoding uses the executor's default time zone, whereas JDBC may use a
    // configured connection time zone. Spark includes columns needed for residual filters here.
    useJdbc |= Arrays.stream(requiredSchema.fieldNames()).anyMatch(this::isTimestamp);
    if (!useJdbc) {
      nativeBuilder.pruneColumns(requiredSchema);
    }
  }

  @Override
  public Predicate[] pushPredicates(Predicate[] predicates) {
    List<Predicate> jdbcCandidates = new ArrayList<>(Arrays.asList(predicates));
    jdbcCandidates.removeIf(this::referencesTimestamp);
    Predicate[] jdbcResidual = jdbcBuilder.pushPredicates(jdbcCandidates.toArray(new Predicate[0]));
    jdbcCandidates.removeAll(Arrays.asList(jdbcResidual));
    Predicate[] nativeResidual =
        nativeBuilder.pushPredicates(jdbcCandidates.toArray(new Predicate[0]));
    jdbcCandidates.removeAll(Arrays.asList(nativeResidual));
    pushedPredicates = jdbcCandidates.toArray(new Predicate[0]);
    List<Predicate> residual = new ArrayList<>(Arrays.asList(predicates));
    residual.removeAll(jdbcCandidates);
    return residual.toArray(new Predicate[0]);
  }

  @Override
  public Predicate[] pushedPredicates() {
    return pushedPredicates.clone();
  }

  @Override
  public boolean pushLimit(int limit) {
    return recordLimit(jdbcBuilder.pushLimit(limit), limit);
  }

  @Override
  public boolean supportCompletePushDown(Aggregation aggregation) {
    return jdbcBuilder.supportCompletePushDown(aggregation);
  }

  @Override
  public boolean pushAggregation(Aggregation aggregation) {
    boolean accepted = jdbcBuilder.pushAggregation(aggregation);
    useJdbc |= accepted;
    return accepted;
  }

  @Override
  public boolean pushTopN(SortOrder[] orders, int limit) {
    return recordLimit(jdbcBuilder.pushTopN(orders, limit), limit);
  }

  @Override
  public boolean isPartiallyPushed() {
    return jdbcBuilder.isPartiallyPushed();
  }

  @Override
  public boolean pushOffset(int offset) {
    if (pushedUpperBound != null && offset >= pushedUpperBound) {
      return false;
    }
    boolean accepted = jdbcBuilder.pushOffset(offset);
    if (accepted) {
      useJdbc = true;
      if (pushedUpperBound != null) {
        pushedUpperBound -= offset;
      }
    }
    return accepted;
  }

  private boolean recordLimit(boolean accepted, int limit) {
    if (accepted) {
      useJdbc = true;
      pushedUpperBound = limit;
    }
    return accepted;
  }

  private boolean isTimestamp(String name) {
    return timestampColumns.contains(name.toLowerCase(Locale.ROOT));
  }

  private boolean referencesTimestamp(Predicate predicate) {
    if ("IS_NULL".equals(predicate.name()) || "IS_NOT_NULL".equals(predicate.name())) {
      return false;
    }
    // Doris 26.1.0 renders timestamps through java.sql.Timestamp.toString(), which depends on
    // the JVM default time zone and may differ from Spark's session time zone.
    for (NamedReference reference : predicate.references()) {
      String[] fields = reference.fieldNames();
      if (fields.length > 0 && isTimestamp(fields[0])) {
        return true;
      }
    }
    return false;
  }
}
