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

import com.google.common.annotations.VisibleForTesting;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.jdbc.GravitinoJdbcCatalogSpark35;
import org.apache.gravitino.spark.connector.jdbc.SparkJdbcTable;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableWritePrivilege;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTable;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Spark 3.5 Gravitino-owned, read-only Doris catalog facade. */
public class GravitinoDorisCatalogSpark35 extends GravitinoJdbcCatalogSpark35 {
  private Map<String, String> nativeOptions = Collections.emptyMap();

  @Override
  protected TableCatalog createAndInitSparkCatalog(
      String name, CaseInsensitiveStringMap options, Map<String, String> properties) {
    nativeOptions = DorisPropertiesConverter35.nativeOptions(properties);
    if (!nativeOptions.isEmpty()) {
      DorisPropertiesConverter35.validateNativeReadOptions(options);
    }
    return initializeJdbcTableCatalog(
        name, options, connectionOptions(gravitinoCatalog(), options, properties, nativeOptions));
  }

  @Override
  protected Map<String, String> jdbcOptions(
      Catalog catalog, CaseInsensitiveStringMap options, Map<String, String> properties) {
    Map<String, String> current = DorisPropertiesConverter35.nativeOptions(properties);
    if (!nativeOptions.isEmpty() && !nativeOptions.equals(current)) {
      throw new IllegalStateException(
          "Doris native catalog settings changed. Restart the Spark session before reading");
    }
    return connectionOptions(catalog, options, properties, current);
  }

  private static Map<String, String> connectionOptions(
      Catalog catalog,
      CaseInsensitiveStringMap options,
      Map<String, String> properties,
      Map<String, String> nativeSettings) {
    Map<String, String> all =
        DorisPropertiesConverter35.getInstance()
            .toSparkCatalogProperties(options, properties, !nativeSettings.isEmpty());
    JdbcCredential credential = requiredJdbcCredential(catalog);
    requireProperty(all, "url");
    requireProperty(all, "driver");
    all.put("user", credential.jdbcUser());
    all.put("password", credential.jdbcPassword());

    return all;
  }

  @Override
  @SuppressWarnings("deprecation")
  protected org.apache.spark.sql.connector.catalog.Table createSparkTable(
      Identifier identifier,
      org.apache.gravitino.rel.Table gravitinoTable,
      org.apache.spark.sql.connector.catalog.Table sparkTable,
      TableCatalog sparkCatalog,
      PropertiesConverter propertiesConverter,
      SparkTransformConverter sparkTransformConverter,
      SparkTypeConverter sparkTypeConverter) {
    if (!(sparkTable instanceof JDBCTable)) {
      throw new IllegalStateException("Unexpected Spark JDBC table implementation");
    }
    DorisPhysicalSchemaValidator35.validate(
        identifier,
        gravitinoTable,
        sparkTable.schema(),
        ((JDBCTable) sparkTable).jdbcOptions(),
        sparkTypeConverter);
    SparkJdbcTable jdbcTable =
        (SparkJdbcTable)
            super.createSparkTable(
                identifier,
                gravitinoTable,
                sparkTable,
                sparkCatalog,
                propertiesConverter,
                sparkTransformConverter,
                sparkTypeConverter);
    if (nativeOptions.isEmpty()
        || !supportsNativeIdentifier(identifier)
        || Arrays.stream(gravitinoTable.columns())
            .anyMatch(column -> DorisPhysicalSchemaValidator35.isJson(column.dataType()))) {
      return new DorisReadOnlyTable35(jdbcTable);
    }
    Map<String, String> options = nativeOptions;
    JdbcCredential credential = requiredJdbcCredential(gravitinoCatalog());
    return new DorisReadOnlyTable35(
        jdbcTable,
        jdbcBuilder ->
            createNativeScan(jdbcBuilder, identifier, jdbcTable.schema(), options, credential));
  }

  private static boolean supportsNativeIdentifier(Identifier identifier) {
    return identifier.namespace().length == 1
        && !identifier.namespace()[0].contains(".")
        && !identifier.name().contains(".")
        && !identifier.namespace()[0].contains("`")
        && !identifier.name().contains("`");
  }

  private static ScanBuilder createNativeScan(
      ScanBuilder jdbcBuilder,
      Identifier identifier,
      StructType schema,
      Map<String, String> options,
      JdbcCredential credential) {
    if (!scala.util.Properties$.MODULE$.versionNumberString().startsWith("2.12.")) {
      throw new IllegalStateException("Doris native reads require Scala 2.12");
    }
    try {
      return DorisNativeTableFactory35.create(jdbcBuilder, identifier, schema, options, credential);
    } catch (LinkageError e) {
      throw new IllegalStateException(
          "Doris native reads require the Spark 3.5 Doris connector on the classpath");
    }
  }

  @Override
  protected PropertiesConverter getPropertiesConverter() {
    return DorisPropertiesConverter35.getInstance();
  }

  /** Loads the physical JDBC schema with redacted failure diagnostics. */
  @Override
  protected org.apache.spark.sql.connector.catalog.Table loadJdbcTable(Identifier ident) {
    try {
      return sparkCatalog.loadTable(ident);
    } catch (Exception e) {
      throw DorisPhysicalSchemaValidator35.physicalAccessFailure(
          ident, "Spark JDBC schema load", e);
    }
  }

  /** Rejects Spark's write-aware load path for this read-only catalog. */
  @Override
  public org.apache.spark.sql.connector.catalog.Table loadTable(
      Identifier ident, Set<TableWritePrivilege> writePrivileges) throws NoSuchTableException {
    throw new UnsupportedOperationException("Apache Doris Spark support is read-only");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public org.apache.spark.sql.connector.catalog.Table createTable(
      Identifier ident, StructType schema, Transform[] transforms, Map<String, String> properties) {
    throw unsupportedDdl("create table");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public org.apache.spark.sql.connector.catalog.Table alterTable(
      Identifier ident, TableChange... changes) {
    throw unsupportedDdl("alter table");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public boolean dropTable(Identifier ident) {
    throw unsupportedDdl("drop table");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public boolean purgeTable(Identifier ident) {
    throw unsupportedDdl("purge table");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public void renameTable(Identifier oldIdent, Identifier newIdent) {
    throw unsupportedDdl("rename table");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata) {
    throw unsupportedDdl("create namespace");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes) {
    throw unsupportedDdl("alter namespace");
  }

  /** Rejects Spark catalog DDL in the specialized read-only path. */
  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade) {
    throw unsupportedDdl("drop namespace");
  }

  @VisibleForTesting
  static JdbcCredential requiredJdbcCredential(Catalog catalog) {
    Credential[] credentials = catalog.supportsCredentials().getCredentials();
    for (Credential credential : credentials) {
      if (credential instanceof JdbcCredential) {
        return (JdbcCredential) credential;
      }
    }
    throw new IllegalArgumentException("A vended JDBC credential is required for Doris reads");
  }

  private static String requireProperty(Map<String, String> properties, String key) {
    String value = properties.get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new IllegalArgumentException("Doris catalog property is missing: " + key);
    }
    return value;
  }

  private static UnsupportedOperationException unsupportedDdl(String operation) {
    return new UnsupportedOperationException(
        "The governed Doris read-only catalog does not support Spark catalog DDL: " + operation);
  }
}
