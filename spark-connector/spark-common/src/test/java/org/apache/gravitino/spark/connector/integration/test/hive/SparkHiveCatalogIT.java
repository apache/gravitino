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
package org.apache.gravitino.spark.connector.integration.test.hive;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.hive.HivePropertiesConstants;
import org.apache.gravitino.spark.connector.integration.test.SparkCommonIT;
import org.apache.gravitino.spark.connector.integration.test.util.SparkTableInfo;
import org.apache.gravitino.spark.connector.integration.test.util.SparkTableInfo.SparkColumnInfo;
import org.apache.gravitino.spark.connector.integration.test.util.SparkTableInfoChecker;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.PartitionsAlreadyExistException;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.datasources.FilePartition;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.Container;
import scala.collection.JavaConverters;

@Tag("gravitino-docker-test")
public abstract class SparkHiveCatalogIT extends SparkCommonIT {

  @Override
  protected String getCatalogName() {
    return "hive";
  }

  @Override
  protected String getProvider() {
    return "hive";
  }

  @Override
  protected Map<String, String> getCatalogConfigs() {
    Map<String, String> catalogProperties = Maps.newHashMap();
    catalogProperties.put(GravitinoSparkConfig.GRAVITINO_HIVE_METASTORE_URI, hiveMetastoreUri);
    return catalogProperties;
  }

  @Override
  protected boolean supportsSparkSQLClusteredBy() {
    return true;
  }

  @Override
  protected boolean supportsPartition() {
    return true;
  }

  @Override
  protected boolean supportsDelete() {
    return false;
  }

  @Override
  protected boolean supportsSchemaEvolution() {
    return false;
  }

  @Override
  protected boolean supportsReplaceColumns() {
    return true;
  }

  @Override
  protected boolean supportsSchemaAndTableProperties() {
    return true;
  }

  @Override
  protected boolean supportsComplexType() {
    return true;
  }

  /** The Hive catalog reports the metastore's rejection of the rename as an invalid argument. */
  @Override
  protected Class<? extends Exception> renameToExistingTableException() {
    return IllegalArgumentException.class;
  }

  @Override
  protected boolean supportsUpdateColumnPosition() {
    return true;
  }

  @Test
  void testCreateHiveFormatPartitionTable() {
    String tableName = "hive_partition_table";

    dropTableIfExists(tableName);
    String createTableSQL = getCreateSimpleTableString(tableName);
    createTableSQL = createTableSQL + "PARTITIONED BY (age_p1 INT, age_p2 STRING)";
    sql(createTableSQL);

    List<SparkColumnInfo> columns = new ArrayList<>(getSimpleTableColumn());
    columns.add(SparkColumnInfo.of("age_p1", DataTypes.IntegerType));
    columns.add(SparkColumnInfo.of("age_p2", DataTypes.StringType));

    SparkTableInfo tableInfo = getTableInfo(tableName);
    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withColumns(columns)
            .withIdentifyPartition(Arrays.asList("age_p1", "age_p2"));
    checker.check(tableInfo);
    // write to static partition
    checkTableReadWrite(tableInfo);
    checkPartitionDirExists(tableInfo);
  }

  @Test
  void testManagePartitionTable() {
    String tableName = "hive_partition_ops_table";

    dropTableIfExists(tableName);
    String createTableSQL = getCreateSimpleTableString(tableName);
    createTableSQL = createTableSQL + "PARTITIONED BY (age_p1 INT, age_p2 STRING)";
    sql(createTableSQL);

    List<Object[]> partitionInfo = getTablePartitions(tableName);
    Assertions.assertEquals(0, partitionInfo.size());

    sql("ALTER TABLE  " + tableName + " ADD PARTITION (age_p1=20, age_p2='twenty')");
    sql("ALTER TABLE  " + tableName + " ADD PARTITION (age_p1=21, age_p2='twenty one')");
    partitionInfo = getTablePartitions(tableName);
    Assertions.assertEquals(2, partitionInfo.size());
    Assertions.assertEquals("age_p1=20/age_p2=twenty", partitionInfo.get(0)[0]);
    Assertions.assertEquals("age_p1=21/age_p2=twenty one", partitionInfo.get(1)[0]);

    sql("ALTER TABLE  " + tableName + " DROP PARTITION (age_p1=20, age_p2='twenty')");
    partitionInfo = getTablePartitions(tableName);
    Assertions.assertEquals(1, partitionInfo.size());
    Assertions.assertEquals("age_p1=21/age_p2=twenty one", partitionInfo.get(0)[0]);

    sql(
        "ALTER TABLE  "
            + tableName
            + " ADD PARTITION (age_p1=22, age_p2='twenty two') "
            + "LOCATION '/user/hive/warehouse/hive_partition_ops_table/age_p1=22/age_p2=twentytwo' ");
    partitionInfo = getTablePartitions(tableName);
    Assertions.assertEquals(2, partitionInfo.size());
    Assertions.assertEquals("age_p1=21/age_p2=twenty one", partitionInfo.get(0)[0]);
    Assertions.assertEquals("age_p1=22/age_p2=twenty two", partitionInfo.get(1)[0]);

    partitionInfo = sql("SHOW PARTITIONS " + tableName + " PARTITION (age_p1=21)");
    Assertions.assertEquals(1, partitionInfo.size());
    Assertions.assertEquals("age_p1=21/age_p2=twenty one", partitionInfo.get(0)[0]);

    // test exactly match
    partitionInfo = sql("SHOW PARTITIONS " + tableName + " PARTITION (age_p1=2)");
    Assertions.assertEquals(0, partitionInfo.size());

    // A partial spec on the second partition column.
    partitionInfo = sql("SHOW PARTITIONS " + tableName + " PARTITION (age_p2='twenty two')");
    Assertions.assertEquals(1, partitionInfo.size());
    Assertions.assertEquals("age_p1=22/age_p2=twenty two", partitionInfo.get(0)[0]);

    String nullPartitionTableName = "hive_null_partition_ops_table";
    dropTableIfExists(nullPartitionTableName);
    sql(
        "CREATE TABLE "
            + nullPartitionTableName
            + " (id INT, name STRING) PARTITIONED BY (dt INT) STORED AS PARQUET");
    sql("INSERT INTO " + nullPartitionTableName + " (id, name, dt) SELECT 1, 'test', null");
    List<Object[]> nullPartitionInfo = getTablePartitions(nullPartitionTableName);
    Assertions.assertEquals(1, nullPartitionInfo.size());
    Assertions.assertTrue(String.valueOf(nullPartitionInfo.get(0)[0]).startsWith("dt="));

    // The null partition written by the INSERT can be dropped, and re-added through the connector.
    sql("ALTER TABLE " + nullPartitionTableName + " DROP PARTITION (dt = null)");
    Assertions.assertEquals(0, getTablePartitions(nullPartitionTableName).size());
    sql("ALTER TABLE " + nullPartitionTableName + " ADD PARTITION (dt = null)");
    Assertions.assertEquals(1, getTablePartitions(nullPartitionTableName).size());
    sql("ALTER TABLE " + nullPartitionTableName + " DROP PARTITION (dt = null)");
    Assertions.assertEquals(0, getTablePartitions(nullPartitionTableName).size());

    // Adding a partition that already exists must surface Spark's PARTITIONS_ALREADY_EXIST. Assert
    // the type rather than the message: the connector builds the exception from (table, ident,
    // schema), the only constructor Spark 3.5 and 4.x share, so the wording is Spark's own.
    Assertions.assertThrows(
        PartitionsAlreadyExistException.class,
        () -> sql("ALTER TABLE  " + tableName + " ADD PARTITION (age_p1=21, age_p2='twenty one')"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testWriteHiveDynamicPartition(boolean isInsertOverWrite) {
    String tableName = "hive_dynamic_partition_table";

    dropTableIfExists(tableName);
    String createTableSQL = getCreateSimpleTableString(tableName);
    createTableSQL = createTableSQL + "PARTITIONED BY (age_p1 INT, age_p2 STRING)";
    sql(createTableSQL);

    SparkTableInfo tableInfo = getTableInfo(tableName);

    // write data to dynamic partition
    String insertData =
        String.format(
            "INSERT %s %s PARTITION(age_p1=1, age_p2) values(1,'a',3,'b');",
            isInsertOverWrite ? "OVERWRITE" : "INTO", tableName);
    sql(insertData);
    List<String> queryResult = getTableData(tableName);
    Assertions.assertTrue(queryResult.size() == 1);
    Assertions.assertEquals("1,a,3,1,b", queryResult.get(0));
    String location = tableInfo.getTableLocation();
    String partitionExpression = "age_p1=1/age_p2=b";
    Path partitionPath = new Path(location, partitionExpression);
    checkDirExists(partitionPath);
  }

  @Test
  void testInsertHiveFormatPartitionTableAsSelect() {
    String tableName = "insert_hive_partition_table";
    String newTableName = "new_" + tableName;

    // create source table
    dropTableIfExists(tableName);
    createSimpleTable(tableName);
    SparkTableInfo tableInfo = getTableInfo(tableName);
    checkTableReadWrite(tableInfo);

    // insert into partition ((name = %s, age = %s) select xx
    dropTableIfExists(newTableName);
    String createTableSql =
        String.format(
            "CREATE TABLE %s (id INT) PARTITIONED BY (name STRING, age INT)", newTableName);
    sql(createTableSql);
    String insertPartitionSql =
        String.format(
            "INSERT OVERWRITE TABLE %s PARTITION (name = %s, age = %s) SELECT id FROM %s",
            newTableName,
            typeConstant.get(DataTypes.StringType),
            typeConstant.get(DataTypes.IntegerType),
            tableName);
    sql(insertPartitionSql);

    SparkTableInfo newTableInfo = getTableInfo(newTableName);
    checkPartitionDirExists(newTableInfo);
    String expectedData = getExpectedTableData(newTableInfo);
    List<String> tableData = getTableData(newTableName);
    Assertions.assertTrue(tableData.size() == 1);
    Assertions.assertEquals(expectedData, tableData.get(0));

    // insert into partition ((name = %s, age) select xx
    dropTableIfExists(newTableName);
    sql(createTableSql);
    insertPartitionSql =
        String.format(
            "INSERT OVERWRITE TABLE %s PARTITION (name = %s, age) SELECT id, age FROM %s",
            newTableName, typeConstant.get(DataTypes.StringType), tableName);
    sql(insertPartitionSql);

    newTableInfo = getTableInfo(newTableName);
    checkPartitionDirExists(newTableInfo);
    tableData = getTableData(newTableName);
    Assertions.assertTrue(tableData.size() == 1);
    Assertions.assertEquals(expectedData, tableData.get(0));

    // insert into partition ((name,  age) select xx
    dropTableIfExists(newTableName);
    sql(createTableSql);
    insertPartitionSql =
        String.format(
            "INSERT OVERWRITE TABLE %s PARTITION (name , age) SELECT * FROM %s",
            newTableName, tableName);
    sql(insertPartitionSql);

    newTableInfo = getTableInfo(newTableName);
    checkPartitionDirExists(newTableInfo);
    tableData = getTableData(newTableName);
    Assertions.assertTrue(tableData.size() == 1);
    Assertions.assertEquals(expectedData, tableData.get(0));
  }

  @Test
  void testHiveDefaultFormat() {
    String tableName = "hive_default_format_table";
    dropTableIfExists(tableName);
    createSimpleTable(tableName);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.TEXT_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.IGNORE_KEY_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.LAZY_SIMPLE_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);
  }

  @Test
  void testHiveFormatWithStoredAs() {
    String tableName = "test_hive_format_stored_as_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName);
    createTableSql += "STORED AS PARQUET";
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.PARQUET_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);
    checkParquetFile(tableInfo);
  }

  @Test
  void testHiveFormatWithExternalTable() {
    String tableName = "test_hive_format_with_external_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName, true);
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(HivePropertiesConstants.SPARK_HIVE_EXTERNAL, "true"));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);

    dropTableIfExists(tableName);
    Path tableLocation = new Path(tableInfo.getTableLocation());
    checkDataFileExists(tableLocation);
  }

  @Test
  void testHiveFormatWithLocationTable() {
    String tableName = "test_hive_format_with_location_table";

    String location = hdfs.getUri() + "/user/hive/external_db";
    Boolean[] isExternals = {Boolean.TRUE, Boolean.FALSE};

    Arrays.stream(isExternals)
        .forEach(
            isExternal -> {
              dropTableIfExists(tableName);
              deleteDirIfExists(location);
              String createTableSql = getCreateSimpleTableString(tableName, isExternal);
              createTableSql = createTableSql + "LOCATION '" + location + "'";
              sql(createTableSql);

              SparkTableInfo tableInfo = getTableInfo(tableName);
              checkTableReadWrite(tableInfo);
              Assertions.assertEquals(location, tableInfo.getTableLocation());
            });
  }

  @Test
  void testHiveFormatWithUsingHive() {
    String tableName = "test_hive_format_using_hive_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName);
    createTableSql += "USING HIVE";
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.TEXT_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.IGNORE_KEY_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.LAZY_SIMPLE_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);
  }

  @Test
  void testHiveFormatWithUsing() {
    String tableName = "test_hive_format_using_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName);
    createTableSql += "USING PARQUET";
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.PARQUET_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);
    checkParquetFile(tableInfo);
  }

  @Test
  void testHivePropertiesWithSerdeRowFormat() {
    String tableName = "test_hive_row_serde_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName);
    createTableSql =
        String.format(
            "%s ROW FORMAT SERDE '%s' WITH SERDEPROPERTIES ('serialization.format'='@', 'field.delim' = ',') STORED AS INPUTFORMAT '%s' OUTPUTFORMAT '%s'",
            createTableSql,
            HivePropertiesConstants.PARQUET_SERDE_CLASS,
            HivePropertiesConstants.PARQUET_INPUT_FORMAT_CLASS,
            HivePropertiesConstants.PARQUET_OUTPUT_FORMAT_CLASS);
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    TableCatalog.OPTION_PREFIX + "serialization.format",
                    "@",
                    TableCatalog.OPTION_PREFIX + "field.delim",
                    ",",
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.PARQUET_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.PARQUET_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);
    checkParquetFile(tableInfo);
  }

  /*
  | DELIMITED [ FIELDS TERMINATED BY fields_terminated_char [ ESCAPED BY escaped_char ] ]
      [ COLLECTION ITEMS TERMINATED BY collection_items_terminated_char ]
      [ MAP KEYS TERMINATED BY map_key_terminated_char ]
      [ LINES TERMINATED BY row_terminated_char ]
      [ NULL DEFINED AS null_char ]
   */
  @Test
  void testHivePropertiesWithDelimitedRowFormat() {
    String tableName = "test_hive_row_format_table";
    dropTableIfExists(tableName);
    String createTableSql = getCreateSimpleTableString(tableName);
    createTableSql +=
        "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ESCAPED BY ';' "
            + "COLLECTION ITEMS TERMINATED BY '@' "
            + "MAP KEYS TERMINATED BY ':' "
            + "NULL DEFINED AS 'n' "
            + "STORED AS TEXTFILE";
    sql(createTableSql);
    SparkTableInfo tableInfo = getTableInfo(tableName);

    SparkTableInfoChecker checker =
        SparkTableInfoChecker.create()
            .withName(tableName)
            .withTableProperties(
                ImmutableMap.of(
                    TableCatalog.OPTION_PREFIX + "field.delim",
                    ",",
                    TableCatalog.OPTION_PREFIX + "escape.delim",
                    ";",
                    TableCatalog.OPTION_PREFIX + "mapkey.delim",
                    ":",
                    TableCatalog.OPTION_PREFIX + "serialization.format",
                    ",",
                    TableCatalog.OPTION_PREFIX + "colelction.delim",
                    "@",
                    HivePropertiesConstants.SPARK_HIVE_INPUT_FORMAT,
                    HivePropertiesConstants.TEXT_INPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_OUTPUT_FORMAT,
                    HivePropertiesConstants.IGNORE_KEY_OUTPUT_FORMAT_CLASS,
                    HivePropertiesConstants.SPARK_HIVE_SERDE_LIB,
                    HivePropertiesConstants.LAZY_SIMPLE_SERDE_CLASS));
    checker.check(tableInfo);
    checkTableReadWrite(tableInfo);

    // check it's a text file and field.delim take effects
    List<Object[]> rows =
        rowsToJava(
            getSparkSession()
                .read()
                .option("delimiter", ",")
                .csv(tableInfo.getTableLocation())
                .collectAsList());
    Assertions.assertTrue(rows.size() == 1);
    Object[] row = rows.get(0);
    Assertions.assertEquals(3, row.length);
    Assertions.assertEquals("2", row[0]);
    Assertions.assertEquals("gravitino_it_test", (String) row[1]);
    Assertions.assertEquals("2", row[2]);
  }

  @Test
  void testCreateTableWithTimestamp() {
    String databaseName = suiteDatabaseName("test_db_with_timestamp");
    String tableName = "test_table_with_timestamp";
    createDatabaseIfNotExists(databaseName, getProvider());
    sql(String.format("USE %s", databaseName));
    sql(String.format("CREATE TABLE %s (id int, ts timestamp)", tableName));
    sql(String.format("describe extended %s", tableName));

    SparkTableInfo tableInfo = getTableInfo(tableName);
    List<SparkColumnInfo> expectedSparkInfo =
        Arrays.asList(
            SparkColumnInfo.of("id", DataTypes.IntegerType),
            SparkColumnInfo.of("ts", DataTypes.TimestampType));
    checkTableColumns(tableName, expectedSparkInfo, tableInfo);
  }

  @Test
  void testCreateViewViaSql() {
    String tableName = "cv_base_table";
    String viewName = "cv_test_view";
    String schemaName = getDefaultDatabase();
    dropTableIfExists(tableName);
    createSimpleTable(tableName);
    try {
      // CREATE VIEW via SQL is not supported for V2 named catalogs. Spark's
      // ResolveSessionCatalog unconditionally throws for any non-session catalog
      // (see the "case CreateView(ResolvedIdentifier(catalog, _), ...)" branch), regardless of
      // whether the catalog implements ViewCatalog. Views must be created through the
      // Gravitino API (ViewCatalog.createView) and are readable via SELECT.
      AnalysisException ex =
          Assertions.assertThrows(
              AnalysisException.class,
              () ->
                  sql(
                      String.format(
                          "CREATE VIEW %s.%s.%s AS SELECT * FROM %s.%s.%s",
                          getCatalogName(),
                          schemaName,
                          viewName,
                          getCatalogName(),
                          schemaName,
                          tableName)));
      Assertions.assertTrue(
          ex.getMessage().contains("does not support views"),
          "Expected error about view support, got: " + ex.getMessage());
    } finally {
      dropTableIfExists(tableName);
    }
  }

  @Test
  void testSelectHiveView() {
    String tableName = "view_base_table";
    String viewName = "test_hive_view";
    String schemaName = getDefaultDatabase();

    dropTableIfExists(tableName);
    createSimpleTable(tableName);
    sql(String.format("INSERT INTO %s VALUES (1, '1', 1),(2, '2', 2),(3, '3', 3)", tableName));

    ViewCatalog viewCatalog = getGravitinoCatalog().asViewCatalog();
    NameIdentifier viewIdent = NameIdentifier.of(schemaName, viewName);
    if (viewCatalog.viewExists(viewIdent)) {
      viewCatalog.dropView(viewIdent);
    }

    SQLRepresentation sparkRep =
        SQLRepresentation.builder()
            .withDialect("spark")
            .withSql(
                String.format("SELECT * FROM %s.%s.%s", getCatalogName(), schemaName, tableName))
            .build();
    viewCatalog.createView(
        viewIdent,
        "test view",
        new Column[] {
          Column.of("id", Types.IntegerType.get(), null),
          Column.of("name", Types.StringType.get(), null),
          Column.of("age", Types.IntegerType.get(), null)
        },
        new SQLRepresentation[] {sparkRep},
        null,
        null,
        ImmutableMap.of("spark.sql.create.version", getSparkSession().version()));

    try {
      List<String> data =
          getQueryData(
              String.format("SELECT * FROM %s.%s.%s", getCatalogName(), schemaName, viewName));
      data.sort(Comparator.naturalOrder());
      Assertions.assertEquals(3, data.size());
      Assertions.assertEquals("1,1,1", data.get(0));
      Assertions.assertEquals("2,2,2", data.get(1));
      Assertions.assertEquals("3,3,3", data.get(2));
    } finally {
      viewCatalog.dropView(viewIdent);
      dropTableIfExists(tableName);
    }
  }

  @Test
  void testSelectViewWithUnqualifiedSqlResolvesInViewNamespace() {
    String tableName = "view_base_table_unq";
    String schemaName = getDefaultDatabase();
    String otherDb = suiteDatabaseName("db_view_unq_other");
    String ownView = "test_hive_view_unq_own";
    String recordedView = "test_hive_view_unq_recorded";

    // The real table is in the default database; a same-named table in otherDb holds other rows.
    dropTableIfExists(tableName);
    createSimpleTable(tableName);
    sql(String.format("INSERT INTO %s VALUES (1, '1', 1)", tableName));
    createDatabaseIfNotExists(otherDb, getProvider());
    String shadowTable = String.join(".", otherDb, tableName);
    dropTableIfExists(shadowTable);
    createSimpleTable(shadowTable);
    sql(String.format("INSERT INTO %s VALUES (9, 'shadow', 9)", shadowTable));

    ViewCatalog viewCatalog = getGravitinoCatalog().asViewCatalog();
    NameIdentifier ownIdent = NameIdentifier.of(schemaName, ownView);
    NameIdentifier recordedIdent = NameIdentifier.of(otherDb, recordedView);
    // No recorded namespace: the SQL resolves in the view's own database. The CTE and the
    // subquery check that their table names are qualified too.
    createUnqualifiedView(
        viewCatalog,
        ownIdent,
        String.format(
            "WITH x AS (SELECT * FROM %1$s) SELECT * FROM x WHERE id IN (SELECT id FROM %1$s)",
            tableName),
        ImmutableMap.of());
    // Like a Spark view created by "USE default_db; CREATE VIEW otherDb.v AS SELECT * FROM t".
    createUnqualifiedView(
        viewCatalog,
        recordedIdent,
        String.format("SELECT * FROM %s", tableName),
        ImmutableMap.of(
            "view.catalogAndNamespace.numParts", "2",
            "view.catalogAndNamespace.part.0", "spark_catalog",
            "view.catalogAndNamespace.part.1", schemaName));
    // A view created by Hive itself, whose expanded text qualifies the table with default_db.
    String hiveView = "test_hive_view_unq_hive";
    NameIdentifier hiveIdent = NameIdentifier.of(otherDb, hiveView);
    Container.ExecResult created =
        ContainerSuite.getInstance()
            .getHiveContainer()
            .executeInContainer(
                "hive",
                "-e",
                String.format(
                    "USE %s; CREATE VIEW %s.%s AS SELECT * FROM %s",
                    schemaName, otherDb, hiveView, tableName));
    Assertions.assertEquals(0, created.getExitCode(), created.getStderr());

    try {
      // The session is in another catalog, so unqualified names in the session resolve elsewhere.
      sql("USE spark_catalog.default");
      for (NameIdentifier view : new NameIdentifier[] {ownIdent, recordedIdent, hiveIdent}) {
        List<String> data =
            getQueryData(
                String.format(
                    "SELECT * FROM %s.%s.%s",
                    getCatalogName(), view.namespace().level(0), view.name()));
        Assertions.assertEquals(Arrays.asList("1,1,1"), data, view.toString());
      }
      Assertions.assertEquals("spark_catalog", getSparkSession().catalog().currentCatalog());
    } finally {
      sql("USE " + String.join(".", getCatalogName(), getDefaultDatabase()));
      viewCatalog.dropView(ownIdent);
      viewCatalog.dropView(recordedIdent);
      viewCatalog.dropView(hiveIdent);
      dropTableIfExists(shadowTable);
      dropDatabaseIfExists(otherDb);
      dropTableIfExists(tableName);
    }
  }

  private void createUnqualifiedView(
      ViewCatalog viewCatalog,
      NameIdentifier viewIdent,
      String viewSql,
      Map<String, String> extraProperties) {
    if (viewCatalog.viewExists(viewIdent)) {
      viewCatalog.dropView(viewIdent);
    }
    SQLRepresentation sparkRep =
        SQLRepresentation.builder().withDialect("spark").withSql(viewSql).build();
    Map<String, String> properties = new HashMap<>(extraProperties);
    properties.put("spark.sql.create.version", getSparkSession().version());
    viewCatalog.createView(
        viewIdent,
        "unqualified view",
        new Column[] {
          Column.of("id", Types.IntegerType.get(), null),
          Column.of("name", Types.StringType.get(), null),
          Column.of("age", Types.IntegerType.get(), null)
        },
        new SQLRepresentation[] {sparkRep},
        null,
        null,
        properties);
  }

  @Test
  void testTableExistsForView() {
    String viewName = "test_view_exists";
    String schemaName = getDefaultDatabase();

    ViewCatalog viewCatalog = getGravitinoCatalog().asViewCatalog();
    NameIdentifier viewIdent = NameIdentifier.of(schemaName, viewName);
    if (viewCatalog.viewExists(viewIdent)) {
      viewCatalog.dropView(viewIdent);
    }

    SQLRepresentation sparkRep =
        SQLRepresentation.builder().withDialect("spark").withSql("SELECT 1 AS id").build();
    viewCatalog.createView(
        viewIdent,
        null,
        new Column[] {Column.of("id", Types.IntegerType.get(), null)},
        new SQLRepresentation[] {sparkRep},
        null,
        null,
        ImmutableMap.of("spark.sql.create.version", getSparkSession().version()));

    try {
      Assertions.assertDoesNotThrow(
          () ->
              sql(
                  String.format(
                      "DESCRIBE TABLE %s.%s.%s", getCatalogName(), schemaName, viewName)));
    } finally {
      viewCatalog.dropView(viewIdent);
    }
  }

  @Test
  void testShowTablesExcludesViews() {
    String tableName = "show_tables_base_table";
    String viewName = "show_tables_view";
    String schemaName = getDefaultDatabase();

    dropTableIfExists(tableName);
    createSimpleTable(tableName);

    ViewCatalog viewCatalog = getGravitinoCatalog().asViewCatalog();
    NameIdentifier viewIdent = NameIdentifier.of(schemaName, viewName);
    if (viewCatalog.viewExists(viewIdent)) {
      viewCatalog.dropView(viewIdent);
    }

    SQLRepresentation sparkRep =
        SQLRepresentation.builder()
            .withDialect("spark")
            .withSql(
                String.format("SELECT * FROM %s.%s.%s", getCatalogName(), schemaName, tableName))
            .build();
    viewCatalog.createView(
        viewIdent,
        null,
        new Column[0],
        new SQLRepresentation[] {sparkRep},
        null,
        null,
        ImmutableMap.of("spark.sql.create.version", getSparkSession().version()));

    try {
      Set<String> tableNames = listTableNames(schemaName);
      Assertions.assertTrue(tableNames.contains(tableName));
      Assertions.assertFalse(tableNames.contains(viewName));
    } finally {
      viewCatalog.dropView(viewIdent);
      dropTableIfExists(tableName);
    }
  }

  @ParameterizedTest
  @CsvSource({
    "TEXTFILE, true, HiveScan",
    "PARQUET, true, KyuubiParquetScan",
    "ORC, true, KyuubiOrcScan",
    "PARQUET, false, HiveScan",
    "ORC, false, HiveScan"
  })
  void testDynamicPartitionPruning(String format, boolean useDefaultReader, String expectedScan) {
    String suffix = format.toLowerCase(Locale.ROOT) + (useDefaultReader ? "" : "_serde");
    String factTable = "dpp_fact_" + suffix;
    String dimTable = "dpp_dim_" + suffix;
    String conversionConf =
        "spark.sql.kyuubi.hive.connector.read.convertMetastore"
            + (format.equals("PARQUET") ? "Parquet" : "Orc");

    dropTableIfExists(factTable);
    dropTableIfExists(dimTable);
    try {
      if (!useDefaultReader) {
        getSparkSession().conf().set(conversionConf, "false");
      }
      sql(
          String.format(
              "CREATE TABLE %s (id INT, amount INT) PARTITIONED BY (dt STRING) STORED AS %s",
              factTable, format));
      sql(String.format("CREATE TABLE %s (dt STRING, flag STRING) STORED AS %s", dimTable, format));
      sql(
          String.format(
              "INSERT INTO %s VALUES (1, 10, '2026-01-01'), (2, 20, '2026-01-02'), "
                  + "(3, 30, '2026-01-03')",
              factTable));
      sql(
          String.format(
              "INSERT INTO %s VALUES ('2026-01-01', 'n'), ('2026-01-02', 'y'), "
                  + "('2026-01-03', 'n')",
              dimTable));

      Dataset<Row> df =
          getSparkSession()
              .sql(
                  String.format(
                      "SELECT f.id, f.amount FROM %s f JOIN %s d ON f.dt = d.dt WHERE d.flag = 'y'",
                      factTable, dimTable));
      List<Row> rows = df.collectAsList();
      Assertions.assertEquals(1, rows.size());
      Assertions.assertEquals(2, rows.get(0).getInt(0));
      Assertions.assertEquals(20, rows.get(0).getInt(1));

      String plan = df.queryExecution().executedPlan().toString();
      Assertions.assertTrue(
          plan.toLowerCase(Locale.ROOT).contains("dynamicpruningexpression"),
          "Expected dynamic partition pruning in plan:\n" + plan);

      // Spark pushes the runtime filters into the scan before planning input partitions, so
      // re-planning the executed scan returns only the files of the pruned partitions.
      BatchScanExec factScan = findBatchScan(df.queryExecution().executedPlan(), factTable);
      Assertions.assertNotNull(factScan, "No BatchScanExec for " + factTable + " in:\n" + plan);
      Assertions.assertEquals(expectedScan, factScan.scan().getClass().getSimpleName());
      Set<String> scannedPartitions = new HashSet<>();
      for (InputPartition partition : factScan.scan().toBatch().planInputPartitions()) {
        for (PartitionedFile file : ((FilePartition) partition).files()) {
          scannedPartitions.add(file.partitionValues().getUTF8String(0).toString());
        }
      }
      Assertions.assertEquals(ImmutableSet.of("2026-01-02"), scannedPartitions);
    } finally {
      if (!useDefaultReader) {
        getSparkSession().conf().unset(conversionConf);
      }
      dropTableIfExists(factTable);
      dropTableIfExists(dimTable);
    }
  }

  // Walks through adaptive wrappers and query stages, which are leaf nodes in the final plan.
  @SuppressWarnings("deprecation")
  private BatchScanExec findBatchScan(SparkPlan plan, String tableName) {
    if (plan instanceof AdaptiveSparkPlanExec) {
      return findBatchScan(((AdaptiveSparkPlanExec) plan).executedPlan(), tableName);
    }
    if (plan instanceof QueryStageExec) {
      return findBatchScan(((QueryStageExec) plan).plan(), tableName);
    }
    if (plan instanceof BatchScanExec
        && ((BatchScanExec) plan).table().name().contains(tableName)) {
      return (BatchScanExec) plan;
    }
    for (SparkPlan child : JavaConverters.seqAsJavaList(plan.children())) {
      BatchScanExec scan = findBatchScan(child, tableName);
      if (scan != null) {
        return scan;
      }
    }
    return null;
  }
}
