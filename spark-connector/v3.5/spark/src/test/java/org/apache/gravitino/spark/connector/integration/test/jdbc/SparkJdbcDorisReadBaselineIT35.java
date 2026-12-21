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

package org.apache.gravitino.spark.connector.integration.test.jdbc;

import static org.apache.gravitino.spark.connector.jdbc.JdbcPropertiesConstants.GRAVITINO_JDBC_DRIVER;
import static org.apache.gravitino.spark.connector.jdbc.JdbcPropertiesConstants.GRAVITINO_JDBC_PASSWORD;
import static org.apache.gravitino.spark.connector.jdbc.JdbcPropertiesConstants.GRAVITINO_JDBC_URL;
import static org.apache.gravitino.spark.connector.jdbc.JdbcPropertiesConstants.GRAVITINO_JDBC_USER;
import static org.apache.spark.sql.functions.avg;

import com.google.common.collect.ImmutableMultiset;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.doris.spark.read.DorisScanV2;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.gravitino.integration.test.container.DorisContainer;
import org.apache.gravitino.integration.test.container.DorisImageName;
import org.apache.gravitino.spark.connector.GravitinoSparkConfig;
import org.apache.gravitino.spark.connector.integration.test.SparkEnvIT;
import org.apache.gravitino.spark.connector.jdbc.GravitinoJdbcCatalogSpark35;
import org.apache.gravitino.spark.connector.jdbc.doris.GravitinoDorisCatalogSpark35;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation;
import org.apache.spark.sql.execution.datasources.v2.V1ScanWrapper;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScan;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import scala.collection.Iterator;

/** Spark 3.5 integration tests for the governed Doris read baseline. */
@Tag("gravitino-docker-test")
@Tag("doris-multi-version")
public class SparkJdbcDorisReadBaselineIT35 extends SparkEnvIT {

  private static final String CATALOG_NAME = "jdbc_doris";
  private static final String DATABASE_NAME = "doris_spark_baseline_it";
  private static final String TABLE_NAME = "read_baseline";
  private static final String ORDINARY_TYPES_TABLE_NAME = "read_ordinary_types";
  private static final String PATTERN_MATCH_TABLE_NAME = "readxbaseline";
  private static final String OTHER_DATABASE_NAME = "doris_spark_baseline_other_it";
  private static final String JSON_TABLE_NAME = "read_json";
  private static final String UNSUPPORTED_TABLE_NAME = "unsupported_char";
  private static final String QUERY_TABLE_NAME = "query_read_contract";
  private static final String JDBC_DRIVER = "com.mysql.cj.jdbc.Driver";
  private static final DorisImageName DORIS_IMAGE = DorisImageName.VERSION_3_0;

  private static final String NATIVE_TABLE = "`select`";
  private static final String FE_NODES = "spark.bypass.doris.fenodes";
  private static final String UNAVAILABLE_FE = "unavailable.invalid:8030";
  private static final String READ_MODE =
      System.getenv().getOrDefault("GRAVITINO_TEST_DORIS_READ_MODE", "thrift");

  private String jdbcUrl;
  private String jdbcUser;
  private String jdbcPassword;

  @Override
  protected String getCatalogName() {
    return CATALOG_NAME;
  }

  @Override
  protected String getProvider() {
    return "jdbc-doris";
  }

  @Override
  protected Map<String, String> getCatalogConfigs() {
    Map<String, String> properties = new HashMap<>();
    properties.put(GRAVITINO_JDBC_URL, jdbcUrl);
    properties.put(GRAVITINO_JDBC_USER, jdbcUser);
    properties.put(GRAVITINO_JDBC_PASSWORD, jdbcPassword);
    properties.put(GRAVITINO_JDBC_DRIVER, JDBC_DRIVER);
    properties.put("credential-providers", JdbcCredential.JDBC_CREDENTIAL_TYPE);
    properties.put("spark.bypass.pushDownPredicate", "false");
    properties.put("spark.bypass.connectTimeout", "10000");
    return properties;
  }

  @Override
  protected boolean supportsFunction() {
    return false;
  }

  @Override
  protected void initCatalogEnv() throws Exception {
    ContainerSuite suite = ContainerSuite.getInstance();
    suite.startDorisContainer(DORIS_IMAGE);
    DorisContainer container = suite.getDorisContainer(DORIS_IMAGE);
    jdbcUser = DorisContainer.USER_NAME;
    jdbcPassword = DorisContainer.PASSWORD;
    jdbcUrl =
        String.format(
            "jdbc:mysql://%s:%d/", container.getContainerIpAddress(), container.getFeMysqlPort());
    executeJdbcSql(
        "CREATE DATABASE IF NOT EXISTS " + DATABASE_NAME,
        "DROP TABLE IF EXISTS " + dorisTable(TABLE_NAME),
        "CREATE TABLE "
            + dorisTable(TABLE_NAME)
            + " (id INT NOT NULL, name VARCHAR(64)) DISTRIBUTED BY HASH(id) BUCKETS 1",
        "DROP TABLE IF EXISTS " + dorisTable(JSON_TABLE_NAME),
        "CREATE TABLE "
            + dorisTable(JSON_TABLE_NAME)
            + " (id INT NOT NULL, payload JSON) DISTRIBUTED BY HASH(id) BUCKETS 1",
        "DROP TABLE IF EXISTS " + dorisTable(UNSUPPORTED_TABLE_NAME),
        "CREATE TABLE "
            + dorisTable(UNSUPPORTED_TABLE_NAME)
            + " (id INT NOT NULL, value CHAR(4)) DISTRIBUTED BY HASH(id) BUCKETS 1",
        "INSERT INTO " + dorisTable(TABLE_NAME) + " VALUES (1, 'one'), (2, 'two')");
  }

  @Override
  protected Map<String, String> getExtraSparkConfigs() {
    Map<String, String> configs = new HashMap<>();
    configs.put(GravitinoSparkConfig.GRAVITINO_ENABLE_DORIS_SUPPORT, "true");
    configs.put("spark.sql.catalog." + CATALOG_NAME + ".connectTimeout", "20000");
    if (Boolean.getBoolean("gravitino.test.doris.standalone")) {
      String master = System.getenv("GRAVITINO_TEST_SPARK_MASTER");
      Assertions.assertTrue(
          master != null && master.startsWith("spark://"), "Set GRAVITINO_TEST_SPARK_MASTER");
      configs.put("spark.master", master);
      configs.put("spark.jars", System.getenv("GRAVITINO_TEST_SPARK_JARS"));
      configs.put("spark.driver.host", System.getenv("GRAVITINO_TEST_SPARK_DRIVER_HOST"));
      configs.put("spark.executor.cores", "1");
      configs.put("spark.cores.max", "2");
    }
    return configs;
  }

  @Test
  void testCatalogClassName() {
    String className =
        getSparkSession().sessionState().conf().getConfString("spark.sql.catalog." + CATALOG_NAME);
    Assertions.assertEquals(GravitinoDorisCatalogSpark35.class.getName(), className);
  }

  @Test
  void testReadScalarTable() {
    List<Object[]> rows = sql("SELECT id, name FROM " + sparkTable(TABLE_NAME) + " ORDER BY id");

    Assertions.assertEquals(2, rows.size());
    Assertions.assertEquals(1, rows.get(0)[0]);
    Assertions.assertEquals("one", rows.get(0)[1]);
    Assertions.assertEquals(2, rows.get(1)[0]);
    Assertions.assertEquals("two", rows.get(1)[1]);
  }

  @Test
  void testReadJsonColumn() throws Exception {
    executeJdbcSql(
        "INSERT INTO "
            + dorisTable(JSON_TABLE_NAME)
            + " VALUES (1, '{\"key\":\"value\",\"nested\":{\"n\":1}}'),"
            + " (2, '[1,2]'), (3, '42'), (4, '\"text\"'), (5, 'null'), (6, NULL)");
    try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
        PreparedStatement statement =
            connection.prepareStatement(
                "INSERT INTO " + dorisTable(JSON_TABLE_NAME) + " VALUES (?, ?)")) {
      statement.setInt(1, 7);
      statement.setString(2, "{\"quote\":\"a\\\"b\",\"unicode\":\"\\u4e2d\"}");
      statement.executeUpdate();
    }
    List<Row> expected = new ArrayList<>();
    try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
        Statement statement = connection.createStatement();
        ResultSet result =
            statement.executeQuery(
                "SELECT id, payload FROM " + dorisTable(JSON_TABLE_NAME) + " ORDER BY id")) {
      while (result.next()) {
        expected.add(RowFactory.create(result.getInt(1), result.getString(2)));
      }
    }
    Dataset<Row> result =
        getSparkSession()
            .sql("SELECT id, payload FROM " + sparkTable(JSON_TABLE_NAME) + " ORDER BY id");
    Assertions.assertEquals(DataTypes.StringType, result.schema().fields()[1].dataType());
    Assertions.assertEquals(7, expected.size());
    Assertions.assertEquals(expected, result.collectAsList());
    Assertions.assertTrue(expected.get(5).isNullAt(1));

    String table =
        registerCatalog("native_json", Map.of(FE_NODES, UNAVAILABLE_FE))
            + dorisTable(JSON_TABLE_NAME);
    Dataset<Row> detail =
        getSparkSession().sql("SELECT id, payload FROM " + table + " ORDER BY id");
    jdbcScan(detail);
    Assertions.assertEquals(expected, detail.collectAsList());

    SparkSession pushdownSession = getSparkSession().newSession();
    pushdownSession.conf().set("spark.sql.catalog." + CATALOG_NAME + ".pushDownPredicate", "true");
    Dataset<Row> filtered =
        pushdownSession.sql(
            "SELECT id FROM "
                + sparkTable(JSON_TABLE_NAME)
                + " WHERE payload = '"
                + expected.get(1).getString(1)
                + "' ORDER BY id LIMIT 1");
    Assertions.assertEquals(List.of(RowFactory.create(2)), filtered.collectAsList());
    JDBCScan scan = jdbcScan(filtered);
    Assertions.assertTrue(scan.relation().jdbcOptions().pushDownPredicate());
    Assertions.assertEquals(0, scan.pushedPredicates().length);
    Assertions.assertTrue(filtered.queryExecution().optimizedPlan().toString().contains("Filter"));
  }

  @Test
  void testCatalogBypassReadOptionControlsPredicatePushdown() {
    Dataset<Row> result =
        getSparkSession().sql("SELECT id, name FROM " + sparkTable(TABLE_NAME) + " WHERE id = 1");
    List<Row> rows = result.collectAsList();

    Assertions.assertEquals(1, rows.size());
    Assertions.assertEquals(1, rows.get(0).getInt(0));
    Assertions.assertEquals("one", rows.get(0).getString(1));
    JDBCScan jdbcScan = jdbcScan(result);
    Assertions.assertEquals(0, jdbcScan.pushedPredicates().length);
    Assertions.assertTrue(result.queryExecution().optimizedPlan().toString().contains("Filter"));
  }

  @Test
  void testPartitionedReadOptionsAreScopedToEachRead() throws Exception {
    try {
      createQueryTable();
      List<Row> expected = new ArrayList<>();
      try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
          Statement statement = connection.createStatement();
          ResultSet results =
              statement.executeQuery(
                  "SELECT id, partition_key, label FROM "
                      + dorisTable(QUERY_TABLE_NAME)
                      + " ORDER BY id")) {
        while (results.next()) {
          int partitionKey = results.getInt(2);
          boolean nullPartition = results.wasNull();
          expected.add(
              RowFactory.create(
                  results.getInt(1), nullPartition ? null : partitionKey, results.getString(3)));
        }
      }
      Assertions.assertEquals(
          List.of(
              RowFactory.create(1, null, "a"), RowFactory.create(2, -10, "a"),
              RowFactory.create(3, 0, "A"), RowFactory.create(4, 50, "c"),
              RowFactory.create(5, 100, "c"), RowFactory.create(6, 120, "d")),
          expected);

      Dataset<Row> partitioned = readQueryTable(true);
      Assertions.assertEquals(3, jdbcScan(partitioned).relation().parts().length);
      Assertions.assertEquals(
          expected,
          partitioned.select("id", "partition_key", "label").orderBy("id").collectAsList());
      Assertions.assertEquals(
          List.of(
              RowFactory.create("A"),
              RowFactory.create("a"),
              RowFactory.create("a"),
              RowFactory.create("c"),
              RowFactory.create("c"),
              RowFactory.create("d")),
          partitioned.select("label").orderBy("label").collectAsList());

      Dataset<Row> nextRead = readQueryTable(false);
      Assertions.assertEquals(1, jdbcScan(nextRead).relation().parts().length);
      Assertions.assertEquals(
          expected, nextRead.select("id", "partition_key", "label").orderBy("id").collectAsList());
    } finally {
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(QUERY_TABLE_NAME));
    }
  }

  @Test
  void testGovernedAggregationsWithPartitionedRead() throws Exception {
    String view = "doris_query_contract";
    try {
      createQueryTable();
      Dataset<Row> partitioned = readQueryTable(true);
      Assertions.assertEquals(3, jdbcScan(partitioned).relation().parts().length);
      partitioned.createOrReplaceTempView(view);

      Dataset<Row> total = getSparkSession().sql("SELECT COUNT(*), SUM(id) FROM " + view);
      Assertions.assertEquals(List.of(RowFactory.create(6L, 21L)), total.collectAsList());
      if (jdbcScan(total).pushedAggregateColumn().length > 0) {
        Assertions.assertTrue(
            total.queryExecution().optimizedPlan().toString().contains("Aggregate"));
      }
      List<Row> groups =
          getSparkSession()
              .sql(
                  "SELECT group_id, COUNT(*) FROM " + view + " GROUP BY group_id ORDER BY group_id")
              .collectAsList();
      Assertions.assertEquals(List.of(RowFactory.create(1, 3L), RowFactory.create(2, 3L)), groups);
      Dataset<Row> sparkAverage =
          getSparkSession()
              .read()
              .option("pushDownAggregate", "false")
              .table(sparkTable(QUERY_TABLE_NAME))
              .agg(avg("amount"));
      Dataset<Row> defaultAverage =
          getSparkSession().read().table(sparkTable(QUERY_TABLE_NAME)).agg(avg("amount"));
      Assertions.assertTrue(sparkAverage.schema().fields()[0].dataType() instanceof DecimalType);
      Assertions.assertTrue(defaultAverage.schema().fields()[0].dataType() instanceof DecimalType);
      BigDecimal sparkValue = sparkAverage.head().getDecimal(0);
      Assertions.assertEquals(0, sparkValue.compareTo(new BigDecimal("3.666667")));
      BigDecimal expectedAverage = sparkValue;
      if (Arrays.stream(jdbcScan(defaultAverage).pushedAggregateColumn())
          .anyMatch(column -> column.toUpperCase(Locale.ROOT).contains("AVG("))) {
        try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
            Statement statement = connection.createStatement();
            ResultSet results =
                statement.executeQuery("SELECT AVG(amount) FROM " + dorisTable(QUERY_TABLE_NAME))) {
          Assertions.assertTrue(results.next());
          expectedAverage = results.getBigDecimal(1);
        }
      }
      Assertions.assertEquals(0, defaultAverage.head().getDecimal(0).compareTo(expectedAverage));
    } finally {
      getSparkSession().catalog().dropTempView(view);
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(QUERY_TABLE_NAME));
    }
  }

  @Test
  void testGovernedPaginationWithPartitionedRead() throws Exception {
    String view = "doris_query_contract";
    String singlePartitionView = "doris_query_contract_single_partition";
    try {
      createQueryTable();
      Dataset<Row> partitioned = readQueryTable(true);
      Assertions.assertEquals(3, jdbcScan(partitioned).relation().parts().length);
      partitioned.createOrReplaceTempView(view);

      Assertions.assertEquals(
          2, getSparkSession().sql("SELECT id FROM " + view + " LIMIT 2").collectAsList().size());
      Assertions.assertEquals(
          List.of(RowFactory.create(6), RowFactory.create(5)),
          getSparkSession()
              .sql("SELECT id FROM " + view + " ORDER BY id DESC LIMIT 2")
              .collectAsList());
      Assertions.assertEquals(
          List.of(RowFactory.create(3), RowFactory.create(4)),
          getSparkSession()
              .sql("SELECT id FROM " + view + " ORDER BY id LIMIT 2 OFFSET 2")
              .collectAsList());
      Dataset<Row> singlePartition = readQueryTable(false);
      Assertions.assertEquals(1, jdbcScan(singlePartition).relation().parts().length);
      singlePartition.createOrReplaceTempView(singlePartitionView);
      Assertions.assertEquals(
          List.of(RowFactory.create(3), RowFactory.create(4)),
          getSparkSession()
              .sql("SELECT id FROM " + singlePartitionView + " ORDER BY id LIMIT 2 OFFSET 2")
              .collectAsList());
      Assertions.assertTrue(
          getSparkSession()
              .sql("SELECT id FROM " + view + " ORDER BY id LIMIT 2 OFFSET 20")
              .collectAsList()
              .isEmpty());
    } finally {
      getSparkSession().catalog().dropTempView(view);
      getSparkSession().catalog().dropTempView(singlePartitionView);
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(QUERY_TABLE_NAME));
    }
  }

  @Test
  void testGovernedFiltersWithPartitionedRead() throws Exception {
    String view = "doris_query_contract";
    String singlePartitionView = "doris_query_contract_single_partition";
    try {
      createQueryTable();
      Dataset<Row> partitioned = readQueryTable(true);
      Assertions.assertEquals(3, jdbcScan(partitioned).relation().parts().length);
      partitioned.createOrReplaceTempView(view);
      Dataset<Row> singlePartition = readQueryTable(false);
      Assertions.assertEquals(1, jdbcScan(singlePartition).relation().parts().length);
      singlePartition.createOrReplaceTempView(singlePartitionView);

      Dataset<Row> numericFilter =
          getSparkSession().sql("SELECT id FROM " + view + " WHERE partition_key > 50 ORDER BY id");
      Predicate expectedPredicate =
          new Predicate(
              ">", new Expression[] {Expressions.column("partition_key"), Expressions.literal(50)});
      Assertions.assertTrue(
          Arrays.asList(jdbcScan(numericFilter).pushedPredicates()).contains(expectedPredicate),
          "Expected JDBC to push down partition_key > 50");
      Assertions.assertEquals(
          List.of(RowFactory.create(5), RowFactory.create(6)), numericFilter.collectAsList());
      Dataset<Row> residualBeforeLimit =
          getSparkSession()
              .sql("SELECT id FROM " + singlePartitionView + " WHERE id > 3 ORDER BY id LIMIT 1");
      Assertions.assertEquals(0, jdbcScan(residualBeforeLimit).pushedPredicates().length);
      Assertions.assertTrue(
          residualBeforeLimit.queryExecution().optimizedPlan().toString().contains("Filter"));
      Assertions.assertEquals(List.of(RowFactory.create(4)), residualBeforeLimit.collectAsList());
      Dataset<Row> filtered =
          getSparkSession()
              .sql("SELECT id FROM " + view + " WHERE label = 'a' ORDER BY id LIMIT 1");
      Assertions.assertEquals(List.of(RowFactory.create(1)), filtered.collectAsList());
      Assertions.assertTrue(
          filtered.queryExecution().optimizedPlan().toString().contains("Filter"));
      Dataset<Row> filteredCount =
          getSparkSession().sql("SELECT COUNT(*) FROM " + view + " WHERE label = 'a'");
      Assertions.assertEquals(List.of(RowFactory.create(2L)), filteredCount.collectAsList());
      Assertions.assertTrue(
          filteredCount.queryExecution().optimizedPlan().toString().contains("Filter"));
    } finally {
      getSparkSession().catalog().dropTempView(view);
      getSparkSession().catalog().dropTempView(singlePartitionView);
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(QUERY_TABLE_NAME));
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("ordinaryScalarTypes")
  void testReadOrdinaryScalarTypeFamiliesAndNullValues(
      String sqlType, String sqlValue, Object expectedValue) throws Exception {
    int parameters = sqlType.indexOf('(');
    String typeName = parameters < 0 ? sqlType : sqlType.substring(0, parameters);
    String tableName = ORDINARY_TYPES_TABLE_NAME + "_" + typeName.toLowerCase(Locale.ROOT);
    try {
      try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
          Statement statement = connection.createStatement()) {
        statement.execute("DROP TABLE IF EXISTS " + dorisTable(tableName));
        statement.execute(
            "CREATE TABLE "
                + dorisTable(tableName)
                + " (id INT NOT NULL, required_value "
                + sqlType
                + " NOT NULL, nullable_value "
                + sqlType
                + " NULL) DISTRIBUTED BY HASH(id) BUCKETS 1");
        statement.execute(
            "INSERT INTO "
                + dorisTable(tableName)
                + " VALUES (1, "
                + sqlValue
                + ", "
                + sqlValue
                + "), (2, "
                + sqlValue
                + ", NULL)");
        if (expectedValue instanceof Timestamp) {
          try (ResultSet resultSet =
              statement.executeQuery(
                  "SELECT required_value FROM " + dorisTable(tableName) + " WHERE id = 1")) {
            Assertions.assertTrue(resultSet.next());
            // Compare raw timestamps with direct JDBC, independently of Spark string rendering.
            expectedValue = resultSet.getTimestamp(1);
            Assertions.assertNotNull(expectedValue);
          }
        }
      }

      GravitinoDorisCatalogSpark35 sparkCatalog =
          (GravitinoDorisCatalogSpark35)
              getSparkSession().sessionState().catalogManager().catalog(CATALOG_NAME);
      sparkCatalog.invalidateTable(Identifier.of(new String[] {DATABASE_NAME}, tableName));
      Dataset<Row> result =
          getSparkSession()
              .sql(
                  "SELECT id, required_value, nullable_value FROM "
                      + sparkTable(tableName)
                      + " ORDER BY id");
      Assertions.assertFalse(result.schema().fields()[1].nullable(), sqlType);
      Assertions.assertTrue(result.schema().fields()[2].nullable(), sqlType);
      List<Row> rows = result.collectAsList();

      Assertions.assertEquals(2, rows.size());
      Assertions.assertEquals(1, rows.get(0).getInt(0));
      Assertions.assertEquals(expectedValue, rows.get(0).get(1), sqlType);
      Assertions.assertEquals(expectedValue, rows.get(0).get(2), sqlType);
      Assertions.assertEquals(2, rows.get(1).getInt(0));
      Assertions.assertEquals(expectedValue, rows.get(1).get(1), sqlType);
      Assertions.assertTrue(rows.get(1).isNullAt(2), sqlType);
    } finally {
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(tableName));
    }
  }

  @Test
  void testSmallIntMatchesGenericJdbcPath() throws Exception {
    String tableName = ORDINARY_TYPES_TABLE_NAME + "_smallint";
    try {
      executeJdbcSql(
          "DROP TABLE IF EXISTS " + dorisTable(tableName),
          "CREATE TABLE "
              + dorisTable(tableName)
              + " (id INT NOT NULL, required_value SMALLINT NOT NULL, "
              + "nullable_value SMALLINT NULL) DISTRIBUTED BY HASH(id) BUCKETS 1",
          "INSERT INTO "
              + dorisTable(tableName)
              + " VALUES (1, -32768, -32768), (2, 32767, 32767), "
              + "(3, -32768, NULL), (4, 32767, NULL)");

      // Isolate catalog registration while sharing the fixture-owned SparkContext.
      SparkSession genericSession = getSparkSession().newSession();
      genericSession
          .conf()
          .set("spark.sql.catalog." + CATALOG_NAME, GravitinoJdbcCatalogSpark35.class.getName());
      List<Row> expectedRows =
          List.of(
              RowFactory.create(1, Short.MIN_VALUE, Short.MIN_VALUE),
              RowFactory.create(2, Short.MAX_VALUE, Short.MAX_VALUE),
              RowFactory.create(3, Short.MIN_VALUE, null),
              RowFactory.create(4, Short.MAX_VALUE, null));
      for (SparkSession session : List.of(genericSession, getSparkSession())) {
        Dataset<Row> result =
            session.sql(
                "SELECT id, required_value, nullable_value FROM "
                    + sparkTable(tableName)
                    + " ORDER BY id");
        Assertions.assertEquals(DataTypes.ShortType, result.schema().fields()[1].dataType());
        Assertions.assertEquals(DataTypes.ShortType, result.schema().fields()[2].dataType());
        Assertions.assertFalse(result.schema().fields()[1].nullable());
        Assertions.assertTrue(result.schema().fields()[2].nullable());
        List<Row> rows = result.collectAsList();
        Assertions.assertEquals(expectedRows, rows);
        for (Row row : rows) {
          Assertions.assertTrue(row.get(1) instanceof Short);
          if (!row.isNullAt(2)) {
            Assertions.assertTrue(row.get(2) instanceof Short);
          }
        }
      }
      // Resolve through each session's SQL context before inspecting the cached catalogs.
      Assertions.assertEquals(
          GravitinoJdbcCatalogSpark35.class,
          genericSession.sessionState().catalogManager().catalog(CATALOG_NAME).getClass());
      Assertions.assertEquals(
          GravitinoDorisCatalogSpark35.class,
          getSparkSession().sessionState().catalogManager().catalog(CATALOG_NAME).getClass());
    } finally {
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(tableName));
    }
  }

  @Test
  void testReadIgnoresColumnsFromOtherTablesAndDatabases() throws Exception {
    String otherTable = OTHER_DATABASE_NAME + "." + TABLE_NAME;
    try {
      executeJdbcSql(
          "CREATE DATABASE IF NOT EXISTS " + OTHER_DATABASE_NAME,
          "DROP TABLE IF EXISTS " + otherTable,
          "CREATE TABLE "
              + otherTable
              + " (unrelated INT) DISTRIBUTED BY HASH(unrelated) BUCKETS 1",
          "DROP TABLE IF EXISTS " + dorisTable(PATTERN_MATCH_TABLE_NAME),
          "CREATE TABLE "
              + dorisTable(PATTERN_MATCH_TABLE_NAME)
              + " (unrelated INT) DISTRIBUTED BY HASH(unrelated) BUCKETS 1");

      GravitinoDorisCatalogSpark35 sparkCatalog =
          (GravitinoDorisCatalogSpark35)
              getSparkSession().sessionState().catalogManager().catalog(CATALOG_NAME);
      sparkCatalog.invalidateTable(Identifier.of(new String[] {DATABASE_NAME}, TABLE_NAME));
      List<Object[]> rows = sql("SELECT id, name FROM " + sparkTable(TABLE_NAME) + " ORDER BY id");
      Assertions.assertEquals(2, rows.size());
      Assertions.assertEquals(1, rows.get(0)[0]);
      Assertions.assertEquals("one", rows.get(0)[1]);
      Assertions.assertEquals(2, rows.get(1)[0]);
      Assertions.assertEquals("two", rows.get(1)[1]);
    } finally {
      executeJdbcSql(
          "DROP TABLE IF EXISTS " + dorisTable(PATTERN_MATCH_TABLE_NAME),
          "DROP TABLE IF EXISTS " + otherTable,
          "DROP DATABASE IF EXISTS " + OTHER_DATABASE_NAME);
    }
  }

  @Test
  void testWriteAwareLoadIsRejected() {
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () ->
            ((GravitinoDorisCatalogSpark35)
                    getSparkSession().sessionState().catalogManager().catalog(CATALOG_NAME))
                .loadTable(
                    Identifier.of(new String[] {DATABASE_NAME}, TABLE_NAME),
                    Collections.emptySet()));
  }

  @Test
  void testUnsupportedPhysicalTypeIsRejected() throws Exception {
    GravitinoDorisCatalogSpark35 sparkCatalog =
        (GravitinoDorisCatalogSpark35)
            getSparkSession().sessionState().catalogManager().catalog(CATALOG_NAME);
    Identifier sparkIdentifier =
        Identifier.of(new String[] {DATABASE_NAME}, UNSUPPORTED_TABLE_NAME);
    try {
      sparkCatalog.invalidateTable(sparkIdentifier);
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> sparkCatalog.loadTable(sparkIdentifier));
    } finally {
      executeJdbcSql("DROP TABLE IF EXISTS " + dorisTable(UNSUPPORTED_TABLE_NAME));
    }
  }

  @Test
  void testNativeDetailRead() throws Exception {
    Dataset<Row> data =
        getSparkSession().sql("SELECT id FROM " + nativeTable(false) + " WHERE id = 1");
    Assertions.assertInstanceOf(DorisScanV2.class, getScan(data));
    Assertions.assertEquals(List.of(RowFactory.create(1)), data.collectAsList());
  }

  @Test
  void testLimitUsesJdbcAndReturnsCorrectRows() {
    String table =
        registerCatalog(
                "native_topn",
                Map.of(FE_NODES, UNAVAILABLE_FE, "spark.bypass.pushDownPredicate", "true"))
            + dorisTable(TABLE_NAME);
    Dataset<Row> data =
        getSparkSession().sql("SELECT id FROM " + table + " WHERE id > 0 ORDER BY id LIMIT 1");
    jdbcScan(data);
    Assertions.assertEquals(List.of(RowFactory.create(1)), data.collectAsList());
  }

  @Test
  void testTimestampReadsUseJdbcWhenConnectionTimezoneDiffers() throws Exception {
    String table = dorisTable("native_times");
    executeJdbcSql(
        "DROP TABLE IF EXISTS " + table,
        "CREATE TABLE "
            + table
            + " (id INT NOT NULL, event_time DATETIME) DISTRIBUTED BY HASH(id) BUCKETS 2",
        "INSERT INTO "
            + table
            + " VALUES (1, '2026-01-01 00:00:00'), (2, '2026-01-02 00:00:00'), (3, '2026-01-01"
            + " 16:00:00')");
    TimeZone previous = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
      Map<String, String> options = new HashMap<>();
      options.put("spark.bypass.connectionTimeZone", "UTC");
      options.put("spark.bypass.preserveInstants", "true");
      String baseline = registerCatalog("jdbc_times", options);
      options.put(FE_NODES, UNAVAILABLE_FE);
      options.put("spark.bypass.pushDownPredicate", "true");
      String nativeCatalog = registerCatalog("native_times", options);
      for (String source : List.of(nativeCatalog + table, baseline + table)) {
        Dataset<Row> timestamp =
            getSparkSession().sql("SELECT event_time FROM " + source + " WHERE id = 1");
        jdbcScan(timestamp);
        Assertions.assertEquals(
            Instant.parse("2026-01-01T00:00:00Z"),
            timestamp.collectAsList().get(0).getTimestamp(0).toInstant());
        Dataset<Row> filtered =
            getSparkSession()
                .sql(
                    "SELECT id FROM "
                        + source
                        + " WHERE event_time > TIMESTAMP '2026-01-01 12:00:00' ORDER BY id");
        jdbcScan(filtered);
        Assertions.assertEquals(
            List.of(RowFactory.create(2), RowFactory.create(3)), filtered.collectAsList());
      }
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  @Test
  @Tag("doris-standalone")
  void testNativePartitionsReadOnTwoExecutors() throws Exception {
    Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .until(
            () -> getSparkSession().sparkContext().statusTracker().getExecutorInfos().length >= 3);
    String query = "SELECT id, name FROM %s WHERE id >= 3 AND id <= 8";
    Dataset<Row> nativeRows = getSparkSession().sql(String.format(query, nativeTable(true)));
    Dataset<Row> jdbcRows = getSparkSession().sql(String.format(query, sparkTable(NATIVE_TABLE)));
    Scan scan = getScan(nativeRows);
    Assertions.assertInstanceOf(DorisScanV2.class, scan);
    Object factory = scan.toBatch().createReaderFactory();
    Field mode = factory.getClass().getDeclaredField("mode");
    mode.setAccessible(true);
    Assertions.assertEquals(READ_MODE.toUpperCase(Locale.ROOT), mode.get(factory).toString());
    Assertions.assertArrayEquals(new String[] {"id", "name"}, scan.readSchema().fieldNames());
    InputPartition[] partitions = scan.toBatch().planInputPartitions();
    Assertions.assertTrue(partitions.length > 1);
    for (InputPartition partition : partitions) {
      Assertions.assertEquals(
          "org.apache.doris.spark.read.DorisInputPartition", partition.getClass().getName());
      Assertions.assertArrayEquals(
          new String[] {"`id`", "`name`"}, partitionValues(partition, "readCols"));
      String[] predicates = partitionValues(partition, "predicates");
      Assertions.assertTrue(
          Arrays.stream(predicates)
              .anyMatch(p -> p.contains("id") && p.contains(">=") && p.contains("3")));
      Assertions.assertTrue(
          Arrays.stream(predicates)
              .anyMatch(p -> p.contains("id") && p.contains("<=") && p.contains("8")));
    }
    Set<String> executors = ConcurrentHashMap.newKeySet();
    SparkListener listener =
        new SparkListener() {
          @Override
          public void onTaskEnd(SparkListenerTaskEnd event) {
            if (event.taskInfo().successful()) {
              executors.add(event.taskInfo().executorId());
            }
          }
        };
    getSparkSession().sparkContext().addSparkListener(listener);
    List<Row> nativeResult;
    try {
      nativeResult = nativeRows.collectAsList();
      Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> executors.size() >= 2);
      Assertions.assertFalse(executors.contains("driver"));
    } finally {
      getSparkSession().sparkContext().removeSparkListener(listener);
    }
    jdbcScan(jdbcRows);
    Assertions.assertEquals(
        List.of(3, 4, 5, 6, 7, 8),
        nativeResult.stream().map(row -> row.getInt(0)).sorted().collect(Collectors.toList()));
    Assertions.assertEquals(
        ImmutableMultiset.copyOf(jdbcRows.collectAsList()), ImmutableMultiset.copyOf(nativeResult));
  }

  private String registerCatalog(String name, Map<String, String> overrides) {
    Map<String, String> properties = getCatalogConfigs();
    properties.putAll(overrides);
    client
        .loadMetalake("test")
        .createCatalog(name, Catalog.Type.RELATIONAL, getProvider(), "", properties);
    getSparkSession()
        .conf()
        .set("spark.sql.catalog." + name, GravitinoDorisCatalogSpark35.class.getName());
    return name + ".";
  }

  private String nativeTable(boolean explicitMode) throws SQLException {
    Map<String, String> options = new HashMap<>();
    if (explicitMode) {
      options.put("spark.bypass.pushDownPredicate", "true");
      options.put("spark.bypass.doris.read.mode", READ_MODE);
      options.put("spark.bypass.doris.request.tablet.size", "1");
    }
    try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
        Statement statement = connection.createStatement();
        ResultSet fe = statement.executeQuery("SHOW FRONTENDS")) {
      Assertions.assertTrue(fe.next());
      options.put(FE_NODES, fe.getString("Host") + ":" + fe.getInt("HttpPort"));
      if (explicitMode && "arrow".equalsIgnoreCase(READ_MODE)) {
        Assertions.assertTrue(fe.getInt("ArrowFlightSqlPort") > 0);
        options.put(
            "spark.bypass.doris.read.arrow-flight-sql.port", fe.getString("ArrowFlightSqlPort"));
      }
    }
    String table = dorisTable(NATIVE_TABLE);
    executeJdbcSql(
        "DROP TABLE IF EXISTS " + table,
        "CREATE TABLE "
            + table
            + " (id INT NOT NULL, name VARCHAR(64), event_time DATETIME) DISTRIBUTED BY HASH(id)"
            + " BUCKETS 8",
        "INSERT INTO "
            + table
            + " (id,name) VALUES"
            + " (1,'one'),(2,'two'),(3,'three'),(4,'four'),(5,'five'),(6,'six'),(7,'seven'),(8,'eight')");
    return registerCatalog("native_read", options) + table;
  }

  private void createQueryTable() throws SQLException {
    executeJdbcSql(
        "DROP TABLE IF EXISTS " + dorisTable(QUERY_TABLE_NAME),
        "CREATE TABLE "
            + dorisTable(QUERY_TABLE_NAME)
            + " (id INT NOT NULL, partition_key INT NULL, group_id INT NOT NULL, "
            + "label VARCHAR(64), amount DECIMAL(10,2)) "
            + "DISTRIBUTED BY HASH(id) BUCKETS 1",
        "INSERT INTO "
            + dorisTable(QUERY_TABLE_NAME)
            + " VALUES (1, NULL, 1, 'a', 1), (2, -10, 1, 'a', 2), (3, 0, 1, 'A', 3), "
            + "(4, 50, 2, 'c', 4), (5, 100, 2, 'c', 5), (6, 120, 2, 'd', 7)");
  }

  private Dataset<Row> readQueryTable(boolean partitioned) {
    if (partitioned) {
      return getSparkSession()
          .read()
          .option("partitionColumn", "partition_key")
          .option("lowerBound", "0")
          .option("upperBound", "100")
          .option("numPartitions", "3")
          .option("pushDownPredicate", "true")
          .table(sparkTable(QUERY_TABLE_NAME));
    }
    return getSparkSession().read().table(sparkTable(QUERY_TABLE_NAME));
  }

  private static JDBCScan jdbcScan(Dataset<Row> result) {
    return Assertions.assertInstanceOf(JDBCScan.class, getScan(result));
  }

  private String[] partitionValues(InputPartition partition, String method)
      throws ReflectiveOperationException {
    return (String[]) partition.getClass().getMethod(method).invoke(partition);
  }

  private static Scan getScan(Dataset<Row> data) {
    Iterator<LogicalPlan> leaves = data.queryExecution().optimizedPlan().collectLeaves().iterator();
    while (leaves.hasNext()) {
      LogicalPlan leaf = leaves.next();
      if (leaf instanceof DataSourceV2ScanRelation) {
        Scan scan = ((DataSourceV2ScanRelation) leaf).scan();
        return scan instanceof V1ScanWrapper ? ((V1ScanWrapper) scan).v1Scan() : scan;
      }
    }
    throw new AssertionError("No data source scan was planned");
  }

  private void executeJdbcSql(String... statements) throws SQLException {
    try (Connection connection = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
        Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }

  private static String dorisTable(String tableName) {
    return DATABASE_NAME + "." + tableName;
  }

  private static String sparkTable(String tableName) {
    return CATALOG_NAME + "." + dorisTable(tableName);
  }

  private static Stream<Arguments> ordinaryScalarTypes() {
    return Stream.of(
        Arguments.of("BIGINT", "9223372036854775806", 9223372036854775806L),
        Arguments.of("BOOLEAN", "TRUE", true),
        Arguments.of("DATE", "'2024-01-02'", Date.valueOf("2024-01-02")),
        Arguments.of("DATEV2", "'2024-01-02'", Date.valueOf("2024-01-02")),
        Arguments.of("DATETIME", "'2024-01-02 03:04:05'", Timestamp.valueOf("2024-01-02 03:04:05")),
        Arguments.of(
            "DATETIMEV2(0)", "'2024-01-02 03:04:05'", Timestamp.valueOf("2024-01-02 03:04:05")),
        Arguments.of("DECIMAL(10,2)", "12.34", new BigDecimal("12.34")),
        Arguments.of(
            "DECIMALV3(20,4)", "1234567890123456.1234", new BigDecimal("1234567890123456.1234")),
        Arguments.of("DOUBLE", "2.25", 2.25d),
        Arguments.of("INT", "2147483647", Integer.MAX_VALUE),
        Arguments.of("INTEGER", "-2147483648", Integer.MIN_VALUE),
        Arguments.of("STRING", "'string-value'", "string-value"),
        Arguments.of("TEXT", "'text-value'", "text-value"),
        Arguments.of("TINYINT", "-128", (byte) -128),
        Arguments.of("VARCHAR(64)", "'varchar-value'", "varchar-value"));
  }
}
