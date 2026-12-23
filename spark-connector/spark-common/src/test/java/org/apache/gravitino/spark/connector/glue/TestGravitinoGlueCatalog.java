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

package org.apache.gravitino.spark.connector.glue;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.catalog.glue.GlueConstants;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.credential.AwsSecretKeyCredential;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.credential.SupportsCredentials;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.distributions.Strategy;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.sorts.SortOrders;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.catalog.BaseCatalog;
import org.apache.gravitino.spark.connector.catalog.GravitinoCatalogManager;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.kyuubi.spark.connector.hive.HiveTableCatalog;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.connector.expressions.BucketTransform;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.LogicalExpressions;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class TestGravitinoGlueCatalog {

  private GravitinoClient mockClient;
  private GravitinoGlueCatalog gravitinoGlueCatalog;

  @BeforeEach
  void setUp() {
    // GravitinoGlueCatalog extends BaseCatalog which calls GravitinoCatalogManager.get()
    // in its constructor; create a fresh manager per test so cached catalogs and mockClient
    // recordings never leak between tests.
    mockClient = mock(GravitinoClient.class);
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> mockClient);
    gravitinoGlueCatalog = new GravitinoGlueCatalog();
  }

  @AfterEach
  void tearDown() {
    GravitinoCatalogManager.get().close();
  }

  // -------------------------------------------------------------------------
  // Test isIcebergTable (static package-private method)
  // -------------------------------------------------------------------------

  @Test
  void testIsIcebergTableWithIcebergFormat() {
    Table mockTable =
        createMockGravitinoTable(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));
    Assertions.assertTrue(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithIcebergFormatLowercase() {
    Table mockTable =
        createMockGravitinoTable(ImmutableMap.of(GlueConstants.TABLE_FORMAT, "iceberg"));
    Assertions.assertTrue(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithIcebergFormatMixedCase() {
    Table mockTable =
        createMockGravitinoTable(ImmutableMap.of(GlueConstants.TABLE_FORMAT, "IcEbErG"));
    Assertions.assertTrue(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithHiveFormat() {
    Table mockTable = createMockGravitinoTable(ImmutableMap.of(GlueConstants.TABLE_FORMAT, "HIVE"));
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithDeltaFormat() {
    Table mockTable =
        createMockGravitinoTable(ImmutableMap.of(GlueConstants.TABLE_FORMAT, "DELTA"));
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithEmptyProperties() {
    Table mockTable = createMockGravitinoTable(ImmutableMap.of());
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithNullProperties() {
    Table mockTable = mock(Table.class);
    when(mockTable.properties()).thenReturn(null);
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithNoTableFormatProperty() {
    Table mockTable =
        createMockGravitinoTable(ImmutableMap.of("aws-location", "s3://bucket/table"));
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithEmptyTableFormat() {
    Table mockTable = createMockGravitinoTable(ImmutableMap.of(GlueConstants.TABLE_FORMAT, ""));
    Assertions.assertFalse(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithNativeIcebergTableType() {
    // Tables created directly by Iceberg GlueCatalog use table_type=ICEBERG (no table-format key).
    Table mockTable = createMockGravitinoTable(ImmutableMap.of("table_type", "ICEBERG"));
    Assertions.assertTrue(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  @Test
  void testIsIcebergTableWithNativeIcebergTableTypeLowercase() {
    Table mockTable = createMockGravitinoTable(ImmutableMap.of("table_type", "iceberg"));
    Assertions.assertTrue(GravitinoGlueCatalog.isIcebergTable(mockTable));
  }

  // -------------------------------------------------------------------------
  // Test loadSparkTable routes non-Iceberg tables to sparkCatalog directly
  // -------------------------------------------------------------------------

  @Test
  void testLoadSparkTableRoutesNonIcebergToSparkCatalog() throws Exception {
    org.apache.spark.sql.connector.catalog.TableCatalog mockCatalog =
        mock(org.apache.spark.sql.connector.catalog.TableCatalog.class);
    org.apache.spark.sql.connector.catalog.Table mockSparkTable =
        mock(org.apache.spark.sql.connector.catalog.Table.class);
    Table mockGravitinoTable = createMockGravitinoTable(ImmutableMap.of());

    Identifier ident = Identifier.of(new String[] {"db"}, "tbl");
    when(mockCatalog.loadTable(any())).thenReturn(mockSparkTable);

    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          {
            sparkCatalog = mockCatalog;
          }
        };

    org.apache.spark.sql.connector.catalog.Table result =
        catalog.loadSparkTable(ident, mockGravitinoTable);
    Assertions.assertSame(mockSparkTable, result);
  }

  // -------------------------------------------------------------------------
  // Test applyS3Credential (credential vending)
  // -------------------------------------------------------------------------

  @Test
  void testApplyS3CredentialInjectsHadoopProperties() {
    Catalog mockCatalog = mock(Catalog.class);
    S3SecretKeyCredential s3Cred = new S3SecretKeyCredential("test-access-key", "test-secret-key");
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(mockCatalog.supportsCredentials()).thenReturn(supportsCredentials);
    when(supportsCredentials.getCredentials()).thenReturn(new Credential[] {s3Cred});

    Map<String, String> props = new HashMap<>();
    Map<String, String> vended = GravitinoGlueCatalog.applyS3Credential(mockCatalog, props);

    Assertions.assertEquals("test-access-key", props.get("hadoop.fs.s3a.access.key"));
    Assertions.assertEquals("test-secret-key", props.get("hadoop.fs.s3a.secret.key"));
    Assertions.assertEquals(
        "test-access-key", vended.get(GluePropertiesConverter.AWS_ACCESS_KEY_ID));
    Assertions.assertEquals(
        "test-secret-key", vended.get(GluePropertiesConverter.AWS_SECRET_ACCESS_KEY));
  }

  @Test
  void testApplyS3CredentialUsesAwsForGlueAndS3ForStorage() {
    Catalog mockCatalog = mock(Catalog.class);
    AwsSecretKeyCredential awsCred = new AwsSecretKeyCredential("glue-ak", "glue-sk");
    S3SecretKeyCredential s3Cred = new S3SecretKeyCredential("s3-ak", "s3-sk");
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(mockCatalog.supportsCredentials()).thenReturn(supportsCredentials);
    when(supportsCredentials.getCredentials()).thenReturn(new Credential[] {awsCred, s3Cred});

    Map<String, String> props = new HashMap<>();
    Map<String, String> vended = GravitinoGlueCatalog.applyS3Credential(mockCatalog, props);

    Assertions.assertEquals("s3-ak", props.get("hadoop.fs.s3a.access.key"));
    Assertions.assertEquals("s3-sk", props.get("hadoop.fs.s3a.secret.key"));
    Assertions.assertEquals("glue-ak", vended.get(GluePropertiesConverter.AWS_ACCESS_KEY_ID));
    Assertions.assertEquals("glue-sk", vended.get(GluePropertiesConverter.AWS_SECRET_ACCESS_KEY));
  }

  @Test
  void testApplyS3CredentialReturnsEmptyWhenNoCredentials() {
    Catalog mockCatalog = mock(Catalog.class);
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(mockCatalog.supportsCredentials()).thenReturn(supportsCredentials);
    when(supportsCredentials.getCredentials()).thenReturn(new Credential[] {});

    Map<String, String> props = new HashMap<>();
    Map<String, String> vended = GravitinoGlueCatalog.applyS3Credential(mockCatalog, props);

    Assertions.assertTrue(props.isEmpty());
    Assertions.assertTrue(vended.isEmpty());
  }

  // -------------------------------------------------------------------------
  // Test converter methods
  // -------------------------------------------------------------------------

  @Test
  void testGetSparkTypeConverter() {
    SparkTypeConverter typeConverter = gravitinoGlueCatalog.getSparkTypeConverter();
    Assertions.assertNotNull(typeConverter);
    Assertions.assertInstanceOf(
        org.apache.gravitino.spark.connector.hive.SparkHiveTypeConverter.class, typeConverter);
  }

  @Test
  void testIcebergTablesUseIcebergTimestampTypes() {
    SparkTypeConverter converter =
        gravitinoGlueCatalog.getSparkTypeConverter(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));

    Assertions.assertEquals(
        Types.TimestampType.withTimeZone(), converter.toGravitinoType(DataTypes.TimestampType));
    Assertions.assertEquals(
        Types.TimestampType.withoutTimeZone(),
        converter.toGravitinoType(DataTypes.TimestampNTZType));
    Assertions.assertEquals(
        DataTypes.TimestampNTZType, converter.toSparkType(Types.TimestampType.withoutTimeZone(6)));
  }

  @Test
  void testTablesWithoutFormatFollowCatalogDefaultTableFormat() throws Exception {
    CreatedTable created =
        createThroughCatalog(new Transform[0], ImmutableMap.of(), "iceberg", "iceberg");

    Assertions.assertEquals(Types.TimestampType.withTimeZone(), created.columnType("ts"));
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG, created.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testIcebergTableChangesUseIcebergTimestampTypes() {
    Table icebergTable =
        createMockGravitinoTable(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));
    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          @Override
          protected Table loadGravitinoTable(Identifier ident) {
            return icebergTable;
          }
        };

    TableChange addColumn = TableChange.addColumn(new String[] {"ts"}, DataTypes.TimestampType);

    org.apache.gravitino.rel.TableChange change =
        catalog
            .getSparkTableChangeConverter(
                Identifier.of(new String[] {"db"}, "tbl"), new TableChange[] {addColumn})
            .toGravitinoTableChange(addColumn);

    Assertions.assertEquals(
        Types.TimestampType.withTimeZone(),
        ((org.apache.gravitino.rel.TableChange.AddColumn) change).getDataType());
  }

  @Test
  void testAlterIcebergTableAddsColumnWithIcebergTimestampType() throws Exception {
    Table icebergTable =
        createMockGravitinoTable(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));
    org.apache.gravitino.rel.TableCatalog tableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    Catalog client = mock(Catalog.class);
    when(client.asTableCatalog()).thenReturn(tableCatalog);
    TableCatalog mockSparkCatalog = mock(TableCatalog.class);
    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          {
            sparkCatalog = mockSparkCatalog;
          }

          @Override
          protected Catalog gravitinoCatalog() {
            return client;
          }

          @Override
          protected Table loadGravitinoTable(Identifier ident) {
            return icebergTable;
          }

          @Override
          protected org.apache.spark.sql.connector.catalog.Table loadSparkTable(
              Identifier ident, Table gravitinoTable) {
            return null;
          }

          @Override
          protected org.apache.spark.sql.connector.catalog.Table createSparkTable(
              Identifier identifier,
              Table gravitinoTable,
              org.apache.spark.sql.connector.catalog.Table sparkTable,
              TableCatalog sparkHiveCatalog,
              PropertiesConverter propertiesConverter,
              SparkTransformConverter sparkTransformConverter,
              SparkTypeConverter sparkTypeConverter) {
            return null;
          }
        };

    catalog.alterTable(
        Identifier.of(new String[] {"db"}, "tbl"),
        TableChange.addColumn(new String[] {"ts"}, DataTypes.TimestampType));

    ArgumentCaptor<org.apache.gravitino.rel.TableChange> change =
        ArgumentCaptor.forClass(org.apache.gravitino.rel.TableChange.class);
    verify(tableCatalog).alterTable(any(), change.capture());
    Assertions.assertEquals(
        Types.TimestampType.withTimeZone(),
        ((org.apache.gravitino.rel.TableChange.AddColumn) change.getValue()).getDataType());
  }

  @Test
  void testTableIsLoadedOnlyForChangesThatSetTimestampTypes() {
    Table icebergTable =
        createMockGravitinoTable(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));
    AtomicInteger loads = new AtomicInteger();
    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          @Override
          protected Table loadGravitinoTable(Identifier ident) {
            loads.incrementAndGet();
            return icebergTable;
          }
        };
    Identifier ident = Identifier.of(new String[] {"db"}, "tbl");
    String[] column = {"c"};

    catalog.getSparkTableChangeConverter(
        ident,
        new TableChange[] {
          TableChange.setProperty("comment", "c"),
          TableChange.addColumn(column, DataTypes.LongType),
          TableChange.updateColumnType(column, DataTypes.StringType)
        });
    Assertions.assertEquals(0, loads.get());

    catalog.getSparkTableChangeConverter(
        ident,
        new TableChange[] {
          TableChange.addColumn(column, DataTypes.createArrayType(DataTypes.TimestampType))
        });
    Assertions.assertEquals(1, loads.get());

    catalog.getSparkTableChangeConverter(
        ident,
        new TableChange[] {TableChange.updateColumnType(column, DataTypes.TimestampNTZType)});
    Assertions.assertEquals(2, loads.get());
  }

  @Test
  void testGetPropertiesConverter() {
    PropertiesConverter converter = gravitinoGlueCatalog.getPropertiesConverter();
    Assertions.assertNotNull(converter);
    Assertions.assertInstanceOf(GluePropertiesConverter.class, converter);
  }

  @Test
  void testGetSparkTransformConverter() {
    SparkTransformConverter transformer = gravitinoGlueCatalog.getSparkTransformConverter();
    Assertions.assertNotNull(transformer);
  }

  // -------------------------------------------------------------------------
  // Test invalidateTable propagates to icebergGlueCatalog
  // -------------------------------------------------------------------------

  @Test
  void testInvalidateTableCallsBothCatalogsWhenIcebergInitialized() throws Exception {
    TableCatalog mockSparkCatalog = mock(TableCatalog.class);
    SparkCatalog mockIcebergCatalog = mock(SparkCatalog.class);
    Identifier ident = Identifier.of(new String[] {"db"}, "tbl");

    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          {
            sparkCatalog = mockSparkCatalog;
            icebergGlueCatalog = mockIcebergCatalog;
          }
        };

    catalog.invalidateTable(ident);

    verify(mockSparkCatalog).invalidateTable(ident);
    verify(mockIcebergCatalog).invalidateTable(ident);
  }

  @Test
  void testInvalidateTableCallsOnlySparkCatalogWhenIcebergNotInitialized() throws Exception {
    TableCatalog mockSparkCatalog = mock(TableCatalog.class);
    SparkCatalog mockIcebergCatalog = mock(SparkCatalog.class);
    Identifier ident = Identifier.of(new String[] {"db"}, "tbl");

    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          {
            sparkCatalog = mockSparkCatalog;
            // icebergGlueCatalog left null (not initialized)
          }
        };

    catalog.invalidateTable(ident);

    verify(mockSparkCatalog).invalidateTable(ident);
    verify(mockIcebergCatalog, never()).invalidateTable(any());
  }

  // -------------------------------------------------------------------------
  // Test loadFunction delegation to Iceberg catalog
  // -------------------------------------------------------------------------

  @Test
  void testLoadFunctionDelegatesToIcebergCatalog() throws NoSuchFunctionException {
    SparkCatalog mockIcebergCatalog = mock(SparkCatalog.class);
    UnboundFunction mockFunction = mock(UnboundFunction.class);
    Identifier ident = Identifier.of(new String[] {}, "years");
    when(mockIcebergCatalog.loadFunction(ident)).thenReturn(mockFunction);

    Assertions.assertSame(
        mockFunction, makeGlueCatalogWithIceberg(mockIcebergCatalog).loadFunction(ident));
  }

  @Test
  void testLoadFunctionFallsBackToSuperWhenIcebergThrows() throws NoSuchFunctionException {
    SparkCatalog mockIcebergCatalog = mock(SparkCatalog.class);
    Identifier ident = Identifier.of(new String[] {}, "custom_func");
    doThrow(mock(NoSuchFunctionException.class)).when(mockIcebergCatalog).loadFunction(any());

    GravitinoGlueCatalog catalog = makeGlueCatalogWithIceberg(mockIcebergCatalog);
    // When Iceberg throws NoSuchFunctionException, the catch block calls super.loadFunction.
    // In the test environment, super also throws; verify Iceberg was consulted first.
    Assertions.assertThrows(Exception.class, () -> catalog.loadFunction(ident));
    verify(mockIcebergCatalog).loadFunction(ident);
  }

  // -------------------------------------------------------------------------
  // A bucket transform on a Glue table is format-dependent: an Iceberg-format table gets an
  // Iceberg bucket partition (the server drops distributions, so leaving it a distribution would
  // silently create an unpartitioned table), a Hive-format table keeps it as bucketing.
  // -------------------------------------------------------------------------

  @Test
  void testBucketIsPartitioningWhenTheTableFormatIsIceberg() throws Exception {
    CreatedTable created =
        createTableWithBucket(tableWithFormat(GlueConstants.TABLE_FORMAT_ICEBERG), null);

    assertBucketPartition(created, 16, "id");
  }

  @Test
  void testBucketIsPartitioningWhenTheCatalogDefaultFormatIsIceberg() throws Exception {
    // The common mixed-catalog setup: the catalog defaults to Iceberg and tables inherit it.
    CreatedTable created = createTableWithBucket(ImmutableMap.of(), "iceberg");

    assertBucketPartition(created, 16, "id");
  }

  @Test
  void testBucketIsPartitioningWhenTheTableUsesTheIcebergProvider() throws Exception {
    // USING iceberg reaches the catalog as a `provider` property, which the properties converter
    // turns into table-format; the format hook has to see the converted properties.
    CreatedTable created =
        createTableWithBucket(ImmutableMap.of(TableCatalog.PROP_PROVIDER, "iceberg"), null);

    assertBucketPartition(created, 16, "id");
  }

  @Test
  void testBucketStaysBucketingForAHiveFormatTable() throws Exception {
    // With neither a table format nor a catalog default the table is not in Iceberg format, so
    // the bucket stays what it has always been for Glue tables.
    CreatedTable created = createTableWithBucket(ImmutableMap.of(), null);

    assertHashBucketing(created, 16, "id");
    Assertions.assertEquals(0, created.sortOrders.length, "a plain bucket carries no sort order");
  }

  @Test
  void testMultiColumnBucketStaysBucketingForAHiveFormatTable() throws Exception {
    // CLUSTERED BY (a, b) reaches the catalog as one bucket over two columns. Iceberg rejects
    // that; on a Hive-format table it stays bucketing over both columns, as it always was.
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"a", "b"})},
            ImmutableMap.of(),
            null);

    Assertions.assertEquals(0, created.partitioning.length, "no partitioning may be sent");
    Assertions.assertEquals(Strategy.HASH, created.distribution.strategy());
    Assertions.assertEquals(16, created.distribution.number());
    Assertions.assertEquals(2, created.distribution.expressions().length);
    Assertions.assertArrayEquals(
        new String[] {"a"},
        ((org.apache.gravitino.rel.expressions.NamedReference)
                created.distribution.expressions()[0])
            .fieldName());
    Assertions.assertArrayEquals(
        new String[] {"b"},
        ((org.apache.gravitino.rel.expressions.NamedReference)
                created.distribution.expressions()[1])
            .fieldName());
    Assertions.assertEquals(0, created.sortOrders.length, "no sort order may be sent");
  }

  @Test
  void testExplicitHiveTableFormatBeatsAnIcebergCatalogDefault() throws Exception {
    // The server rejects bucket partitioning for a Hive-format table, so the table's own format
    // has to win over the catalog default.
    CreatedTable created = createTableWithBucket(tableWithFormat("hive"), "iceberg");

    assertHashBucketing(created, 16, "id");
    Assertions.assertEquals(0, created.sortOrders.length, "a plain bucket carries no sort order");
  }

  @Test
  void testSortedBucketIsRejectedForAnIcebergFormatTable() throws Exception {
    // Iceberg has no sorted bucket. As a distribution the server dropped the bucket and kept
    // only the sort order, leaving a table the user asked to bucket unbucketed; it now fails at
    // the create, before anything is sent to Gravitino.
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                createThroughCatalog(
                    new Transform[] {sortedBucket("id", "ts")},
                    tableWithFormat(GlueConstants.TABLE_FORMAT_ICEBERG),
                    null));

    Assertions.assertTrue(error.getMessage().contains("SortedBucketTransform"), error.getMessage());
  }

  @Test
  void testSortedBucketStaysSortedBucketingForAHiveFormatTable() throws Exception {
    CreatedTable created =
        createThroughCatalog(new Transform[] {sortedBucket("id", "ts")}, ImmutableMap.of(), null);

    assertHashBucketing(created, 16, "id");
    Assertions.assertEquals(1, created.sortOrders.length, "the sort order must be kept");
    Assertions.assertArrayEquals(
        new String[] {"ts"}, created.sortOrders[0].expression().references()[0].fieldName());
  }

  @Test
  void testMultiColumnBucketIsForwardedForAnIcebergFormatTable() throws Exception {
    // Iceberg buckets take exactly one column; the server's GlueIcebergTableHelper rejects more.
    // The connector used to send such a bucket as a distribution, which the server drops for an
    // Iceberg table, creating an unpartitioned table; it now sends it as partitioning, which the
    // server rejects.
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"a", "b"})},
            tableWithFormat(GlueConstants.TABLE_FORMAT_ICEBERG),
            null);

    Assertions.assertEquals(1, created.partitioning.length);
    Transforms.BucketTransform bucket =
        Assertions.assertInstanceOf(Transforms.BucketTransform.class, created.partitioning[0]);
    Assertions.assertArrayEquals(new String[][] {{"a"}, {"b"}}, bucket.fieldNames());
    Assertions.assertEquals(16, bucket.numBuckets());
    Assertions.assertEquals(Strategy.NONE, created.distribution.strategy());
    Assertions.assertEquals(0, created.sortOrders.length, "a plain bucket carries no sort order");
  }

  @Test
  void testDefaultTableFormatChangeFromHiveToIcebergUsesCurrentDefault() throws Exception {
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(),
            "hive",
            "iceberg");

    Assertions.assertEquals(1, created.refreshCount);
    assertBucketPartition(created, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withTimeZone(), created.columnType("ts"));
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG, created.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testDefaultTableFormatChangeFromIcebergToHiveUsesCurrentDefault() throws Exception {
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(),
            "iceberg",
            "hive");

    Assertions.assertEquals(1, created.refreshCount);
    assertHashBucketing(created, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withoutTimeZone(), created.columnType("ts"));
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_HIVE, created.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testRemovingDefaultTableFormatConvertsWithHiveRulesInsteadOfStaleIceberg() throws Exception {
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(),
            "iceberg",
            null);

    Assertions.assertEquals(1, created.refreshCount);
    assertHashBucketing(created, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withoutTimeZone(), created.columnType("ts"));
    // The format is left to the server, which may read a default from its own configuration.
    Assertions.assertFalse(
        created.properties.containsKey(GlueConstants.TABLE_FORMAT), created.properties.toString());
  }

  @Test
  void testNonIcebergDefaultTableFormatIsForwardedAsIs() throws Exception {
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(),
            "delta");

    Assertions.assertEquals(1, created.refreshCount);
    assertHashBucketing(created, 16, "id");
    // The connector does not validate the value; the server accepts or rejects it.
    Assertions.assertEquals("delta", created.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testCreateFailsWhenTheCatalogCannotBeRefreshed() throws Exception {
    org.apache.gravitino.rel.TableCatalog gravitinoTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    Catalog client = mock(Catalog.class);
    when(client.asTableCatalog()).thenReturn(gravitinoTableCatalog);
    RuntimeException failure = new RuntimeException("Catalog glue is disabled");
    TestableGlueCatalog catalog =
        new TestableGlueCatalog(client) {
          @Override
          protected Catalog refreshGravitinoCatalog() {
            throw failure;
          }
        };
    setField(
        catalog,
        GravitinoGlueCatalog.class,
        "catalogProperties",
        ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "iceberg"));
    setField(catalog, BaseCatalog.class, "sparkTypeConverter", catalog.defaultTypeConverter());

    RuntimeException thrown =
        Assertions.assertThrows(
            RuntimeException.class,
            () ->
                catalog.createTable(
                    new Transform[] {Expressions.bucket(16, new String[] {"id"})},
                    ImmutableMap.of()));

    // The create does not go ahead with the default captured at initialization.
    Assertions.assertSame(failure, thrown);
    verify(gravitinoTableCatalog, never())
        .createTable(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void testExplicitTableFormatAndProviderSkipCatalogRefresh() throws Exception {
    CreatedTable explicitHive =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            tableWithFormat("hive"),
            "iceberg",
            "iceberg");
    Assertions.assertEquals(0, explicitHive.refreshCount);
    assertHashBucketing(explicitHive, 16, "id");
    Assertions.assertEquals("hive", explicitHive.properties.get(GlueConstants.TABLE_FORMAT));

    CreatedTable usingIceberg =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(TableCatalog.PROP_PROVIDER, "iceberg"),
            "hive",
            "hive");
    Assertions.assertEquals(0, usingIceberg.refreshCount);
    assertBucketPartition(usingIceberg, 16, "id");
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG,
        usingIceberg.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testMultipleBucketsBecomePartitioningForAnIcebergFormatTable() throws Exception {
    CreatedTable created =
        createThroughCatalog(
            new Transform[] {
              Expressions.bucket(16, new String[] {"a"}), Expressions.bucket(8, new String[] {"b"})
            },
            tableWithFormat(GlueConstants.TABLE_FORMAT_ICEBERG),
            null);

    Assertions.assertEquals(2, created.partitioning.length);
    Transforms.BucketTransform first =
        Assertions.assertInstanceOf(Transforms.BucketTransform.class, created.partitioning[0]);
    Assertions.assertEquals(16, first.numBuckets());
    Assertions.assertArrayEquals(new String[][] {{"a"}}, first.fieldNames());
    Transforms.BucketTransform second =
        Assertions.assertInstanceOf(Transforms.BucketTransform.class, created.partitioning[1]);
    Assertions.assertEquals(8, second.numBuckets());
    Assertions.assertArrayEquals(new String[][] {{"b"}}, second.fieldNames());
    Assertions.assertEquals(Strategy.NONE, created.distribution.strategy());
    Assertions.assertEquals(0, created.sortOrders.length);
  }

  @Test
  void testDynamicDefaultTableFormatUpdatesTimestampNtzAndSortedBuckets() throws Exception {
    // Hive -> Iceberg: TIMESTAMP_NTZ becomes supported, and sorted buckets are rejected before RPC.
    CreatedTable ntzOnIceberg =
        createThroughCatalog(
            new StructType()
                .add("id", DataTypes.IntegerType)
                .add("ts_ntz", DataTypes.TimestampNTZType),
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(),
            "hive",
            "iceberg");
    Assertions.assertEquals(1, ntzOnIceberg.refreshCount);
    Assertions.assertEquals(
        Types.TimestampType.withoutTimeZone(), ntzOnIceberg.columnType("ts_ntz"));
    assertBucketPartition(ntzOnIceberg, 16, "id");
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG,
        ntzOnIceberg.properties.get(GlueConstants.TABLE_FORMAT));

    org.apache.gravitino.rel.TableCatalog icebergTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    TestableGlueCatalog switchedToIceberg =
        newTestableGlueCatalog(icebergTableCatalog, "hive", "iceberg");
    IllegalArgumentException sortedError =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                switchedToIceberg.createTable(
                    new Transform[] {sortedBucket("id", "ts")}, ImmutableMap.of()));
    Assertions.assertTrue(
        sortedError.getMessage().contains("SortedBucketTransform"), sortedError.getMessage());
    verify(icebergTableCatalog, never())
        .createTable(any(), any(), any(), any(), any(), any(), any());

    // Iceberg -> Hive: sorted buckets stay Hive bucketing, and TIMESTAMP_NTZ is rejected before
    // RPC.
    CreatedTable sortedOnHive =
        createThroughCatalog(
            new Transform[] {sortedBucket("id", "ts")}, ImmutableMap.of(), "iceberg", "hive");
    Assertions.assertEquals(1, sortedOnHive.refreshCount);
    assertHashBucketing(sortedOnHive, 16, "id");
    Assertions.assertEquals(1, sortedOnHive.sortOrders.length);
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_HIVE, sortedOnHive.properties.get(GlueConstants.TABLE_FORMAT));

    org.apache.gravitino.rel.TableCatalog hiveTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    TestableGlueCatalog switchedToHive =
        newTestableGlueCatalog(hiveTableCatalog, "iceberg", "hive");
    UnsupportedOperationException ntzOnHive =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () ->
                switchedToHive.createTable(
                    new StructType()
                        .add("id", DataTypes.IntegerType)
                        .add("ts_ntz", DataTypes.TimestampNTZType),
                    new Transform[0],
                    ImmutableMap.of()));
    Assertions.assertTrue(
        ntzOnHive.getMessage().contains("Hive does not support 'timestamp_ntz'"),
        ntzOnHive.getMessage());
    verify(hiveTableCatalog, never()).createTable(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  void testLowercaseExplicitTableFormatAndNonIcebergProviderBehavior() throws Exception {
    CreatedTable lowercaseIceberg =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            tableWithFormat("iceberg"),
            "hive",
            "hive");
    Assertions.assertEquals(0, lowercaseIceberg.refreshCount);
    assertBucketPartition(lowercaseIceberg, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withTimeZone(), lowercaseIceberg.columnType("ts"));
    Assertions.assertEquals("iceberg", lowercaseIceberg.properties.get(GlueConstants.TABLE_FORMAT));

    CreatedTable uppercaseIceberg =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            tableWithFormat(GlueConstants.TABLE_FORMAT_ICEBERG),
            "hive",
            "hive");
    Assertions.assertEquals(0, uppercaseIceberg.refreshCount);
    assertBucketPartition(uppercaseIceberg, 16, "id");

    // Non-Iceberg Spark provider (e.g., parquet) does not set table-format, so it inherits the
    // live default-table-format via refresh.
    CreatedTable parquetInheritingIceberg =
        createThroughCatalog(
            new Transform[] {Expressions.bucket(16, new String[] {"id"})},
            ImmutableMap.of(TableCatalog.PROP_PROVIDER, "parquet"),
            "hive",
            "iceberg");
    Assertions.assertEquals(1, parquetInheritingIceberg.refreshCount);
    assertBucketPartition(parquetInheritingIceberg, 16, "id");
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG,
        parquetInheritingIceberg.properties.get(GlueConstants.TABLE_FORMAT));
  }

  @Test
  void testCreateSparkTableUsesIcebergTransformConverterForIcebergTables() {
    Table gravitinoTable =
        createMockGravitinoTable(
            ImmutableMap.of(GlueConstants.TABLE_FORMAT, GlueConstants.TABLE_FORMAT_ICEBERG));
    when(gravitinoTable.partitioning())
        .thenReturn(
            new org.apache.gravitino.rel.expressions.transforms.Transform[] {
              Transforms.bucket(16, new String[] {"id"})
            });
    // Simulate residual Glue StorageDescriptor bucketing + an Iceberg transform sort order: with a
    // Hive converter (supportsBucketPartition=false), SparkTransformConverter would append a
    // duplicate bucket and throw ClassCastException on the FunctionExpression sort order.
    when(gravitinoTable.distribution())
        .thenReturn(
            Distributions.hash(
                16, org.apache.gravitino.rel.expressions.NamedReference.field("id")));
    when(gravitinoTable.sortOrder())
        .thenReturn(new SortOrder[] {SortOrders.ascending(Transforms.day("ts"))});

    SparkTable mockIcebergSparkTable = mock(SparkTable.class);
    when(mockIcebergSparkTable.table()).thenReturn(mock(org.apache.iceberg.Table.class));
    GravitinoGlueCatalog catalog = makeGlueCatalogWithIceberg(new SparkCatalog());

    org.apache.spark.sql.connector.catalog.Table sparkTable =
        catalog.createSparkTable(
            Identifier.of(new String[] {"db"}, "t"),
            gravitinoTable,
            mockIcebergSparkTable,
            mock(HiveTableCatalog.class),
            GluePropertiesConverter.getInstance(),
            new SparkTransformConverter(false),
            catalog.getSparkTypeConverter());

    Transform[] partitioning = sparkTable.partitioning();
    Assertions.assertEquals(1, partitioning.length);
    BucketTransform bucket = Assertions.assertInstanceOf(BucketTransform.class, partitioning[0]);
    Assertions.assertEquals(16, bucket.numBuckets().value());
    Assertions.assertArrayEquals(new String[] {"id"}, bucket.references()[0].fieldNames());
  }

  @Test
  void testNullPropertiesHandledInFormatHooks() throws Exception {
    SparkTransformConverter hiveConverter = gravitinoGlueCatalog.getSparkTransformConverter(null);
    Assertions.assertNotNull(hiveConverter);
    Assertions.assertEquals(
        0,
        hiveConverter.toGravitinoPartitionings(
                new Transform[] {Expressions.bucket(16, new String[] {"id"})})
            .length);

    // The default captured at initialization is not consulted; the create path resolves the
    // current one first.
    setField(
        gravitinoGlueCatalog,
        GravitinoGlueCatalog.class,
        "catalogProperties",
        ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "iceberg"));
    Assertions.assertEquals(
        0,
        gravitinoGlueCatalog
            .getSparkTransformConverter(null)
            .toGravitinoPartitionings(new Transform[] {Expressions.bucket(16, new String[] {"id"})})
            .length);

    Catalog refreshed = mock(Catalog.class);
    when(refreshed.properties())
        .thenReturn(ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "iceberg"));
    TestableGlueCatalog catalog = new TestableGlueCatalog(refreshed);
    Map<String, String> resolved = catalog.resolveTablePropertiesForCreate(null);
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG, resolved.get(GlueConstants.TABLE_FORMAT));

    Catalog withoutDefault = mock(Catalog.class);
    when(withoutDefault.properties()).thenReturn(ImmutableMap.of());
    Assertions.assertNull(
        new TestableGlueCatalog(withoutDefault).resolveTablePropertiesForCreate(null));
  }

  @Test
  @SuppressWarnings("unchecked")
  void testDefaultTableFormatChangeAfterInitializeBypassesCatalogCache() throws Exception {
    String catalogName = "glue_dynamic_default_format";
    org.apache.gravitino.rel.TableCatalog initialIcebergTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    org.apache.gravitino.rel.TableCatalog hiveDefaultTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    org.apache.gravitino.rel.TableCatalog updatedIcebergTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);

    Catalog initialIcebergCatalog =
        mockRelationalGlueCatalog(
            ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "iceberg"),
            initialIcebergTableCatalog);
    Catalog updatedHiveCatalog =
        mockRelationalGlueCatalog(
            ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "hive"), hiveDefaultTableCatalog);
    Catalog updatedIcebergCatalog =
        mockRelationalGlueCatalog(
            ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, "iceberg"),
            updatedIcebergTableCatalog);

    when(mockClient.loadCatalog(catalogName))
        .thenReturn(initialIcebergCatalog, updatedHiveCatalog, updatedIcebergCatalog);

    class CacheBypassGlueCatalog extends GravitinoGlueCatalog {
      @Override
      protected HiveTableCatalog createHiveTableCatalog() {
        return mock(HiveTableCatalog.class);
      }

      void createTable(String tableName, Transform[] transforms, Map<String, String> properties)
          throws Exception {
        createGravitinoTable(
            Identifier.of(new String[] {"db"}, tableName),
            new StructType().add("id", DataTypes.IntegerType).add("ts", DataTypes.TimestampType),
            transforms,
            properties);
      }
    }
    CacheBypassGlueCatalog catalog = new CacheBypassGlueCatalog();
    catalog.initialize(catalogName, CaseInsensitiveStringMap.empty());

    Transform[] bucket = new Transform[] {Expressions.bucket(16, new String[] {"id"})};
    // Switch from Iceberg to Hive after initialize() without clearing the catalog cache.
    catalog.createTable("t_hive", bucket, ImmutableMap.of());

    ArgumentCaptor<Column[]> hiveColumns = ArgumentCaptor.forClass(Column[].class);
    ArgumentCaptor<Map<String, String>> hiveProps = ArgumentCaptor.forClass(Map.class);
    ArgumentCaptor<org.apache.gravitino.rel.expressions.transforms.Transform[]> hivePart =
        ArgumentCaptor.forClass(org.apache.gravitino.rel.expressions.transforms.Transform[].class);
    ArgumentCaptor<Distribution> hiveDist = ArgumentCaptor.forClass(Distribution.class);
    ArgumentCaptor<SortOrder[]> hiveSort = ArgumentCaptor.forClass(SortOrder[].class);
    verify(hiveDefaultTableCatalog)
        .createTable(
            any(),
            hiveColumns.capture(),
            any(),
            hiveProps.capture(),
            hivePart.capture(),
            hiveDist.capture(),
            hiveSort.capture());
    CreatedTable hiveCreated =
        new CreatedTable(
            hiveColumns.getValue(),
            hiveProps.getValue(),
            hivePart.getValue(),
            hiveDist.getValue(),
            hiveSort.getValue(),
            // Not tracked here: this test counts refreshes through loadCatalog below.
            -1);
    assertHashBucketing(hiveCreated, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withoutTimeZone(), hiveCreated.columnType("ts"));
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_HIVE, hiveCreated.properties.get(GlueConstants.TABLE_FORMAT));

    // Switch back from Hive to Iceberg after initialize() without clearing the catalog cache.
    catalog.createTable("t_iceberg", bucket, ImmutableMap.of());

    ArgumentCaptor<Column[]> icebergColumns = ArgumentCaptor.forClass(Column[].class);
    ArgumentCaptor<Map<String, String>> icebergProps = ArgumentCaptor.forClass(Map.class);
    ArgumentCaptor<org.apache.gravitino.rel.expressions.transforms.Transform[]> icebergPart =
        ArgumentCaptor.forClass(org.apache.gravitino.rel.expressions.transforms.Transform[].class);
    ArgumentCaptor<Distribution> icebergDist = ArgumentCaptor.forClass(Distribution.class);
    ArgumentCaptor<SortOrder[]> icebergSort = ArgumentCaptor.forClass(SortOrder[].class);
    verify(updatedIcebergTableCatalog)
        .createTable(
            any(),
            icebergColumns.capture(),
            any(),
            icebergProps.capture(),
            icebergPart.capture(),
            icebergDist.capture(),
            icebergSort.capture());
    CreatedTable icebergCreated =
        new CreatedTable(
            icebergColumns.getValue(),
            icebergProps.getValue(),
            icebergPart.getValue(),
            icebergDist.getValue(),
            icebergSort.getValue(),
            // Not tracked here: this test counts refreshes through loadCatalog below.
            -1);
    assertBucketPartition(icebergCreated, 16, "id");
    Assertions.assertEquals(Types.TimestampType.withTimeZone(), icebergCreated.columnType("ts"));
    Assertions.assertEquals(
        GlueConstants.TABLE_FORMAT_ICEBERG,
        icebergCreated.properties.get(GlueConstants.TABLE_FORMAT));

    verify(initialIcebergTableCatalog, never())
        .createTable(any(), any(), any(), any(), any(), any(), any());
    verify(mockClient, times(3)).loadCatalog(catalogName);
  }

  // -------------------------------------------------------------------------
  // One loadTable must cost one Gravitino round trip: the loadSparkTable hook receives
  // the already-fetched table instead of re-fetching it for Iceberg/Hive routing.
  // -------------------------------------------------------------------------

  @Test
  void testLoadTableFetchesGravitinoTableOnce() throws Exception {
    Catalog client = mock(Catalog.class);
    org.apache.gravitino.rel.TableCatalog gravitinoTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    when(client.asTableCatalog()).thenReturn(gravitinoTableCatalog);
    Table gravitinoTable = createMockGravitinoTable(ImmutableMap.of());
    when(gravitinoTableCatalog.loadTable(any(), any())).thenReturn(gravitinoTable);
    TableCatalog mockSparkCatalog = mock(TableCatalog.class);
    when(mockSparkCatalog.loadTable(any()))
        .thenReturn(mock(org.apache.spark.sql.connector.catalog.Table.class));

    GravitinoGlueCatalog catalog =
        new GravitinoGlueCatalog() {
          {
            sparkCatalog = mockSparkCatalog;
          }

          @Override
          protected Catalog gravitinoCatalog() {
            return client;
          }

          @Override
          protected org.apache.spark.sql.connector.catalog.Table createSparkTable(
              Identifier identifier,
              Table gravitinoTable,
              org.apache.spark.sql.connector.catalog.Table sparkTable,
              TableCatalog sparkHiveCatalog,
              PropertiesConverter propertiesConverter,
              SparkTransformConverter sparkTransformConverter,
              SparkTypeConverter sparkTypeConverter) {
            return sparkTable;
          }
        };

    catalog.loadTable(Identifier.of(new String[] {"db"}, "tbl"));

    verify(gravitinoTableCatalog, times(1)).loadTable(any(), any());
  }

  // -------------------------------------------------------------------------
  // Helper methods
  // -------------------------------------------------------------------------

  private static Transform sortedBucket(String bucketColumn, String sortColumn) {
    return LogicalExpressions.bucket(
        16,
        new NamedReference[] {FieldReference.apply(bucketColumn)},
        new NamedReference[] {FieldReference.apply(sortColumn)});
  }

  private static Map<String, String> tableWithFormat(String format) {
    return ImmutableMap.of(GlueConstants.TABLE_FORMAT, format);
  }

  /** Creates a GravitinoGlueCatalog with the given Iceberg catalog pre-injected. */
  private GravitinoGlueCatalog makeGlueCatalogWithIceberg(SparkCatalog icebergCatalog) {
    return new GravitinoGlueCatalog() {
      {
        icebergGlueCatalog = icebergCatalog;
      }
    };
  }

  /** Asserts the table was sent with one bucket partition over {@code column} and no bucketing. */
  private static void assertBucketPartition(CreatedTable created, int numBuckets, String column) {
    Assertions.assertEquals(1, created.partitioning.length, "bucket must become the partitioning");
    Transforms.BucketTransform bucket =
        Assertions.assertInstanceOf(
            Transforms.BucketTransform.class, created.partitioning[0], "partitioning transform");
    Assertions.assertEquals(numBuckets, bucket.numBuckets());
    Assertions.assertArrayEquals(new String[][] {{column}}, bucket.fieldNames());
    Assertions.assertEquals(
        Strategy.NONE,
        created.distribution.strategy(),
        "the bucket must not also be sent as a distribution");
    Assertions.assertEquals(0, created.sortOrders.length, "a plain bucket carries no sort order");
  }

  /** Asserts the table was sent with no partitioning and one hash bucketing over {@code column}. */
  private static void assertHashBucketing(CreatedTable created, int numBuckets, String column) {
    Assertions.assertEquals(0, created.partitioning.length, "no partitioning may be sent");
    Assertions.assertEquals(Strategy.HASH, created.distribution.strategy());
    Assertions.assertEquals(numBuckets, created.distribution.number());
    Assertions.assertEquals(
        1,
        created.distribution.expressions().length,
        "the bucketing must cover exactly one column");
    Assertions.assertArrayEquals(
        new String[] {column},
        ((org.apache.gravitino.rel.expressions.NamedReference)
                created.distribution.expressions()[0])
            .fieldName());
  }

  /** What the catalog handed to Gravitino's createTable for one table. */
  private static final class CreatedTable {

    private final Column[] columns;
    private final Map<String, String> properties;
    private final org.apache.gravitino.rel.expressions.transforms.Transform[] partitioning;
    private final Distribution distribution;
    private final SortOrder[] sortOrders;
    private final int refreshCount;

    private CreatedTable(
        Column[] columns,
        Map<String, String> properties,
        org.apache.gravitino.rel.expressions.transforms.Transform[] partitioning,
        Distribution distribution,
        SortOrder[] sortOrders,
        int refreshCount) {
      this.columns = columns;
      this.properties = properties;
      this.partitioning = partitioning;
      this.distribution = distribution;
      this.sortOrders = sortOrders;
      this.refreshCount = refreshCount;
    }

    private Type columnType(String name) {
      for (Column column : columns) {
        if (name.equals(column.name())) {
          return column.dataType();
        }
      }
      throw new AssertionError("Missing column " + name);
    }
  }

  private static Catalog mockRelationalGlueCatalog(
      Map<String, String> properties, org.apache.gravitino.rel.TableCatalog tableCatalog) {
    Catalog catalog = mock(Catalog.class);
    when(catalog.type()).thenReturn(Catalog.Type.RELATIONAL);
    when(catalog.provider()).thenReturn("glue");
    when(catalog.properties()).thenReturn(properties);
    when(catalog.asTableCatalog()).thenReturn(tableCatalog);
    when(catalog.supportsSecrets()).thenThrow(new UnsupportedOperationException());
    when(catalog.supportsCredentials()).thenThrow(new UnsupportedOperationException());
    return catalog;
  }

  /**
   * Creates a table with a single {@code bucket(16, id)} transform. See {@link
   * #createThroughCatalog}.
   */
  private CreatedTable createTableWithBucket(
      Map<String, String> tableProperties, @Nullable String catalogDefaultTableFormat)
      throws Exception {
    return createThroughCatalog(
        new Transform[] {Expressions.bucket(16, new String[] {"id"})},
        tableProperties,
        catalogDefaultTableFormat);
  }

  /**
   * Creates a table with the given transforms and returns the columns, properties, partitioning,
   * distribution and sort orders the catalog sent to Gravitino.
   *
   * @param transforms the Spark transforms of the CREATE TABLE
   * @param tableProperties the Spark table properties of the CREATE TABLE; the catalog converts
   *     them to Gravitino properties before its format hooks see them
   * @param catalogDefaultTableFormat the catalog's {@code default-table-format}, or null when the
   *     catalog sets none
   */
  private CreatedTable createThroughCatalog(
      Transform[] transforms,
      Map<String, String> tableProperties,
      @Nullable String catalogDefaultTableFormat)
      throws Exception {
    return createThroughCatalog(
        transforms, tableProperties, catalogDefaultTableFormat, catalogDefaultTableFormat);
  }

  private CreatedTable createThroughCatalog(
      Transform[] transforms,
      Map<String, String> tableProperties,
      @Nullable String initialDefaultTableFormat,
      @Nullable String currentDefaultTableFormat)
      throws Exception {
    return createThroughCatalog(
        new StructType()
            .add("id", DataTypes.IntegerType)
            .add("ts", DataTypes.TimestampType)
            .add("a", DataTypes.IntegerType)
            .add("b", DataTypes.IntegerType),
        transforms,
        tableProperties,
        initialDefaultTableFormat,
        currentDefaultTableFormat);
  }

  @SuppressWarnings("unchecked")
  private CreatedTable createThroughCatalog(
      StructType schema,
      Transform[] transforms,
      Map<String, String> tableProperties,
      @Nullable String initialDefaultTableFormat,
      @Nullable String currentDefaultTableFormat)
      throws Exception {
    org.apache.gravitino.rel.TableCatalog gravitinoTableCatalog =
        mock(org.apache.gravitino.rel.TableCatalog.class);
    TestableGlueCatalog catalog =
        newTestableGlueCatalog(
            gravitinoTableCatalog, initialDefaultTableFormat, currentDefaultTableFormat);

    catalog.createTable(schema, transforms, tableProperties);

    ArgumentCaptor<Column[]> columns = ArgumentCaptor.forClass(Column[].class);
    ArgumentCaptor<Map<String, String>> properties = ArgumentCaptor.forClass(Map.class);
    ArgumentCaptor<org.apache.gravitino.rel.expressions.transforms.Transform[]> partitioning =
        ArgumentCaptor.forClass(org.apache.gravitino.rel.expressions.transforms.Transform[].class);
    ArgumentCaptor<Distribution> distribution = ArgumentCaptor.forClass(Distribution.class);
    ArgumentCaptor<SortOrder[]> sortOrders = ArgumentCaptor.forClass(SortOrder[].class);
    verify(gravitinoTableCatalog)
        .createTable(
            any(),
            columns.capture(),
            any(),
            properties.capture(),
            partitioning.capture(),
            distribution.capture(),
            sortOrders.capture());
    return new CreatedTable(
        columns.getValue(),
        properties.getValue(),
        partitioning.getValue(),
        distribution.getValue(),
        sortOrders.getValue(),
        catalog.refreshCount.get());
  }

  private TestableGlueCatalog newTestableGlueCatalog(
      org.apache.gravitino.rel.TableCatalog gravitinoTableCatalog,
      @Nullable String initialDefaultTableFormat,
      @Nullable String currentDefaultTableFormat)
      throws Exception {
    Map<String, String> currentProperties =
        currentDefaultTableFormat == null
            ? ImmutableMap.of()
            : ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, currentDefaultTableFormat);
    Catalog client = mock(Catalog.class);
    when(client.asTableCatalog()).thenReturn(gravitinoTableCatalog);
    when(client.properties()).thenReturn(currentProperties);

    TestableGlueCatalog catalog = new TestableGlueCatalog(client);
    // initialize() normally fills these two: catalogProperties from the Gravitino catalog, the
    // type converter from the catalog's hook. Setting them directly skips initialize(), not the
    // BaseCatalog constructor: that still needs the catalog manager this class creates in
    // @BeforeEach.
    setField(
        catalog,
        GravitinoGlueCatalog.class,
        "catalogProperties",
        initialDefaultTableFormat == null
            ? ImmutableMap.of()
            : ImmutableMap.of(GlueConstants.DEFAULT_TABLE_FORMAT, initialDefaultTableFormat));
    setField(catalog, BaseCatalog.class, "sparkTypeConverter", catalog.defaultTypeConverter());
    return catalog;
  }

  private static void setField(Object target, Class<?> declaringClass, String name, Object value)
      throws Exception {
    Field field = declaringClass.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  /** A Glue catalog over a mocked Gravitino client, exposing the protected create path. */
  private static class TestableGlueCatalog extends GravitinoGlueCatalog {

    private final Catalog client;
    private final AtomicInteger refreshCount = new AtomicInteger();

    private TestableGlueCatalog(Catalog client) {
      this.client = client;
      this.propertiesConverter = GluePropertiesConverter.getInstance();
      // initialize() stores this catalog-wide converter as well; a create path that reads this
      // field instead of the per-table hook would otherwise fail here with an NPE.
      this.sparkTransformConverter = getSparkTransformConverter();
    }

    @Override
    protected Catalog gravitinoCatalog() {
      return client;
    }

    @Override
    protected Catalog refreshGravitinoCatalog() {
      refreshCount.incrementAndGet();
      return client;
    }

    /** The type converter initialize() would store for a Glue catalog. */
    private SparkTypeConverter defaultTypeConverter() {
      return getSparkTypeConverter();
    }

    private void createTable(Transform[] transforms, Map<String, String> tableProperties)
        throws Exception {
      createTable(
          new StructType()
              .add("id", DataTypes.IntegerType)
              .add("ts", DataTypes.TimestampType)
              .add("a", DataTypes.IntegerType)
              .add("b", DataTypes.IntegerType),
          transforms,
          tableProperties);
    }

    private void createTable(
        StructType schema, Transform[] transforms, Map<String, String> tableProperties)
        throws Exception {
      createGravitinoTable(
          Identifier.of(new String[] {"db"}, "t"), schema, transforms, tableProperties);
    }
  }

  /** Creates a mock Gravitino Table with the given properties. */
  private Table createMockGravitinoTable(java.util.Map<String, String> properties) {
    Table mockTable = mock(Table.class);
    when(mockTable.properties()).thenReturn(new HashMap<>(properties));
    when(mockTable.name()).thenReturn("test_db.test_table");
    when(mockTable.columns())
        .thenReturn(new Column[] {Column.of("id", Types.IntegerType.get(), "id column")});
    return mockTable;
  }
}
