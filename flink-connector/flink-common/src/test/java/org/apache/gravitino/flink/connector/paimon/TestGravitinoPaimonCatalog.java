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
package org.apache.gravitino.flink.connector.paimon;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.TableNotExistException;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.DlfSecretKeyCredential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.OSSSecretKeyCredential;
import org.apache.gravitino.credential.S3SecretKeyCredential;
import org.apache.gravitino.credential.SupportsCredentials;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalog;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for the {@code enrichCatalogTable} hook introduced in {@link BaseCatalog} and its
 * implementation in {@link GravitinoPaimonCatalog}.
 *
 * <p>These tests verify:
 *
 * <ol>
 *   <li>The default {@code BaseCatalog.enrichCatalogTable} is an identity function.
 *   <li>{@code GravitinoPaimonCatalog.enrichCatalogTable} returns the Paimon-native table (i.e. the
 *       result of {@code paimonCatalog.getTable()}) rather than the plain Gravitino {@link
 *       CatalogTable}.
 *   <li>When {@code paimonCatalog.getTable()} throws {@link TableNotExistException} (metadata
 *       out-of-sync), a descriptive {@link CatalogException} is raised.
 *   <li>{@code paimonCatalog.getTable()} is never called when Gravitino auth fails.
 * </ol>
 */
public abstract class TestGravitinoPaimonCatalog {

  protected abstract CatalogCompat catalogCompat();

  private AbstractCatalog mockPaimonCatalog;

  // ---------------------------------------------------------------------------
  // Minimal test double for BaseCatalog — overrides only what's needed
  // ---------------------------------------------------------------------------

  /**
   * Subclass of {@link BaseCatalog} used to test the {@code enrichCatalogTable} default behaviour.
   * All abstract methods delegate to no-ops or mocks; the only interesting thing is the hook.
   */
  private static class TestableBaseCatalog extends BaseCatalog {

    private final CatalogCompat catalogCompat;
    private final AbstractCatalog realCatalog = mock(AbstractCatalog.class);
    private final Catalog gravitinoCatalog = mock(Catalog.class);
    private CatalogBaseTable toFlinkTableResult;
    private CatalogException toFlinkTableException;

    TestableBaseCatalog(CatalogCompat catalogCompat) {
      super(
          "test-catalog",
          Collections.emptyMap(),
          "default",
          PaimonPropertiesConverter.INSTANCE,
          DefaultPartitionConverter.INSTANCE);
      this.catalogCompat = catalogCompat;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return catalogCompat;
    }

    @Override
    protected AbstractCatalog realCatalog() {
      return realCatalog;
    }

    @Override
    protected Catalog catalog() {
      return gravitinoCatalog;
    }

    @Override
    protected CatalogBaseTable toFlinkTable(Table table, ObjectPath tablePath) {
      if (toFlinkTableException != null) {
        throw toFlinkTableException;
      }
      CatalogTable baseTable = (CatalogTable) toFlinkTableResult;
      return enrichCatalogTable(baseTable, tablePath);
    }

    public CatalogBaseTable callEnrichCatalogTable(CatalogTable table, ObjectPath path) {
      return enrichCatalogTable(table, path);
    }
  }

  // ---------------------------------------------------------------------------
  // Minimal test double for GravitinoPaimonCatalog that injects a mock paimonCatalog
  // ---------------------------------------------------------------------------

  /**
   * Extends {@link GravitinoPaimonCatalog} so that tests can inject a mock native catalog via
   * {@link #realCatalog()} and verify cache invalidation and enrichment behavior without a real
   * Paimon environment.
   */
  private static class TestablePaimonCatalog extends GravitinoPaimonCatalog {

    private final AbstractCatalog injectedPaimon;
    private final Catalog injectedCatalog;
    private final CatalogCompat catalogCompat;

    TestablePaimonCatalog(CatalogCompat catalogCompat, AbstractCatalog injectedPaimon) {
      this(catalogCompat, injectedPaimon, null);
    }

    TestablePaimonCatalog(
        CatalogCompat catalogCompat, AbstractCatalog injectedPaimon, Catalog injectedCatalog) {
      // We cannot call super(context, ...) without a real FlinkCatalogFactory, so we use a
      // package-private constructor shim that skips the factory call.  Because we override
      // realCatalog() the parent constructor's catalog reference is never used.
      super(
          new MockCatalogContext("test-paimon", defaultPaimonOptions()),
          "default",
          PaimonPropertiesConverter.INSTANCE,
          DefaultPartitionConverter.INSTANCE);
      this.catalogCompat = catalogCompat;
      this.injectedPaimon = injectedPaimon;
      this.injectedCatalog = injectedCatalog;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return catalogCompat;
    }

    @Override
    protected AbstractCatalog realCatalog() {
      return injectedPaimon;
    }

    @Override
    protected Catalog catalog() {
      return injectedCatalog != null ? injectedCatalog : super.catalog();
    }

    private static Map<String, String> defaultPaimonOptions() {
      Map<String, String> options = new HashMap<>();
      options.put("warehouse", "file:/tmp/test-paimon-warehouse");
      return options;
    }
  }

  private class CapturingPaimonCatalog extends GravitinoPaimonCatalog {

    private final AbstractCatalog innerCatalog = mock(AbstractCatalog.class);
    private final Catalog injectedCatalog;
    private Map<String, String> capturedOptions;
    private org.apache.hadoop.conf.Configuration capturedHadoopConf;

    CapturingPaimonCatalog(Map<String, String> options, Catalog injectedCatalog) {
      super(
          new MockCatalogContext("test-paimon", options),
          "default",
          PaimonPropertiesConverter.INSTANCE,
          DefaultPartitionConverter.INSTANCE);
      this.injectedCatalog = injectedCatalog;
    }

    @Override
    protected CatalogCompat catalogCompat() {
      return TestGravitinoPaimonCatalog.this.catalogCompat();
    }

    @Override
    protected Catalog catalog() {
      return injectedCatalog;
    }

    @Override
    protected AbstractCatalog createInnerCatalog(
        Map<String, String> paimonOptions, org.apache.hadoop.conf.Configuration hadoopConf) {
      capturedOptions = new HashMap<>(paimonOptions);
      capturedHadoopConf = new org.apache.hadoop.conf.Configuration(hadoopConf);
      return innerCatalog;
    }
  }

  @BeforeEach
  void setUp() {
    mockPaimonCatalog = mock(AbstractCatalog.class);
  }

  // ---------------------------------------------------------------------------
  // BaseCatalog default hook: identity function
  // ---------------------------------------------------------------------------

  /**
   * The base implementation must return the same {@link CatalogTable} it receives, unchanged. This
   * ensures existing catalogs (Hive, Iceberg, JDBC) are unaffected by the new hook.
   */
  @Test
  public void testDefaultEnrichCatalogTableIsIdentity() {
    TestableBaseCatalog base = new TestableBaseCatalog(catalogCompat());
    CatalogTable input = mock(CatalogTable.class);
    ObjectPath path = new ObjectPath("db", "tbl");

    CatalogBaseTable result = base.callEnrichCatalogTable(input, path);

    Assertions.assertSame(
        input,
        result,
        "BaseCatalog.enrichCatalogTable must return the input table unchanged by default");
  }

  // ---------------------------------------------------------------------------
  // GravitinoPaimonCatalog: enrichCatalogTable returns Paimon-native table
  // ---------------------------------------------------------------------------

  /**
   * Verifies that {@code GravitinoPaimonCatalog.enrichCatalogTable} ignores the plain {@link
   * CatalogTable} and instead returns whatever {@code paimonCatalog.getTable()} produces.
   *
   * <p>The object returned by {@code paimonCatalog.getTable()} is Paimon's {@code
   * DataCatalogTable}, which carries a non-null {@code CatalogEnvironment}. This is what enables
   * {@code AddPartitionCommitCallback} registration on the write path, fixing the "partitions not
   * visible in {@code SHOW PARTITIONS}" bug.
   */
  @Test
  public void testEnrichCatalogTableReturnsPaimonNativeTable()
      throws TableNotExistException, CatalogException {
    CatalogBaseTable paimonNativeTable = mock(CatalogBaseTable.class);
    ObjectPath path = new ObjectPath("db", "tbl");
    when(mockPaimonCatalog.getTable(path)).thenReturn(paimonNativeTable);

    CatalogTable gravitinoBuiltTable = mock(CatalogTable.class);
    TestablePaimonCatalog cat = new TestablePaimonCatalog(catalogCompat(), mockPaimonCatalog);
    CatalogBaseTable result = cat.enrichCatalogTable(gravitinoBuiltTable, path);

    Assertions.assertSame(
        paimonNativeTable,
        result,
        "enrichCatalogTable must return the Paimon-native DataCatalogTable");
    verify(mockPaimonCatalog).getTable(path);
  }

  // ---------------------------------------------------------------------------
  // Metadata out-of-sync: TableNotExistException → CatalogException
  // ---------------------------------------------------------------------------

  /**
   * When Gravitino confirms the table exists but the underlying Paimon store does not have it,
   * {@code enrichCatalogTable} must throw a descriptive {@link CatalogException} rather than
   * leaking the raw {@link TableNotExistException} from Paimon.
   */
  @Test
  public void testEnrichCatalogTableOutOfSyncThrowsCatalogException()
      throws TableNotExistException {
    ObjectPath path = new ObjectPath("db", "missing_in_paimon");
    when(mockPaimonCatalog.getTable(path))
        .thenThrow(new TableNotExistException("test-paimon", path));

    CatalogTable gravitinoBuiltTable = mock(CatalogTable.class);

    TestablePaimonCatalog cat = new TestablePaimonCatalog(catalogCompat(), mockPaimonCatalog);
    CatalogException ex =
        Assertions.assertThrows(
            CatalogException.class, () -> cat.enrichCatalogTable(gravitinoBuiltTable, path));

    Assertions.assertTrue(
        ex.getMessage().contains("missing_in_paimon"),
        "Exception message should contain the table name for diagnostics");
    Assertions.assertInstanceOf(
        TableNotExistException.class,
        ex.getCause(),
        "Original TableNotExistException should be preserved as the cause");
  }

  // ---------------------------------------------------------------------------
  // paimonCatalog.getTable() must NOT be called when Gravitino auth fails
  // (this contract is enforced by BaseCatalog.getTable(), tested here as a
  //  sanity check via the enrichCatalogTable path)
  // ---------------------------------------------------------------------------

  /**
   * {@code paimonCatalog.getTable()} must never be called if Gravitino auth throws before {@code
   * enrichCatalogTable} is reached. This is enforced by {@link BaseCatalog#getTable} which invokes
   * the hook only after a successful Gravitino {@code loadTable()} call.
   *
   * <p>The test simulates this contract at the unit level by verifying that a direct call to {@code
   * enrichCatalogTable} (the hook itself) does call the inner catalog — confirming the security
   * boundary is in {@link BaseCatalog#getTable}, not in the hook.
   */
  @Test
  public void testGetTableAuthFailureDoesNotCallPaimonCatalog() throws Exception {
    Catalog mockCatalog = mock(Catalog.class);
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    ObjectPath path = new ObjectPath("db", "tbl");
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);
    when(mockTableCatalog.loadTable(any())).thenThrow(new RuntimeException("denied"));

    TestablePaimonCatalog cat =
        new TestablePaimonCatalog(catalogCompat(), mockPaimonCatalog, mockCatalog);

    Assertions.assertThrows(RuntimeException.class, () -> cat.getTable(path));
    verify(mockPaimonCatalog, never()).getTable(any());
  }

  // ---------------------------------------------------------------------------
  // invalidateNativeTableCache: Paimon CachingCatalog is evicted after DDL
  // ---------------------------------------------------------------------------

  /**
   * Verifies that {@code invalidateNativeTableCache} calls {@code Catalog.invalidateTable} on the
   * underlying Paimon inner catalog when {@code paimonCatalog} is a {@link FlinkCatalog}.
   *
   * <p>This ensures that after DDL operations (drop / rename / alter) routed through Gravitino,
   * stale entries in Paimon's {@code CachingCatalog} are evicted so subsequent reads reflect the
   * updated metadata.
   */
  @Test
  public void testInvalidateNativeTableCacheCallsPaimonInvalidate() {
    org.apache.paimon.catalog.Catalog mockInnerCatalog =
        mock(org.apache.paimon.catalog.Catalog.class);
    FlinkCatalog mockFlinkCatalog = mock(FlinkCatalog.class);
    when(mockFlinkCatalog.catalog()).thenReturn(mockInnerCatalog);

    TestablePaimonCatalog cat = new TestablePaimonCatalog(catalogCompat(), mockFlinkCatalog);
    ObjectPath path = new ObjectPath("mydb", "mytable");
    cat.invalidateNativeTableCache(path);

    Identifier expected = Identifier.create("mydb", "mytable");
    verify(mockInnerCatalog).invalidateTable(expected);
  }

  /**
   * Verifies that {@code invalidateNativeTableCache} is a no-op when the underlying catalog is not
   * a {@link FlinkCatalog} (e.g. in tests using a plain {@link AbstractCatalog} mock). No exception
   * should be thrown.
   */
  @Test
  public void testInvalidateNativeTableCacheIsNoOpForNonFlinkCatalog() {
    // mockPaimonCatalog is AbstractCatalog, not FlinkCatalog — must not throw
    TestablePaimonCatalog cat = new TestablePaimonCatalog(catalogCompat(), mockPaimonCatalog);
    Assertions.assertDoesNotThrow(
        () -> cat.invalidateNativeTableCache(new ObjectPath("db", "tbl")));
  }

  /**
   * Verifies that {@link BaseCatalog#getTable(ObjectPath)} preserves hook-thrown CatalogException.
   */
  @Test
  public void testGetTablePreservesCatalogException() {
    TestableBaseCatalog baseCatalog = new TestableBaseCatalog(catalogCompat());
    Catalog mockCatalog = baseCatalog.catalog();
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);
    when(mockTableCatalog.loadTable(any())).thenReturn(mock(Table.class));
    baseCatalog.toFlinkTableResult = mock(CatalogTable.class);
    CatalogException expected = new CatalogException("boom");
    baseCatalog.toFlinkTableException = expected;

    CatalogException actual =
        Assertions.assertThrows(
            CatalogException.class, () -> baseCatalog.getTable(new ObjectPath("db", "tbl")));

    Assertions.assertSame(expected, actual, "CatalogException should be rethrown as-is");
  }

  /** Verifies that successful Paimon alterTable invalidates the native cache. */
  @Test
  @SuppressWarnings("deprecation")
  public void testAlterTableInvalidatesNativeCacheAfterSuccessfulAlter() throws Exception {
    org.apache.paimon.catalog.Catalog mockInnerCatalog =
        mock(org.apache.paimon.catalog.Catalog.class);
    FlinkCatalog mockFlinkCatalog = mock(FlinkCatalog.class);
    when(mockFlinkCatalog.catalog()).thenReturn(mockInnerCatalog);

    Catalog mockCatalog = mock(Catalog.class);
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);

    Table existingTable = mock(Table.class);
    org.apache.gravitino.rel.Column existingColumn =
        org.apache.gravitino.rel.Column.of(
            "id", org.apache.gravitino.rel.types.Types.IntegerType.get());
    when(existingTable.columns())
        .thenReturn(new org.apache.gravitino.rel.Column[] {existingColumn});
    when(existingTable.index()).thenReturn(new Index[0]);
    when(existingTable.properties()).thenReturn(Collections.emptyMap());
    when(existingTable.distribution()).thenReturn(null);
    when(existingTable.partitioning()).thenReturn(Transforms.EMPTY_TRANSFORM);
    when(existingTable.comment()).thenReturn("existing comment");
    when(mockTableCatalog.loadTable(any())).thenReturn(existingTable);

    TestablePaimonCatalog cat =
        new TestablePaimonCatalog(catalogCompat(), mockFlinkCatalog, mockCatalog);
    ObjectPath path = new ObjectPath("mydb", "mytable");
    org.apache.flink.table.api.Schema schema =
        org.apache.flink.table.api.Schema.newBuilder().column("id", DataTypes.INT()).build();
    // The existing table carries an old comment so the alter produces a real TableChange
    // (comment update) rather than a no-op.
    CatalogTable existingFlinkTable =
        catalogCompat()
            .createCatalogTable(
                schema, "old comment", Collections.emptyList(), Collections.emptyMap());
    CatalogTable newTable =
        catalogCompat()
            .createCatalogTable(
                schema, "new comment", Collections.emptyList(), Collections.emptyMap());
    when(mockFlinkCatalog.getTable(path)).thenReturn(existingFlinkTable);

    cat.alterTable(path, newTable, false);

    verify(mockTableCatalog).alterTable(any(), any());
    verify(mockInnerCatalog).invalidateTable(Identifier.create("mydb", "mytable"));
  }

  /**
   * Verifies that a no-op Paimon alterTable (existing and new tables identical) neither forwards
   * the alter to Gravitino nor invalidates the native cache.
   */
  @Test
  @SuppressWarnings("deprecation")
  public void testAlterTableNoOpDoesNotInvalidateNativeCache() throws Exception {
    org.apache.paimon.catalog.Catalog mockInnerCatalog =
        mock(org.apache.paimon.catalog.Catalog.class);
    FlinkCatalog mockFlinkCatalog = mock(FlinkCatalog.class);
    when(mockFlinkCatalog.catalog()).thenReturn(mockInnerCatalog);

    Catalog mockCatalog = mock(Catalog.class);
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);

    Table existingTable = mock(Table.class);
    org.apache.gravitino.rel.Column existingColumn =
        org.apache.gravitino.rel.Column.of(
            "id", org.apache.gravitino.rel.types.Types.IntegerType.get());
    when(existingTable.columns())
        .thenReturn(new org.apache.gravitino.rel.Column[] {existingColumn});
    when(existingTable.index()).thenReturn(new Index[0]);
    when(existingTable.properties()).thenReturn(Collections.emptyMap());
    when(existingTable.distribution()).thenReturn(null);
    when(existingTable.partitioning()).thenReturn(Transforms.EMPTY_TRANSFORM);
    when(existingTable.comment()).thenReturn("same comment");
    when(mockTableCatalog.loadTable(any())).thenReturn(existingTable);

    TestablePaimonCatalog cat =
        new TestablePaimonCatalog(catalogCompat(), mockFlinkCatalog, mockCatalog);
    ObjectPath path = new ObjectPath("mydb", "mytable");
    org.apache.flink.table.api.Schema schema =
        org.apache.flink.table.api.Schema.newBuilder().column("id", DataTypes.INT()).build();
    // The existing table and the alter target share the same comment, so no TableChange is
    // produced and the alter must be skipped.
    CatalogTable sameTable =
        catalogCompat()
            .createCatalogTable(
                schema, "same comment", Collections.emptyList(), Collections.emptyMap());
    when(mockFlinkCatalog.getTable(path)).thenReturn(sameTable);

    cat.alterTable(path, sameTable, false);

    verify(mockTableCatalog, never()).alterTable(any(), any());
    verify(mockInnerCatalog, never()).invalidateTable(any());
  }

  /** Verifies that successful Paimon dropTable invalidates the native cache. */
  @Test
  public void testDropTableInvalidatesNativeCacheAfterSuccessfulPurge() throws Exception {
    org.apache.paimon.catalog.Catalog mockInnerCatalog =
        mock(org.apache.paimon.catalog.Catalog.class);
    FlinkCatalog mockFlinkCatalog = mock(FlinkCatalog.class);
    when(mockFlinkCatalog.catalog()).thenReturn(mockInnerCatalog);

    Catalog mockCatalog = mock(Catalog.class);
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);
    when(mockTableCatalog.purgeTable(any())).thenReturn(true);
    when(mockCatalog.asViewCatalog()).thenThrow(new UnsupportedOperationException("no views"));

    TestablePaimonCatalog cat =
        new TestablePaimonCatalog(catalogCompat(), mockFlinkCatalog, mockCatalog);
    ObjectPath path = new ObjectPath("mydb", "mytable");
    cat.dropTable(path, false);

    Identifier expected = Identifier.create("mydb", "mytable");
    verify(mockTableCatalog).purgeTable(NameIdentifier.of("mydb", "mytable"));
    verify(mockTableCatalog, never()).dropTable(any());
    verify(mockInnerCatalog).invalidateTable(expected);
  }

  /**
   * Verifies that a Paimon dropTable does not fail, and invalidates the native cache, when the
   * request to drop a view of the same name would fail.
   */
  @Test
  public void testDropTableInvalidatesNativeCacheWhenDroppingAViewWouldFail() throws Exception {
    org.apache.paimon.catalog.Catalog mockInnerCatalog =
        mock(org.apache.paimon.catalog.Catalog.class);
    FlinkCatalog mockFlinkCatalog = mock(FlinkCatalog.class);
    when(mockFlinkCatalog.catalog()).thenReturn(mockInnerCatalog);

    Catalog mockCatalog = mock(Catalog.class);
    TableCatalog mockTableCatalog = mock(TableCatalog.class);
    ViewCatalog mockViewCatalog = mock(ViewCatalog.class);
    when(mockCatalog.asTableCatalog()).thenReturn(mockTableCatalog);
    when(mockCatalog.asViewCatalog()).thenReturn(mockViewCatalog);
    when(mockTableCatalog.purgeTable(any())).thenReturn(true);
    when(mockViewCatalog.dropView(any()))
        .thenThrow(new RuntimeException("the request to drop the view failed"));

    TestablePaimonCatalog cat =
        new TestablePaimonCatalog(catalogCompat(), mockFlinkCatalog, mockCatalog);
    ObjectPath path = new ObjectPath("mydb", "mytable");
    cat.dropTable(path, false);

    verify(mockInnerCatalog).invalidateTable(Identifier.create("mydb", "mytable"));
  }

  /** Verifies that Hadoop-prefixed catalog options are moved out of Paimon options. */
  @Test
  public void testOpenMovesFileSystemOptionsToHadoopConf() {
    Catalog mockCatalog = catalogWithCredentials();
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "oss://bucket/path");
    options.put("hadoop." + PaimonConstants.OSS_ACCESS_KEY, "catalog-access-key");
    options.put("hadoop." + PaimonConstants.OSS_SECRET_KEY, "catalog-secret-key");
    options.put("hadoop.fs.oss.endpoint", "oss-endpoint");
    options.put("fs.bos.access.key", "bos-access-key");
    options.put("fs.bos.secret.access.key", "bos-secret-key");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertFalse(
        catalog.capturedOptions.containsKey("hadoop." + PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertFalse(
        catalog.capturedOptions.containsKey("hadoop." + PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("hadoop.fs.oss.endpoint"));
    // Paimon's OSSFileIO reads fs.oss.* only from catalog options, so they must reach it there.
    Assertions.assertEquals("oss-endpoint", catalog.capturedOptions.get("fs.oss.endpoint"));
    Assertions.assertEquals(
        "catalog-access-key", catalog.capturedOptions.get(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertEquals(
        "catalog-secret-key", catalog.capturedOptions.get(PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("fs.bos.access.key"));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("fs.bos.secret.access.key"));
    Assertions.assertEquals(
        "catalog-access-key", catalog.capturedHadoopConf.get(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertEquals(
        "catalog-secret-key", catalog.capturedHadoopConf.get(PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertEquals("oss-endpoint", catalog.capturedHadoopConf.get("fs.oss.endpoint"));
    Assertions.assertEquals("bos-access-key", catalog.capturedHadoopConf.get("fs.bos.access.key"));
    Assertions.assertEquals(
        "bos-secret-key", catalog.capturedHadoopConf.get("fs.bos.secret.access.key"));
  }

  /** Verifies that fs.oss.* options stay out of Paimon options for non-OSS warehouses. */
  @Test
  public void testOpenKeepsOssOptionsOutOfPaimonOptionsForNonOssWarehouse() {
    Catalog mockCatalog = catalogWithCredentials();
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "s3://bucket/path");
    options.put("hadoop." + PaimonConstants.OSS_ACCESS_KEY, "oss-access-key");
    options.put("hadoop." + PaimonConstants.OSS_SECRET_KEY, "oss-secret-key");
    options.put("hadoop.fs.oss.endpoint", "oss-endpoint");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("fs.oss.endpoint"));
    Assertions.assertEquals(
        "oss-access-key", catalog.capturedHadoopConf.get(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertEquals(
        "oss-secret-key", catalog.capturedHadoopConf.get(PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertEquals("oss-endpoint", catalog.capturedHadoopConf.get("fs.oss.endpoint"));
  }

  /** Verifies that vended filesystem credentials are moved to Hadoop configuration. */
  @Test
  public void testOpenMovesStorageCredentialsToHadoopConf() {
    Catalog mockCatalog =
        catalogWithCredentials(
            new S3SecretKeyCredential("s3-key", "s3-secret"),
            new OSSSecretKeyCredential("oss-key", "oss-secret"));
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "oss://bucket/path");
    options.put(PaimonConstants.S3_ACCESS_KEY, "stale-s3-key");
    options.put(PaimonConstants.S3_SECRET_KEY, "stale-s3-secret");
    options.put(PaimonConstants.OSS_ACCESS_KEY, "stale-oss-key");
    options.put(PaimonConstants.OSS_SECRET_KEY, "stale-oss-secret");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.S3_ACCESS_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.S3_SECRET_KEY));
    // Vended OSS keys win over stale catalog values and are handed to Paimon's OSSFileIO.
    Assertions.assertEquals("oss-key", catalog.capturedOptions.get(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertEquals(
        "oss-secret", catalog.capturedOptions.get(PaimonConstants.OSS_SECRET_KEY));
    Assertions.assertEquals("s3-key", catalog.capturedHadoopConf.get("fs.s3a.access.key"));
    Assertions.assertEquals("s3-secret", catalog.capturedHadoopConf.get("fs.s3a.secret.key"));
    Assertions.assertEquals(
        "oss-key", catalog.capturedHadoopConf.get(PaimonConstants.OSS_ACCESS_KEY));
    Assertions.assertEquals(
        "oss-secret", catalog.capturedHadoopConf.get(PaimonConstants.OSS_SECRET_KEY));
  }

  /** Verifies that Paimon native storage options are moved to Hadoop configuration. */
  @Test
  public void testOpenMovesPaimonStorageOptionsToHadoopConf() {
    Catalog mockCatalog = catalogWithCredentials();
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "s3://bucket/path");
    options.put(PaimonConstants.S3_ENDPOINT, "s3-endpoint");
    options.put(PaimonConstants.S3_ACCESS_KEY, "s3-key");
    options.put(PaimonConstants.S3_SECRET_KEY, "s3-secret");
    options.put("s3.access.key", "s3-key-alias");
    options.put("s3.secret.key", "s3-secret-alias");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.S3_ENDPOINT));
    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.S3_ACCESS_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey(PaimonConstants.S3_SECRET_KEY));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("s3.access.key"));
    Assertions.assertFalse(catalog.capturedOptions.containsKey("s3.secret.key"));
    Assertions.assertEquals("s3-endpoint", catalog.capturedHadoopConf.get("fs.s3a.endpoint"));
    Assertions.assertEquals("s3-key", catalog.capturedHadoopConf.get("fs.s3a.access.key"));
    Assertions.assertEquals("s3-secret", catalog.capturedHadoopConf.get("fs.s3a.secret.key"));
  }

  /** Verifies that JDBC backend credentials remain Paimon catalog options. */
  @Test
  public void testOpenKeepsJdbcCredentialsInPaimonOptions() {
    Catalog mockCatalog = catalogWithCredentials(new JdbcCredential("jdbc-user", "jdbc-password"));
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "file:/tmp/test-paimon-warehouse");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertEquals(
        "jdbc-user", catalog.capturedOptions.get(PaimonConstants.PAIMON_JDBC_USER));
    Assertions.assertEquals(
        "jdbc-password", catalog.capturedOptions.get(PaimonConstants.PAIMON_JDBC_PASSWORD));
  }

  /** Verifies that DLF backend credentials remain Paimon catalog options. */
  @Test
  public void testOpenKeepsDlfCredentialsInPaimonOptions() {
    Catalog mockCatalog =
        catalogWithCredentials(new DlfSecretKeyCredential("dlf-ak", "dlf-sk", "dlf-token"));
    Map<String, String> options = new HashMap<>();
    options.put("warehouse", "file:/tmp/test-paimon-warehouse");

    CapturingPaimonCatalog catalog = new CapturingPaimonCatalog(options, mockCatalog);
    catalog.open();

    Assertions.assertEquals(
        "dlf-ak", catalog.capturedOptions.get(PaimonConstants.PAIMON_DLF_ACCESS_KEY_ID));
    Assertions.assertEquals(
        "dlf-sk", catalog.capturedOptions.get(PaimonConstants.PAIMON_DLF_ACCESS_KEY_SECRET));
    Assertions.assertEquals(
        "dlf-token", catalog.capturedOptions.get(PaimonConstants.PAIMON_DLF_SECURITY_TOKEN));
  }

  private static Catalog catalogWithCredentials(Credential... credentials) {
    Catalog catalog = mock(Catalog.class);
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(catalog.supportsCredentials()).thenReturn(supportsCredentials);
    when(supportsCredentials.getCredentials()).thenReturn(credentials);
    return catalog;
  }

  // ---------------------------------------------------------------------------
  // Helper: minimal CatalogFactory.Context implementation for constructor
  // ---------------------------------------------------------------------------

  private static class MockCatalogContext implements CatalogFactory.Context {
    private final String name;
    private final Map<String, String> options;

    MockCatalogContext(String name, Map<String, String> options) {
      this.name = name;
      this.options = options;
    }

    @Override
    public String getName() {
      return name;
    }

    @Override
    public Map<String, String> getOptions() {
      return options;
    }

    @Override
    public ReadableConfig getConfiguration() {
      return Configuration.fromMap(options);
    }

    @Override
    public ClassLoader getClassLoader() {
      return Thread.currentThread().getContextClassLoader();
    }
  }
}
