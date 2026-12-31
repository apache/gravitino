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
package org.apache.gravitino.iceberg.common.utils;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.iceberg.common.IcebergConfig;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

/** Tests for {@link IcebergTableLocationResolver}. */
class TestIcebergTableLocationResolver {

  private static final Namespace NAMESPACE = Namespace.of("ns");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));

  @Test
  void testExtractStorageLocationsDeduplicatesNormalizedPaths() {
    List<String> locations =
        IcebergTableLocationResolver.extractStorageLocations(
            "file:///warehouse/t1/",
            Map.of(
                TableProperties.WRITE_DATA_LOCATION,
                "file:/warehouse/t1",
                TableProperties.WRITE_METADATA_LOCATION,
                "file:/warehouse/custom_meta"));
    Assertions.assertEquals(
        List.of("file:///warehouse/t1/", "file:/warehouse/custom_meta"), locations);
  }

  @Test
  void testExistingTableWithCustomWritePathsDetectedOnJdbcCatalog(@TempDir Path dir)
      throws Exception {
    String customDataPath = dir.resolve("custom_data").toUri().toString();
    String customMetaPath = dir.resolve("custom_meta").toUri().toString();
    String tableLocation = dir.resolve("warehouse/ns/secret").toUri().toString();
    TableIdentifier secret = TableIdentifier.of(NAMESPACE, "secret");
    TableIdentifier target = TableIdentifier.of(NAMESPACE, "attacker");

    try (IcebergCatalogWrapper wrapper = newJdbcCatalog(dir)) {
      wrapper.createNamespace(CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build());
      var created =
          wrapper.createTable(
              NAMESPACE,
              CreateTableRequest.builder()
                  .withName(secret.name())
                  .withSchema(SCHEMA)
                  .withLocation(tableLocation)
                  .setProperties(
                      new HashMap<>(
                          Map.of(
                              TableProperties.WRITE_DATA_LOCATION,
                              customDataPath,
                              TableProperties.WRITE_METADATA_LOCATION,
                              customMetaPath)))
                  .build());

      // New table overlapping the existing table's custom write.data.path via location or
      // write.data.path must be detected.
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, customDataPath));
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(
              wrapper, target, customDataPath + "/sub"));

      // New table overlapping the existing table's base location must still be detected even when
      // write.metadata.path moved the metadata pointer outside tableLocation.
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, tableLocation));

      // New table overlapping the existing table's custom write.metadata.path must be detected.
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, customMetaPath));

      // Exact registration pointer match still works without re-reading metadata.
      IcebergCatalogWrapper spyWrapper = Mockito.spy(wrapper);
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findSourceTables(
              spyWrapper, target, created.metadataLocation(), created.tableMetadata()));
      verify(spyWrapper, never()).loadTableMetadata(any());

      // Unrelated path returns empty and uses the cached effective roots without re-reading
      // metadata on subsequent checks.
      String unrelated = dir.resolve("unrelated").toUri().toString();
      Assertions.assertTrue(
          IcebergTableLocationResolver.findOverlappingTables(spyWrapper, target, unrelated)
              .isEmpty());
      verify(spyWrapper, never()).loadTableMetadata(any());
    }
  }

  @Test
  void testExistingTableWithCustomWritePathsDetectedOnMemoryCatalog(@TempDir Path dir)
      throws Exception {
    String customDataPath = dir.resolve("mem_custom_data").toUri().toString();
    String customMetaPath = dir.resolve("mem_custom_meta").toUri().toString();
    String tableLocation = dir.resolve("warehouse/ns/secret").toUri().toString();
    TableIdentifier secret = TableIdentifier.of(NAMESPACE, "secret");
    TableIdentifier target = TableIdentifier.of(NAMESPACE, "attacker");

    try (IcebergCatalogWrapper wrapper = newMemoryCatalog(dir)) {
      wrapper.createNamespace(CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build());
      wrapper.createTable(
          NAMESPACE,
          CreateTableRequest.builder()
              .withName(secret.name())
              .withSchema(SCHEMA)
              .withLocation(tableLocation)
              .setProperties(
                  new HashMap<>(
                      Map.of(
                          TableProperties.WRITE_DATA_LOCATION,
                          customDataPath,
                          TableProperties.WRITE_METADATA_LOCATION,
                          customMetaPath)))
              .build());

      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, customDataPath));
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, customMetaPath));
      Assertions.assertEquals(
          List.of(secret),
          IcebergTableLocationResolver.findOverlappingTables(wrapper, target, tableLocation));
    }
  }

  @Test
  void testSingleDiscoveryPassAcrossMultipleDistinctPathsForBulkAndFallback() {
    TableIdentifier target = TableIdentifier.of("mine", "copy");
    TableIdentifier sourceA = TableIdentifier.of("other", "a");
    TableIdentifier sourceB = TableIdentifier.of("other", "b");
    List<String> requested =
        List.of("s3://bucket/path_a", "s3://bucket/path_b", "s3://bucket/path_c");

    // Bulk enumeration path: allTableMetadataLocations() is invoked once for all 3 paths.
    IcebergCatalogWrapper bulkCatalog = mock(IcebergCatalogWrapper.class);
    when(bulkCatalog.getAllTableMetadataLocations())
        .thenReturn(
            Optional.of(
                Map.of(
                    sourceA,
                    "s3://bucket/path_a/metadata/v1.json",
                    sourceB,
                    "s3://bucket/other_b/metadata/v1.json")));
    when(bulkCatalog.loadTableMetadata(sourceB))
        .thenReturn(
            TableMetadata.newTableMetadata(
                SCHEMA,
                PartitionSpec.unpartitioned(),
                "s3://bucket/other_b",
                Map.of(TableProperties.WRITE_DATA_LOCATION, "s3://bucket/path_b")));

    List<TableIdentifier> bulkFound =
        IcebergTableLocationResolver.findOverlappingTables(bulkCatalog, target, requested, null);
    Assertions.assertEquals(Set.of(sourceA, sourceB), Set.copyOf(bulkFound));
    verify(bulkCatalog, times(1)).getAllTableMetadataLocations();
    verify(bulkCatalog, never()).loadTableMetadata(sourceA);
    verify(bulkCatalog, times(1)).loadTableMetadata(sourceB);

    // Fallback namespace-scan path: listNamespace() is invoked once for all 3 paths.
    IcebergCatalogWrapper scanCatalog = mock(IcebergCatalogWrapper.class);
    Namespace ns = Namespace.of("other");
    ListNamespacesResponse rootNs = mock(ListNamespacesResponse.class);
    when(rootNs.namespaces()).thenReturn(List.of(ns));
    ListNamespacesResponse emptyNs = mock(ListNamespacesResponse.class);
    when(emptyNs.namespaces()).thenReturn(Collections.emptyList());
    ListTablesResponse nsTables = mock(ListTablesResponse.class);
    when(nsTables.identifiers()).thenReturn(List.of(sourceA, sourceB));

    when(scanCatalog.listNamespace(Namespace.empty())).thenReturn(rootNs);
    when(scanCatalog.listNamespace(ns)).thenReturn(emptyNs);
    when(scanCatalog.listTable(ns)).thenReturn(nsTables);
    when(scanCatalog.getTableMetadataLocation(sourceA))
        .thenReturn(Optional.of("s3://bucket/path_a/metadata/v1.json"));
    when(scanCatalog.getTableMetadataLocation(sourceB)).thenReturn(Optional.empty());
    when(scanCatalog.loadTableMetadata(sourceB))
        .thenReturn(
            TableMetadata.newTableMetadata(
                SCHEMA,
                PartitionSpec.unpartitioned(),
                "s3://bucket/other_b",
                Map.of(TableProperties.WRITE_METADATA_LOCATION, "s3://bucket/path_c")));

    List<TableIdentifier> scanFound =
        IcebergTableLocationResolver.findOverlappingTables(scanCatalog, target, requested, null);
    Assertions.assertEquals(Set.of(sourceA, sourceB), Set.copyOf(scanFound));
    verify(scanCatalog, times(1)).listNamespace(Namespace.empty());
    verify(scanCatalog, times(1)).listTable(ns);
    verify(scanCatalog, never()).loadTableMetadata(sourceA);
    verify(scanCatalog, times(1)).loadTableMetadata(sourceB);
  }

  private static IcebergCatalogWrapper newJdbcCatalog(Path dir) {
    return new IcebergCatalogWrapper(
        new IcebergConfig(
            Map.of(
                "catalog-backend",
                "jdbc",
                "uri",
                "jdbc:sqlite:" + dir.resolve("catalog.db"),
                "jdbc-driver",
                "org.sqlite.JDBC",
                "warehouse",
                dir.resolve("warehouse").toUri().toString())));
  }

  private static IcebergCatalogWrapper newMemoryCatalog(Path dir) {
    return new IcebergCatalogWrapper(
        new IcebergConfig(
            Map.of(
                "catalog-backend",
                "memory",
                "warehouse",
                dir.resolve("warehouse").toUri().toString())));
  }
}
