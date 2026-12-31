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
package org.apache.gravitino.stats.storage;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.stats.PartitionRange;
import org.apache.gravitino.stats.PartitionStatisticsModification;
import org.apache.gravitino.stats.PartitionStatisticsUpdate;
import org.apache.gravitino.stats.StatisticValue;
import org.apache.gravitino.stats.StatisticValues;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestLancePartitionStatisticStorage {

  private static final String METALAKE = "metalake";
  private static final String PARTITION = "target";
  private static final MetadataObject TABLE =
      MetadataObjects.of(List.of("catalog", "schema", "table"), MetadataObject.Type.TABLE);

  @TempDir private Path temporaryDirectory;

  @Test
  void testReplaceStatisticLeavesOneRowPerKey() throws Exception {
    EntityStore previousStore = setTestEntityStore();
    try (LancePartitionStatisticStorage storage =
        new LancePartitionStatisticStorage(
            Map.of(
                "location", temporaryDirectory.toString(),
                "maxRowsPerFile", "1",
                "maxBytesPerFile", "1024",
                "maxRowsPerGroup", "1"))) {
      writePartition(
          storage,
          Map.of("updated", StatisticValues.longValue(10), "kept", StatisticValues.longValue(20)));
      writePartition(storage, Map.of("updated", StatisticValues.longValue(30)));

      Assertions.assertEquals(Map.of("updated", 30L, "kept", 20L), readPartition(storage));
    } finally {
      restoreEntityStore(previousStore);
    }
  }

  @Test
  void testConcurrentReplacementKeepsCompletePartitionVisible() throws Exception {
    EntityStore previousStore = setTestEntityStore();
    Map<String, String> properties = Map.of("location", temporaryDirectory.toString());
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch serializationStarted = new CountDownLatch(1);
    CountDownLatch resumeWriter = new CountDownLatch(1);
    StatisticValue<String> delayedValue = spy(StatisticValues.stringValue("last"));
    doAnswer(
            invocation -> {
              serializationStarted.countDown();
              Assertions.assertTrue(resumeWriter.await(15, TimeUnit.SECONDS));
              return invocation.callRealMethod();
            })
        .when(delayedValue)
        .value();

    try (LancePartitionStatisticStorage writer = new LancePartitionStatisticStorage(properties);
        LancePartitionStatisticStorage other = new LancePartitionStatisticStorage(properties)) {
      writePartition(
          other,
          Map.of(
              "text", StatisticValues.stringValue("old"), "version", StatisticValues.longValue(0)));
      Future<?> pending =
          executor.submit(
              () -> {
                writePartition(
                    writer, Map.of("text", delayedValue, "version", StatisticValues.longValue(2)));
                return null;
              });
      try {
        // The first writer opened its snapshot and is preparing the update.
        Assertions.assertTrue(serializationStarted.await(15, TimeUnit.SECONDS));
        Assertions.assertEquals(Map.of("text", "old", "version", 0L), readPartition(other));
        writePartition(
            other,
            Map.of(
                "text",
                StatisticValues.stringValue("middle"),
                "version",
                StatisticValues.longValue(1)));
        Assertions.assertEquals(Map.of("text", "middle", "version", 1L), readPartition(other));
      } finally {
        resumeWriter.countDown();
        pending.get(20, TimeUnit.SECONDS);
      }
      Assertions.assertEquals(Map.of("text", "last", "version", 2L), readPartition(other));
    } finally {
      executor.shutdownNow();
      restoreEntityStore(previousStore);
    }
  }

  @Test
  void testSerializationFailureLeavesPreviousValueAndReleasesBuffers() throws Exception {
    EntityStore previousStore = setTestEntityStore();
    StatisticValue<String> badValue = spy(StatisticValues.stringValue("invalid"));
    doAnswer(
            invocation -> {
              throw new IllegalStateException("Cannot serialize test value");
            })
        .when(badValue)
        .value();
    try (LancePartitionStatisticStorage storage =
        new LancePartitionStatisticStorage(Map.of("location", temporaryDirectory.toString()))) {
      writePartition(storage, Map.of("value", StatisticValues.stringValue("original")));
      RuntimeException failure =
          Assertions.assertThrows(
              RuntimeException.class, () -> writePartition(storage, Map.of("value", badValue)));
      Assertions.assertTrue(
          failure.getCause().getMessage().contains("Cannot serialize test value"));
      Assertions.assertEquals(Map.of("value", "original"), readPartition(storage));
    } finally {
      restoreEntityStore(previousStore);
    }
  }

  private static EntityStore setTestEntityStore() throws Exception {
    EntityStore previousStore =
        (EntityStore) FieldUtils.readField(GravitinoEnv.getInstance(), "entityStore", true);
    EntityStore entityStore = mock(EntityStore.class);
    TableEntity tableEntity = mock(TableEntity.class);
    when(entityStore.get(any(), any(), any())).thenReturn(tableEntity);
    when(tableEntity.id()).thenReturn(1L);
    restoreEntityStore(entityStore);
    return previousStore;
  }

  private static void restoreEntityStore(EntityStore store) throws IllegalAccessException {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", store, true);
  }

  private static void writePartition(
      LancePartitionStatisticStorage storage, Map<String, StatisticValue<?>> statistics)
      throws IOException {
    storage.updateStatistics(
        METALAKE,
        List.of(
            MetadataObjectStatisticsUpdate.of(
                TABLE, List.of(PartitionStatisticsModification.update(PARTITION, statistics)))));
  }

  private static Map<String, Object> readPartition(LancePartitionStatisticStorage storage)
      throws IOException {
    List<PersistedPartitionStatistics> partitions =
        storage.listStatistics(
            METALAKE,
            TABLE,
            PartitionRange.between(
                PARTITION,
                PartitionRange.BoundType.CLOSED,
                PARTITION,
                PartitionRange.BoundType.CLOSED));
    Assertions.assertEquals(1, partitions.size());
    // toMap also detects duplicate rows for a statistic name.
    return partitions.get(0).statistics().stream()
        .collect(
            Collectors.toMap(PersistedStatistic::name, statistic -> statistic.value().value()));
  }

  @Test
  public void testLancePartitionStatisticStorage() throws Exception {
    PartitionStatisticStorageFactory factory = new LancePartitionStatisticStorageFactory();

    // Prepare table entity
    String metalakeName = "metalake";
    String catalogName = "catalog";
    String schemaName = "schema";
    String tableName = "table";

    MetadataObject metadataObject =
        MetadataObjects.of(
            Lists.newArrayList(catalogName, schemaName, tableName), MetadataObject.Type.TABLE);

    EntityStore entityStore = mock(EntityStore.class);
    TableEntity tableEntity = mock(TableEntity.class);
    when(entityStore.get(any(), any(), any())).thenReturn(tableEntity);
    when(tableEntity.id()).thenReturn(1L);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", entityStore, true);

    String location = Files.createTempDirectory("lance_stats_test").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put("location", location);

    LancePartitionStatisticStorage storage =
        (LancePartitionStatisticStorage) factory.create(properties);

    int count = 100;
    int partitions = 10;
    Map<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> originData =
        generateData(metadataObject, count, partitions);
    Map<MetadataObject, List<PartitionStatisticsUpdate>> statisticsToUpdate =
        convertData(originData);

    List<MetadataObjectStatisticsUpdate> objectUpdates = Lists.newArrayList();
    for (Map.Entry<MetadataObject, List<PartitionStatisticsUpdate>> entry :
        statisticsToUpdate.entrySet()) {
      MetadataObject metadata = entry.getKey();
      List<PartitionStatisticsUpdate> updates = entry.getValue();
      objectUpdates.add(MetadataObjectStatisticsUpdate.of(metadata, updates));
    }
    storage.updateStatistics(metalakeName, objectUpdates);

    String fromPartitionName =
        "partition" + String.format("%0" + String.valueOf(partitions).length() + "d", 0);
    String toPartitionName =
        "partition" + String.format("%0" + String.valueOf(partitions).length() + "d", 1);

    List<PersistedPartitionStatistics> listedStats =
        storage.listStatistics(
            metalakeName,
            metadataObject,
            PartitionRange.between(
                fromPartitionName,
                PartitionRange.BoundType.CLOSED,
                toPartitionName,
                PartitionRange.BoundType.OPEN));
    Assertions.assertEquals(1, listedStats.size());

    String targetPartitionName = "partition00";
    for (PersistedPartitionStatistics persistStat : listedStats) {
      String partitionName = persistStat.partitionName();
      List<PersistedStatistic> stats = persistStat.statistics();
      Assertions.assertEquals(targetPartitionName, partitionName);
      Assertions.assertEquals(10, stats.size());

      for (PersistedStatistic statistic : stats) {
        String statisticName = statistic.name();
        StatisticValue<?> statisticValue = statistic.value();

        Assertions.assertTrue(
            originData.get(metadataObject).get(targetPartitionName).containsKey(statisticName));
        Assertions.assertEquals(
            originData.get(metadataObject).get(targetPartitionName).get(statisticName).value(),
            statisticValue.value());
        Assertions.assertNotNull(statistic.auditInfo());
      }
    }

    // Drop one statistic from partition00
    List<MetadataObjectStatisticsDrop> tableStatisticsToDrop =
        Lists.newArrayList(
            MetadataObjectStatisticsDrop.of(
                metadataObject,
                Lists.newArrayList(
                    PartitionStatisticsModification.drop(
                        targetPartitionName, Lists.newArrayList("statistic0")))));

    storage.dropStatistics(metalakeName, tableStatisticsToDrop);

    listedStats =
        storage.listStatistics(
            metalakeName,
            metadataObject,
            PartitionRange.between(
                fromPartitionName,
                PartitionRange.BoundType.CLOSED,
                toPartitionName,
                PartitionRange.BoundType.OPEN));
    Assertions.assertEquals(1, listedStats.size());

    for (PersistedPartitionStatistics partitionStat : listedStats) {
      String partitionName = partitionStat.partitionName();
      List<PersistedStatistic> stats = partitionStat.statistics();
      Assertions.assertEquals(targetPartitionName, partitionName);
      Assertions.assertEquals(9, stats.size());

      for (PersistedStatistic statistic : stats) {
        String statisticName = statistic.name();
        StatisticValue<?> statisticValue = statistic.value();

        Assertions.assertTrue(
            originData.get(metadataObject).get(targetPartitionName).containsKey(statisticName));
        Assertions.assertEquals(
            originData.get(metadataObject).get(targetPartitionName).get(statisticName).value(),
            statisticValue.value());
        Assertions.assertNotNull(statistic.auditInfo());
      }

      // Drop one statistics from partition01 and partition02
      tableStatisticsToDrop =
          Lists.newArrayList(
              MetadataObjectStatisticsDrop.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.drop(
                          "partition01", Lists.newArrayList("statistic1")),
                      PartitionStatisticsModification.drop(
                          "partition02", Lists.newArrayList("statistic2")))));
      storage.dropStatistics(metalakeName, tableStatisticsToDrop);

      listedStats =
          storage.listStatistics(
              metalakeName,
              metadataObject,
              PartitionRange.between(
                  fromPartitionName,
                  PartitionRange.BoundType.CLOSED,
                  "partition03",
                  PartitionRange.BoundType.OPEN));
      Assertions.assertEquals(3, listedStats.size());
      for (PersistedPartitionStatistics persistPartStat : listedStats) {
        stats = persistPartStat.statistics();
        Assertions.assertEquals(9, stats.size());
        for (PersistedStatistic statistic : stats) {
          partitionName = persistPartStat.partitionName();
          String statisticName = statistic.name();
          StatisticValue<?> statisticValue = statistic.value();

          Assertions.assertTrue(
              originData.get(metadataObject).get(partitionName).containsKey(statisticName));
          Assertions.assertEquals(
              originData.get(metadataObject).get(partitionName).get(statisticName).value(),
              statisticValue.value());
          Assertions.assertNotNull(statistic.auditInfo());
        }
      }
    }

    FileUtils.deleteDirectory(new File(location + "/" + tableEntity.id() + ".lance"));
    storage.close();
  }

  @Test
  public void testExceedMaxStatisticsPerUpdateLimit() throws Exception {
    PartitionStatisticStorageFactory factory = new LancePartitionStatisticStorageFactory();

    String metalakeName = "metalake";
    String catalogName = "catalog";
    String schemaName = "schema";
    String tableName = "table";

    MetadataObject metadataObject =
        MetadataObjects.of(
            Lists.newArrayList(catalogName, schemaName, tableName), MetadataObject.Type.TABLE);

    EntityStore entityStore = mock(EntityStore.class);
    TableEntity tableEntity = mock(TableEntity.class);
    when(entityStore.get(any(), any(), any())).thenReturn(tableEntity);
    when(tableEntity.id()).thenReturn(101L);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", entityStore, true);

    String location = Files.createTempDirectory("lance_stats_exceed_test").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put("location", location);
    // Default limit is 100, generate 101 statistics to exceed the limit

    LancePartitionStatisticStorage storage =
        (LancePartitionStatisticStorage) factory.create(properties);

    try {
      // Generate 101 statistics which exceeds the default limit of 100
      int count = 101;
      Map<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> originData =
          generateData(metadataObject, count, 1);
      Map<MetadataObject, List<PartitionStatisticsUpdate>> statisticsToUpdate =
          convertData(originData);

      List<MetadataObjectStatisticsUpdate> objectUpdates = Lists.newArrayList();
      for (Map.Entry<MetadataObject, List<PartitionStatisticsUpdate>> entry :
          statisticsToUpdate.entrySet()) {
        objectUpdates.add(MetadataObjectStatisticsUpdate.of(entry.getKey(), entry.getValue()));
      }

      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () -> storage.updateStatistics(metalakeName, objectUpdates));
      Assertions.assertTrue(exception.getMessage().contains("exceeds the maximum limit"));
    } finally {
      FileUtils.deleteDirectory(new File(location + "/" + tableEntity.id() + ".lance"));
      storage.close();
    }
  }

  @Test
  public void testInvalidMaxStatisticsPerUpdateConfiguration() throws Exception {
    String location = Files.createTempDirectory("lance_stats_invalid_config_test").toString();

    try {
      // Test that zero value throws an exception
      Map<String, String> properties = Maps.newHashMap();
      properties.put("location", location);
      properties.put("maxStatisticsPerUpdate", "0");

      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> new LancePartitionStatisticStorage(properties));
      Assertions.assertTrue(
          exception.getMessage().contains("maxStatisticsPerUpdate must be positive"));

      // Test that negative value throws an exception
      properties.put("maxStatisticsPerUpdate", "-1");

      exception =
          Assertions.assertThrows(
              IllegalArgumentException.class, () -> new LancePartitionStatisticStorage(properties));
      Assertions.assertTrue(
          exception.getMessage().contains("maxStatisticsPerUpdate must be positive"));
    } finally {
      FileUtils.deleteDirectory(new File(location));
    }
  }

  private Map<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> generateData(
      MetadataObject metadataObject, int count, int partitions) {
    Map<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> statisticsToUpdate =
        Maps.newHashMap();
    for (int index = 0; index < count; index++) {
      String partitionName =
          "partition"
              + String.format("%0" + String.valueOf(partitions).length() + "d", index % partitions);
      statisticsToUpdate
          .computeIfAbsent(metadataObject, k -> Maps.newHashMap())
          .computeIfAbsent(partitionName, kp -> Maps.newHashMap())
          .put("statistic" + index, StatisticValues.stringValue("value" + index));
    }
    return statisticsToUpdate;
  }

  private static Map<MetadataObject, List<PartitionStatisticsUpdate>> convertData(
      Map<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> statisticsToUpdate) {
    Map<MetadataObject, List<PartitionStatisticsUpdate>> newData = Maps.newHashMap();
    for (Map.Entry<MetadataObject, Map<String, Map<String, StatisticValue<?>>>> tableStatistic :
        statisticsToUpdate.entrySet()) {
      List<PartitionStatisticsUpdate> list = Lists.newArrayList();
      newData.put(tableStatistic.getKey(), list);
      for (Map.Entry<String, Map<String, StatisticValue<?>>> partitionStatistic :
          tableStatistic.getValue().entrySet()) {
        String partitionName = partitionStatistic.getKey();
        Map<String, StatisticValue<?>> stats = partitionStatistic.getValue();
        PartitionStatisticsUpdate update =
            PartitionStatisticsModification.update(partitionName, stats);
        list.add(update);
      }
    }
    return newData;
  }

  @Test
  public void testDropStatisticsWithQuoteInPartitionAndStatisticName() throws Exception {
    PartitionStatisticStorageFactory factory = new LancePartitionStatisticStorageFactory();
    String metalakeName = "metalake";
    MetadataObject metadataObject =
        MetadataObjects.of(
            Lists.newArrayList("catalog", "schema", "table"), MetadataObject.Type.TABLE);

    EntityStore entityStore = mock(EntityStore.class);
    TableEntity tableEntity = mock(TableEntity.class);
    when(entityStore.get(any(), any(), any())).thenReturn(tableEntity);
    when(tableEntity.id()).thenReturn(1L);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", entityStore, true);

    String location = Files.createTempDirectory("lance_stats_test_quote").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put("location", location);

    LancePartitionStatisticStorage storage =
        (LancePartitionStatisticStorage) factory.create(properties);
    try {
      String quotedPartition = "partition'01";
      String quotedStatistic = "statistic'0";
      String normalStatistic = "statistic1";

      Map<String, StatisticValue<?>> stats = Maps.newHashMap();
      stats.put(quotedStatistic, StatisticValues.stringValue("value0"));
      stats.put(normalStatistic, StatisticValues.stringValue("value1"));

      storage.updateStatistics(
          metalakeName,
          Lists.newArrayList(
              MetadataObjectStatisticsUpdate.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.update(quotedPartition, stats)))));

      List<PersistedPartitionStatistics> listedStats =
          storage.listStatistics(
              metalakeName,
              metadataObject,
              PartitionRange.between(
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED,
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED));

      Assertions.assertEquals(1, listedStats.size());
      Assertions.assertEquals(quotedPartition, listedStats.get(0).partitionName());
      Assertions.assertEquals(2, listedStats.get(0).statistics().size());

      storage.dropStatistics(
          metalakeName,
          Lists.newArrayList(
              MetadataObjectStatisticsDrop.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.drop(
                          quotedPartition, Lists.newArrayList(quotedStatistic))))));

      listedStats =
          storage.listStatistics(
              metalakeName,
              metadataObject,
              PartitionRange.between(
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED,
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED));

      Assertions.assertEquals(1, listedStats.size());
      Assertions.assertEquals(quotedPartition, listedStats.get(0).partitionName());
      Assertions.assertEquals(1, listedStats.get(0).statistics().size());
      Assertions.assertEquals(normalStatistic, listedStats.get(0).statistics().get(0).name());

      storage.dropStatistics(
          metalakeName,
          Lists.newArrayList(
              MetadataObjectStatisticsDrop.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.drop(
                          quotedPartition, Lists.newArrayList(normalStatistic))))));

      listedStats =
          storage.listStatistics(
              metalakeName,
              metadataObject,
              PartitionRange.between(
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED,
                  quotedPartition,
                  PartitionRange.BoundType.CLOSED));

      Assertions.assertTrue(listedStats.isEmpty());
    } finally {
      FileUtils.deleteDirectory(new File(location + "/" + tableEntity.id() + ".lance"));
      storage.close();
    }
  }

  @Test
  public void testDropPartitionStatisticsWithSingleQuotePartitionName() throws Exception {
    PartitionStatisticStorageFactory factory = new LancePartitionStatisticStorageFactory();

    String metalakeName = "metalake";
    MetadataObject metadataObject =
        MetadataObjects.of(
            Lists.newArrayList("catalog", "schema", "table"), MetadataObject.Type.TABLE);

    EntityStore entityStore = mock(EntityStore.class);
    TableEntity tableEntity = mock(TableEntity.class);
    when(entityStore.get(any(), any(), any())).thenReturn(tableEntity);
    when(tableEntity.id()).thenReturn(202L);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "entityStore", entityStore, true);

    String location = Files.createTempDirectory("lance_stats_quote_drop_test").toString();
    Map<String, String> properties = Maps.newHashMap();
    properties.put("location", location);
    LancePartitionStatisticStorage storage =
        (LancePartitionStatisticStorage) factory.create(properties);

    try {
      Map<String, StatisticValue<?>> statistics = Maps.newHashMap();
      statistics.put("statistic0", StatisticValues.longValue(1L));

      List<MetadataObjectStatisticsUpdate> updates =
          Lists.newArrayList(
              MetadataObjectStatisticsUpdate.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.update("part'ition0", statistics))));
      storage.updateStatistics(metalakeName, updates);

      List<MetadataObjectStatisticsDrop> drops =
          Lists.newArrayList(
              MetadataObjectStatisticsDrop.of(
                  metadataObject,
                  Lists.newArrayList(
                      PartitionStatisticsModification.drop(
                          "part'ition0", Lists.newArrayList("statistic0")))));

      Assertions.assertDoesNotThrow(() -> storage.dropStatistics(metalakeName, drops));
    } finally {
      FileUtils.deleteDirectory(new File(location + "/" + tableEntity.id() + ".lance"));
      storage.close();
    }
  }
}
