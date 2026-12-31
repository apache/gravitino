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
package org.apache.gravitino.maintenance.scheduler;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.kagkarlsson.scheduler.serializer.JacksonSerializer;
import com.github.kagkarlsson.scheduler.serializer.Serializer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Config;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.maintenance.model.TableCandidate;
import org.apache.gravitino.maintenance.policy.MaintenanceAuthConfigs;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobTemplates;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestMaintenanceJobSpecFactory {

  private static final String GRAVITINO_URI = "http://localhost:8090";

  @Test
  void testSparkTableIdentifierKeepsHyphenAndExpandsNestedSchema() {
    Assertions.assertEquals(
        "tm10.x-y",
        MaintenanceJobSpecFactory.sparkTableIdentifier(
            NameIdentifier.of("ml", "lake_local", "tm10", "x-y")));
    Assertions.assertEquals(
        "finance.reporting.daily.t_nested",
        MaintenanceJobSpecFactory.sparkTableIdentifier(
            NameIdentifier.of("ml", "lake", "finance:reporting:daily", "t_nested")));
    Assertions.assertEquals(
        "finance.reporting.daily.t_nested",
        MaintenanceJobSpecFactory.sparkTableIdentifierFromFullName(
            "lake.finance:reporting:daily.t_nested"));
  }

  @Test
  void testForCronBuildsTasksAndSharedBags() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    PolicyEntity policy = compaction(202L);
    MaintenanceJobSpec spec =
        factory.forCron(
            List.of(
                candidate(10L, "iceberg", "db.t1", policy),
                candidate(11L, "iceberg", "db.t2", policy)));

    Assertions.assertTrue(spec.isValid());
    Assertions.assertFalse(spec.isSnapshotExpiration());
    Assertions.assertEquals("ml", spec.metalake());
    Assertions.assertEquals(List.of(10L, 11L), spec.tableIds());
    Assertions.assertEquals(2, spec.getTasks().size());
    Assertions.assertEquals(202L, spec.getTasks().get(0).getPolicyId());
    Assertions.assertEquals("system_iceberg_compaction", spec.getTasks().get(0).getPolicyType());
    Assertions.assertNull(spec.getTasks().get(0).getMinIntervalMs());
    Assertions.assertNull(spec.getTasks().get(1).getMinIntervalMs());
    Assertions.assertEquals("iceberg", spec.getTasks().get(0).catalogName());
    Assertions.assertEquals("db.t1", spec.getTasks().get(0).tableIdentifier());
    Assertions.assertEquals("db.t2", spec.getTasks().get(1).tableIdentifier());
    Assertions.assertFalse(spec.getTasks().get(0).getParameters().containsKey("updater_options"));
    Assertions.assertFalse(spec.getTasks().get(0).getParameters().containsKey("spark_conf"));
    Assertions.assertFalse(
        spec.getTasks().get(0).getParameters().containsKey("spark_executor_memory"));
    Assertions.assertTrue(
        spec.getUpdaterOptions().contains("gravitino.maintenance.gravitinoAuth.uri"));
    Assertions.assertFalse(spec.getUpdaterOptions().contains(GRAVITINO_URI));
    Assertions.assertTrue(spec.getSparkConf().contains("spark.executor.memory"));

    MaintenanceJobSpec one =
        new MaintenanceJobSpec(
            List.of(spec.getTasks().get(0)), spec.getUpdaterOptions(), spec.getSparkConf());
    Map<String, String> perTable = MaintenanceJobSpecFactory.jobConfForSpec(one);
    Assertions.assertTrue(perTable.containsKey(MaintenanceJobTemplates.TASKS_KEY));
    String tasksJson = perTable.get(MaintenanceJobTemplates.TASKS_KEY);
    Assertions.assertTrue(tasksJson.contains("\"table_id\":10"));
    Assertions.assertTrue(
        tasksJson.contains(
            "\"params\":{\"catalog_name\":\"iceberg\",\"table_identifier\":\"db.t1\""));
    // Identity keys live only under params, not as task-level siblings of table_id.
    Assertions.assertFalse(tasksJson.contains("\"table_id\":10,\"catalog_name\""));
    Assertions.assertTrue(tasksJson.contains("\"policy_id\":202"));
    Assertions.assertFalse(tasksJson.contains("\"action_id\""));
    Assertions.assertTrue(tasksJson.contains("system_iceberg_compaction"));
    Assertions.assertTrue(tasksJson.contains("\"options\""));
    Assertions.assertTrue(
        tasksJson.contains(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
    Assertions.assertTrue(
        tasksJson.contains(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION));
    Assertions.assertTrue(perTable.containsKey("updater_options"));
    Assertions.assertFalse(perTable.containsKey("catalog_name"));
    Assertions.assertFalse(perTable.containsKey("spark_executor_memory"));
    Assertions.assertTrue(perTable.get("spark_conf").contains("spark.executor.memory"));

    Map<String, String> batch = MaintenanceJobSpecFactory.jobConfForSpec(spec);
    Assertions.assertTrue(batch.get(MaintenanceJobTemplates.TASKS_KEY).contains("\"table_id\":10"));
    Assertions.assertTrue(batch.get(MaintenanceJobTemplates.TASKS_KEY).contains("\"table_id\":11"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.jobConfForSpec(
                new MaintenanceJobSpec(List.of(), spec.getUpdaterOptions(), spec.getSparkConf())));

    MaintenanceJobSpec mixedPolicies =
        factory.forCron(
            List.of(
                candidate(10L, "iceberg", "db.t1", compaction(201L)),
                candidate(11L, "iceberg", "db.t2", compaction(202L))));
    Assertions.assertEquals(201L, mixedPolicies.getTasks().get(0).getPolicyId());
    Assertions.assertEquals(202L, mixedPolicies.getTasks().get(1).getPolicyId());
  }

  @Test
  void testJobConfForSpecRejectsDuplicateTablePolicy() {
    MaintenanceJobSpec spec =
        new MaintenanceJobSpec(
            List.of(
                new MaintenanceJobSpec.Task(
                    10L,
                    202L,
                    "system_iceberg_compaction",
                    null,
                    Map.of("catalog_name", "iceberg", "table_identifier", "db.t1")),
                new MaintenanceJobSpec.Task(
                    10L,
                    202L,
                    "system_iceberg_snapshot_expiration",
                    null,
                    Map.of("catalog_name", "iceberg", "table_identifier", "db.t1"))),
            "{}",
            null);
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> MaintenanceJobSpecFactory.jobConfForSpec(spec));
  }

  @Test
  void testForCronRejectsMixedCatalogs() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    PolicyEntity policy = compaction(1L);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            factory.forCron(
                List.of(
                    candidate(10L, "iceberg", "db.t1", policy),
                    candidate(11L, "other", "db.t2", policy))));
  }

  @Test
  void testJacksonRoundTrip() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    MaintenanceJobSpec original =
        factory.forCron(List.of(candidate(9L, "iceberg", "schema.table", compaction(1L))));
    Serializer serializer = new JacksonSerializer(JsonUtils.anyFieldMapper());
    byte[] bytes = serializer.serialize(original);
    MaintenanceJobSpec restored = serializer.deserialize(MaintenanceJobSpec.class, bytes);
    Assertions.assertEquals(original, restored);
    String json = new String(bytes, StandardCharsets.UTF_8);
    Assertions.assertFalse(json.contains("\"version\""));
    Assertions.assertTrue(json.contains("\"tasks\""));
    Assertions.assertTrue(json.contains("\"parameters\""));
    Assertions.assertFalse(json.contains("\"rewriteOptions\""));
    Assertions.assertTrue(json.contains("\"options\""));
    String restoredOptions = restored.getTasks().get(0).getParameters().get("options");
    Assertions.assertNotNull(restoredOptions);
    Assertions.assertFalse(restoredOptions.isBlank());
    Assertions.assertTrue(
        restoredOptions.contains(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
    Assertions.assertTrue(
        restoredOptions.contains(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION));
    Assertions.assertTrue(json.contains("updater_options"));
    Assertions.assertTrue(json.contains("spark_conf"));
  }

  @Test
  void testMergeSparkConfJsonTakesMaxMemory() {
    String merged =
        MaintenanceJobSpecFactory.mergeSparkConfJson(
            "{\"spark.executor.memory\":\"4g\",\"shared\":\"same\"}",
            "{\"spark.executor.memory\":\"8g\",\"shared\":\"same\",\"spark.executor.cores\":\"2\"}");
    Assertions.assertNotNull(merged);
    Assertions.assertTrue(merged.contains("\"spark.executor.memory\":\"8g\""));
    Assertions.assertTrue(merged.contains("\"shared\":\"same\""));
    Assertions.assertTrue(merged.contains("\"spark.executor.cores\":\"2\""));
  }

  @Test
  void testCompatibleSparkConfIgnoresResourceKeys() {
    Assertions.assertTrue(
        MaintenanceJobSpecFactory.compatibleSparkConf(
            "{\"spark.executor.memory\":\"4g\",\"spark.sql.shuffle.partitions\":\"7\"}",
            "{\"spark.executor.memory\":\"8g\",\"spark.executor.cores\":\"2\",\"spark.sql.shuffle.partitions\":\"7\"}"));
    Assertions.assertFalse(
        MaintenanceJobSpecFactory.compatibleSparkConf(
            "{\"spark.sql.shuffle.partitions\":\"7\"}",
            "{\"spark.sql.shuffle.partitions\":\"11\"}"));
    Assertions.assertFalse(
        MaintenanceJobSpecFactory.compatibleSparkConf(
            "{\"spark.sql.shuffle.partitions\":\"7\"}",
            "{\"spark.sql.shuffle.partitions\":\"7\",\"spark.sql.adaptive.enabled\":\"true\"}"));
    Assertions.assertFalse(
        MaintenanceJobSpecFactory.compatibleSparkConf(
            "{\"spark.memory.fraction\":\"0.6\",\"spark.sql.shuffle.partitions\":\"7\"}",
            "{\"spark.memory.fraction\":\"0.4\",\"spark.sql.shuffle.partitions\":\"7\"}"));
    Assertions.assertTrue(
        MaintenanceJobSpecFactory.compatibleSparkConf(
            "{\"spark.memory.fraction\":\"0.6\",\"spark.executor.memory\":\"4g\"}",
            "{\"spark.memory.fraction\":\"0.6\",\"spark.executor.memory\":\"8g\"}"));
  }

  @Test
  void testMergeSparkConfJsonRejectsMismatchedNonResourceKeys() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.mergeSparkConfJson(
                "{\"spark.executor.memory\":\"4g\",\"spark.sql.shuffle.partitions\":\"7\"}",
                "{\"spark.executor.memory\":\"8g\",\"spark.sql.shuffle.partitions\":\"11\"}"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.mergeSparkConfJson(
                "{\"shared\":\"same\"}",
                "{\"shared\":\"same\",\"spark.sql.adaptive.enabled\":\"true\"}"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.mergeSparkConfJson(
                "{\"spark.memory.fraction\":\"0.6\"}", "{\"spark.memory.fraction\":\"0.4\"}"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.mergeSparkConfJson(
                "{}", "{\"spark.sql.shuffle.partitions\":\"7\"}"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            MaintenanceJobSpecFactory.mergeSparkConfJson(
                "{\"spark.sql.shuffle.partitions\":\"7\"}", "{}"));
  }

  @Test
  void testForCommitRejectsMismatchedNonResourceSparkConf() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    PolicyEntity compaction =
        compaction(
            201L,
            Map.of(
                "spark_executor_memory",
                "4g",
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"));
    PolicyEntity expire =
        expire(
            303L,
            Map.of(
                "spark_executor_memory",
                "2g",
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "11"));
    Assertions.assertFalse(factory.hasCompatibleSparkConf(List.of(compaction, expire), "iceberg"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            factory.forCommit(
                List.of(new TableCandidate(101L, "iceberg", "db.t", List.of(compaction, expire)))));
  }

  @Test
  void testForCommitAllowsDifferentResourceSparkConf() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    PolicyEntity compaction =
        compaction(
            201L,
            Map.of(
                "spark_executor_memory",
                "4g",
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"));
    PolicyEntity expire =
        expire(
            303L,
            Map.of(
                "spark_executor_memory",
                "8g",
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.sql.shuffle.partitions",
                "7"));
    Assertions.assertTrue(factory.hasCompatibleSparkConf(List.of(compaction, expire), "iceberg"));
    MaintenanceJobSpec spec =
        factory.forCommit(
            List.of(new TableCandidate(101L, "iceberg", "db.t", List.of(compaction, expire))));
    Assertions.assertTrue(spec.getSparkConf().contains("\"spark.executor.memory\":\"8g\""));
    Assertions.assertTrue(spec.getSparkConf().contains("\"spark.sql.shuffle.partitions\":\"7\""));
  }

  @Test
  void testForCommitRejectsMismatchedSparkMemoryFraction() {
    MaintenanceJobSpecFactory factory = new MaintenanceJobSpecFactory(configWithUri());
    PolicyEntity compaction =
        compaction(
            201L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.memory.fraction",
                "0.6"));
    PolicyEntity expire =
        expire(
            303L,
            Map.of(
                "catalog_type",
                "rest",
                "catalog_uri",
                "http://localhost:9001/iceberg",
                "warehouse_location",
                "iceberg",
                "spark.memory.fraction",
                "0.4"));
    Assertions.assertFalse(factory.hasCompatibleSparkConf(List.of(compaction, expire), "iceberg"));
  }

  @Test
  void testMergeResourceKeysTakesMaxIncludingMemoryUnits() {
    Map<String, String> into =
        linkedMap(
            "spark_executor_memory", "4g", "spark_executor_cores", "2", "catalog_uri", "http://a");
    Map<String, String> from =
        linkedMap(
            "spark_executor_memory", "7g", "spark_executor_cores", "1", "catalog_uri", "http://b");
    MaintenanceJobSpecFactory.mergeResourceKeys(into, from);
    Assertions.assertEquals("7g", into.get("spark_executor_memory"));
    Assertions.assertEquals("2", into.get("spark_executor_cores"));
    Assertions.assertEquals("http://a", into.get("catalog_uri"));

    Map<String, String> units = linkedMap("spark_executor_memory", "1g");
    MaintenanceJobSpecFactory.mergeResourceKeys(units, linkedMap("spark_executor_memory", "512m"));
    Assertions.assertEquals("1g", units.get("spark_executor_memory"));

    Map<String, String> mixed = linkedMap("spark_executor_memory", "512m");
    MaintenanceJobSpecFactory.mergeResourceKeys(mixed, linkedMap("spark_executor_memory", "1500m"));
    Assertions.assertEquals("1500m", mixed.get("spark_executor_memory"));
  }

  private static Map<String, String> linkedMap(String... kv) {
    Map<String, String> map = new LinkedHashMap<>();
    for (int i = 0; i + 1 < kv.length; i += 2) {
      map.put(kv[i], kv[i + 1]);
    }
    return map;
  }

  private static TableCandidate candidate(
      long tableId, String catalogName, String tableIdentifier, PolicyEntity policy) {
    return new TableCandidate(tableId, catalogName, tableIdentifier, List.of(policy));
  }

  private static Config configWithUri() {
    Config config = new Config(false) {};
    config.loadFromMap(
        Map.of(
            MaintenanceAuthConfigs.GRAVITINO_MAINTENANCE_GRAVITINO_AUTH_URI.getKey(),
            GRAVITINO_URI),
        t -> true);
    return config;
  }

  private static PolicyEntity compaction(long id) {
    return compaction(
        id,
        Map.of(
            "spark_executor_memory",
            "4g",
            "catalog_type",
            "rest",
            "catalog_uri",
            "http://localhost:9001/iceberg",
            "warehouse_location",
            "iceberg"));
  }

  private static PolicyEntity compaction(long id, Map<String, String> jobOptions) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("p-" + id)
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
        .withEnabled(true)
        .withContent(
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                "binpack",
                "",
                Map.of(),
                null,
                null,
                true,
                null,
                jobOptions,
                Map.of()))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
        .build();
  }

  private static PolicyEntity expire(long id, Map<String, String> jobOptions) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("e-" + id)
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION)
        .withEnabled(true)
        .withContent(
            PolicyContents.icebergSnapshotExpiration(
                7L, 10L, true, null, null, true, null, jobOptions, Map.of()))
        .withAuditInfo(
            AuditInfo.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
        .build();
  }

  @Test
  void testNeedsCurrentSnapshotOnlyForSnapshotDependentTypes() {
    Assertions.assertTrue(
        MaintenanceJobSpecFactory.needsCurrentSnapshot("system_iceberg_compaction"));
    Assertions.assertTrue(
        MaintenanceJobSpecFactory.needsCurrentSnapshot("system_iceberg_rewrite_manifests"));
    Assertions.assertTrue(
        MaintenanceJobSpecFactory.needsCurrentSnapshot("system_iceberg_snapshot_expiration"));
    Assertions.assertFalse(
        MaintenanceJobSpecFactory.needsCurrentSnapshot("system_iceberg_orphan_file_removal"));
  }

  @Test
  void testDropsSnapshotDependentTasksWhenLoadTableReportsNone() {
    TableDispatcher tables = dispatcher("none");
    MaintenanceJobSpec spec =
        spec(
            task(1L, 10L, "system_iceberg_compaction", "db.empty"),
            task(1L, 11L, "system_iceberg_orphan_file_removal", "db.empty"));

    MaintenanceJobSpec kept = MaintenanceJobSpecFactory.dropEmptySnapshotTasks(spec, tables);

    Assertions.assertEquals(1, kept.getTasks().size());
    Assertions.assertEquals(
        "system_iceberg_orphan_file_removal", kept.getTasks().get(0).getPolicyType());
  }

  @Test
  void testKeepsTasksWhenTableHasASnapshot() {
    TableDispatcher tables = dispatcher("42");
    MaintenanceJobSpec spec = spec(task(1L, 10L, "system_iceberg_compaction", "db.t"));

    Assertions.assertSame(spec, MaintenanceJobSpecFactory.dropEmptySnapshotTasks(spec, tables));
  }

  @Test
  void testKeepsTasksWhenLoadTableFails() {
    TableDispatcher tables = mock(TableDispatcher.class);
    when(tables.loadTable(any(NameIdentifier.class)))
        .thenThrow(new NoSuchTableException("missing"));
    MaintenanceJobSpec spec = spec(task(1L, 10L, "system_iceberg_compaction", "db.t"));

    Assertions.assertSame(spec, MaintenanceJobSpecFactory.dropEmptySnapshotTasks(spec, tables));
  }

  @Test
  void testDropsOnlyEmptyTablesInABatch() {
    TableDispatcher tables = mock(TableDispatcher.class);
    Table empty = table("none");
    Table written = table("7");
    when(tables.loadTable(NameIdentifier.of("ml", "iceberg", "db", "empty"))).thenReturn(empty);
    when(tables.loadTable(NameIdentifier.of("ml", "iceberg", "db", "written"))).thenReturn(written);
    MaintenanceJobSpec spec =
        spec(
            task(1L, 10L, "system_iceberg_snapshot_expiration", "db.empty"),
            task(2L, 10L, "system_iceberg_snapshot_expiration", "db.written"));

    MaintenanceJobSpec kept = MaintenanceJobSpecFactory.dropEmptySnapshotTasks(spec, tables);

    Assertions.assertEquals(1, kept.getTasks().size());
    Assertions.assertEquals(2L, kept.getTasks().get(0).getTableId());
  }

  @Test
  void testDropsEmptyTableInNestedSchema() {
    TableDispatcher tables = mock(TableDispatcher.class);
    Table empty = table("none");
    when(tables.loadTable(NameIdentifier.of("ml", "iceberg", "finance:reporting", "empty")))
        .thenReturn(empty);
    String identifier =
        MaintenanceJobSpecFactory.sparkTableIdentifierFromFullName(
            "iceberg.finance:reporting.empty");
    Assertions.assertEquals("finance.reporting.empty", identifier);
    MaintenanceJobSpec spec = spec(task(1L, 10L, "system_iceberg_compaction", identifier));

    MaintenanceJobSpec kept = MaintenanceJobSpecFactory.dropEmptySnapshotTasks(spec, tables);

    Assertions.assertTrue(kept.getTasks().isEmpty());
  }

  private static TableDispatcher dispatcher(String snapshotId) {
    TableDispatcher tables = mock(TableDispatcher.class);
    Table loaded = table(snapshotId);
    when(tables.loadTable(any(NameIdentifier.class))).thenReturn(loaded);
    return tables;
  }

  private static Table table(String snapshotId) {
    Table table = mock(Table.class);
    when(table.properties())
        .thenReturn(Map.of(MaintenanceJobSpecFactory.CURRENT_SNAPSHOT_ID, snapshotId));
    return table;
  }

  private static MaintenanceJobSpec spec(Task... tasks) {
    return new MaintenanceJobSpec(
        List.of(tasks), "{\"gravitino_uri\":\"http://localhost:8090\",\"metalake\":\"ml\"}", "{}");
  }

  private static Task task(long tableId, long policyId, String policyType, String identifier) {
    Map<String, String> params =
        new LinkedHashMap<>(Map.of("catalog_name", "iceberg", "table_identifier", identifier));
    return new Task(tableId, policyId, policyType, null, params);
  }
}
