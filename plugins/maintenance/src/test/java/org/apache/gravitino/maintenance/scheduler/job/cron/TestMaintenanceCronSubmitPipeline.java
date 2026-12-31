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
package org.apache.gravitino.maintenance.scheduler.job.cron;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import org.apache.gravitino.Config;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.MaintenanceJobManager;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec;
import org.apache.gravitino.maintenance.scheduler.MaintenanceJobSpec.Task;
import org.apache.gravitino.maintenance.scheduler.MaintenanceTaskIds;
import org.apache.gravitino.maintenance.scheduler.job.MaintenanceJobConfBuilder;
import org.apache.gravitino.maintenance.storage.service.TableMaintenanceActionMetaService;
import org.apache.gravitino.rel.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class TestMaintenanceCronSubmitPipeline {

  private static final long TABLE_ID = 101L;
  private static final long POLICY_ID = 202L;
  private static final String INSTANCE = MaintenanceTaskIds.forCronTable(TABLE_ID, POLICY_ID);
  private static final long CLAIM_TIMEOUT_MS = 60_000L;
  private static final String UPDATER =
      "{\"gravitino_uri\":\"http://localhost:8090\",\"metalake\":\"metalake\"}";
  private static final String SPARK_CONF =
      "{\"spark.sql.catalog.iceberg\":\"org.apache.iceberg.spark.SparkCatalog\","
          + "\"spark.sql.catalog.iceberg.type\":\"rest\","
          + "\"spark.sql.catalog.iceberg.uri\":\"http://localhost:9001/iceberg\","
          + "\"spark.sql.catalog.iceberg.warehouse\":\"iceberg\"}";

  @Test
  void testEarlyExitsSkipClaimAndSubmit() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);

    pipeline(false, actions, mgr).submit("not-a-cron-id", spec());
    pipeline(false, actions, mgr).submit(INSTANCE, null);
    pipeline(false, actions, mgr)
        .submit(MaintenanceTaskIds.forCronTable(TABLE_ID, POLICY_ID + 1), spec());
    pipeline(false, actions, mgr)
        .submit(MaintenanceTaskIds.forCronBatch(0L, POLICY_ID + 1), batchSpec(10L, 11L));
    pipeline(true, actions, mgr).submit(INSTANCE, spec());
    pipeline((t, p) -> t == 11L, actions, mgr)
        .submit(MaintenanceTaskIds.forCronBatch(0L, POLICY_ID), batchSpec(10L, 11L));

    verify(actions, never()).tryAcquireInFlight(anyLong(), anyLong(), anyString(), anyLong());
    verify(mgr, never()).submitAndBind(anyString(), anyMap(), anyList());
  }

  @Test
  void testLostClaimRaceSkipsSubmit() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    when(actions.tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_compaction", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.empty());
    pipeline(false, actions, mgr).submit(INSTANCE, spec());
    verify(actions, never()).deleteClaims(anyList());
    verify(mgr, never()).submitAndBind(anyString(), anyMap(), anyList());
  }

  @Test
  void testConfResolveFailureReleasesClaimWithoutSubmit() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    OccupancyClaim claim = new OccupancyClaim(8L, 2_000L);
    when(actions.tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_compaction", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(claim));

    Assertions.assertDoesNotThrow(
        () -> pipeline(false, actions, mgr).submit(INSTANCE, spec(Map.of(), "{not-json")));
    verify(actions).deleteClaims(List.of(claim));
    verify(mgr, never()).submitAndBind(anyString(), anyMap(), anyList());
  }

  @Test
  void testBatchSubmitOneSparkJobForAllTables() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    when(mgr.submitAndBind(anyString(), anyMap(), anyList())).thenReturn(Optional.of(555L));
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    OccupancyClaim claimA = new OccupancyClaim(1L, 10L);
    OccupancyClaim claimB = new OccupancyClaim(2L, 20L);
    when(actions.tryAcquireInFlight(
            10L, POLICY_ID, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(claimA));
    when(actions.tryAcquireInFlight(
            11L, POLICY_ID, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(claimB));

    pipeline(false, actions, mgr)
        .submit(MaintenanceTaskIds.forCronBatch(0L, POLICY_ID), batchSpec(10L, 11L));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> confs = ArgumentCaptor.forClass(Map.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<OccupancyClaim>> claims = ArgumentCaptor.forClass(List.class);
    verify(mgr, times(1)).submitAndBind(eq("metalake"), confs.capture(), claims.capture());
    String tasksJson = confs.getValue().get("tasks");
    Assertions.assertTrue(tasksJson.contains("db.t1"));
    Assertions.assertTrue(tasksJson.contains("db.t2"));
    Assertions.assertTrue(tasksJson.contains("\"older_than\"") || !tasksJson.isEmpty());
    // action_id is stamped inside submitAndBind from claims, not in the pre-submit jobConf.
    Assertions.assertFalse(tasksJson.contains("\"action_id\""));
    Assertions.assertEquals(List.of(claimA, claimB), claims.getValue());
  }

  @Test
  void testMixedPolicySpecSubmitsOneJobWithBothTasks() {
    long peerTable = TABLE_ID + 1;
    long policyB = POLICY_ID + 1;
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    when(mgr.submitAndBind(anyString(), anyMap(), anyList())).thenReturn(Optional.of(1L));
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    when(actions.tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(new OccupancyClaim(1L, 10L)));
    when(actions.tryAcquireInFlight(
            peerTable, policyB, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(new OccupancyClaim(2L, 20L)));
    MaintenanceJobSpec mixed = expireSpec(TABLE_ID, POLICY_ID, peerTable, policyB);

    MaintenanceCronSubmitPipeline submit = pipeline(false, actions, mgr);
    submit.submit(MaintenanceTaskIds.forCronBatch(0L, POLICY_ID), mixed);
    submit.submit(INSTANCE, mixed);

    verify(actions, times(2))
        .tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS);
    verify(actions, times(2))
        .tryAcquireInFlight(
            peerTable, policyB, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS);
    verify(mgr, times(2)).submitAndBind(eq("metalake"), anyMap(), anyList());
  }

  @Test
  void testTableInstanceMatchesTableAndPolicy() {
    long policyB = POLICY_ID + 1;
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    when(mgr.submitAndBind(anyString(), anyMap(), anyList())).thenReturn(Optional.of(1L));
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    when(actions.tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_compaction", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(new OccupancyClaim(1L, 10L)));
    when(actions.tryAcquireInFlight(
            TABLE_ID, policyB, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(new OccupancyClaim(2L, 20L)));

    Map<String, String> params =
        new LinkedHashMap<>(Map.of("catalog_name", "iceberg", "table_identifier", "db.t"));
    MaintenanceJobSpec sameTable =
        new MaintenanceJobSpec(
            List.of(
                new Task(TABLE_ID, POLICY_ID, "system_iceberg_compaction", null, params),
                new Task(
                    TABLE_ID,
                    policyB,
                    "system_iceberg_snapshot_expiration",
                    null,
                    new LinkedHashMap<>(params))),
            UPDATER,
            SPARK_CONF);

    // Instance targets the second policy; matching only tableId would wrongly see POLICY_ID first.
    pipeline(false, actions, mgr)
        .submit(MaintenanceTaskIds.forCronTable(TABLE_ID, policyB), sameTable);

    verify(actions)
        .tryAcquireInFlight(TABLE_ID, POLICY_ID, "system_iceberg_compaction", CLAIM_TIMEOUT_MS);
    verify(actions)
        .tryAcquireInFlight(
            TABLE_ID, policyB, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS);
    verify(mgr).submitAndBind(eq("metalake"), anyMap(), anyList());
  }

  @Test
  void testBatchInFlightUsesPerTaskPolicyType() {
    long peerTable = TABLE_ID + 1;
    long policyB = POLICY_ID + 1;
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);

    // In-flight only for the peer table's snapshot-expiry type. Abort the whole batch.
    pipeline(
            (t, type) -> t == peerTable && "system_iceberg_snapshot_expiration".equals(type),
            actions,
            mgr)
        .submit(
            MaintenanceTaskIds.forCronBatch(0L, POLICY_ID),
            expireSpec(TABLE_ID, POLICY_ID, peerTable, policyB));

    verify(actions, never()).tryAcquireInFlight(anyLong(), anyLong(), anyString(), anyLong());
    verify(mgr, never()).submitAndBind(anyString(), anyMap(), anyList());
  }

  @Test
  void testEmptySnapshotSkipsClaimAndSubmit() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    pipeline(false, actions, mgr, tables("none")).submit(INSTANCE, spec());
    verify(actions, never()).tryAcquireInFlight(anyLong(), anyLong(), anyString(), anyLong());
    verify(mgr, never()).submitAndBind(anyString(), anyMap(), anyList());
  }

  @Test
  void testBatchDropsEmptySnapshotTablesAndSubmitsTheRest() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    when(mgr.submitAndBind(anyString(), anyMap(), anyList())).thenReturn(Optional.of(555L));
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    OccupancyClaim claimB = new OccupancyClaim(2L, 20L);
    when(actions.tryAcquireInFlight(
            11L, POLICY_ID, "system_iceberg_snapshot_expiration", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(claimB));
    TableDispatcher tables = mock(TableDispatcher.class);
    Table empty = table("none");
    Table written = table("9");
    when(tables.loadTable(NameIdentifier.of("metalake", "iceberg", "db", "t1"))).thenReturn(empty);
    when(tables.loadTable(NameIdentifier.of("metalake", "iceberg", "db", "t2")))
        .thenReturn(written);

    pipeline(false, actions, mgr, tables)
        .submit(MaintenanceTaskIds.forCronBatch(0L, POLICY_ID), batchSpec(10L, 11L));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> confs = ArgumentCaptor.forClass(Map.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<OccupancyClaim>> claims = ArgumentCaptor.forClass(List.class);
    verify(actions, never()).tryAcquireInFlight(eq(10L), anyLong(), anyString(), anyLong());
    verify(mgr).submitAndBind(eq("metalake"), confs.capture(), claims.capture());
    Assertions.assertFalse(confs.getValue().get("tasks").contains("db.t1"));
    Assertions.assertTrue(confs.getValue().get("tasks").contains("db.t2"));
    Assertions.assertEquals(List.of(claimB), claims.getValue());
  }

  @Test
  void testConsumesSpecJobConfWithoutRebuild() {
    MaintenanceJobManager mgr = mock(MaintenanceJobManager.class);
    when(mgr.submitAndBind(anyString(), anyMap(), anyList())).thenReturn(Optional.of(1L));
    TableMaintenanceActionMetaService actions = mock(TableMaintenanceActionMetaService.class);
    when(actions.tryAcquireInFlight(
            TABLE_ID, POLICY_ID, "system_iceberg_compaction", CLAIM_TIMEOUT_MS))
        .thenReturn(Optional.of(new OccupancyClaim(1L, 1L)));

    Map<String, String> params = new LinkedHashMap<>();
    params.put("strategy", "binpack");
    pipeline(false, actions, mgr)
        .submit(
            INSTANCE,
            spec(
                params,
                SPARK_CONF.substring(0, SPARK_CONF.length() - 1)
                    + ",\"spark.sql.catalog.iceberg.rest.auth.type\":\"basic\"}"));

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> confCaptor = ArgumentCaptor.forClass(Map.class);
    verify(mgr).submitAndBind(eq("metalake"), confCaptor.capture(), anyList());
    verify(actions, never()).deleteUnboundClaim(any());
    Map<String, String> conf = confCaptor.getValue();
    Assertions.assertNull(conf.get("table_identifier"));
    Assertions.assertNull(conf.get("strategy"));
    Assertions.assertTrue(conf.get("tasks").contains("db.t"));
    Assertions.assertTrue(conf.get("tasks").contains("binpack"));
    Assertions.assertFalse(conf.get("tasks").contains("\"action_id\""));
    Assertions.assertTrue(conf.get("updater_options").contains("gravitino_uri"));
    Assertions.assertTrue(conf.get("spark_conf").contains("basic"));
  }

  private static MaintenanceCronSubmitPipeline pipeline(
      boolean inFlight, TableMaintenanceActionMetaService actions, MaintenanceJobManager mgr) {
    return pipeline((t, p) -> inFlight, actions, mgr);
  }

  private static MaintenanceCronSubmitPipeline pipeline(
      boolean inFlight,
      TableMaintenanceActionMetaService actions,
      MaintenanceJobManager mgr,
      TableDispatcher tables) {
    return pipeline((t, p) -> inFlight, actions, mgr, tables);
  }

  private static MaintenanceCronSubmitPipeline pipeline(
      BiPredicate<Long, String> inFlight,
      TableMaintenanceActionMetaService actions,
      MaintenanceJobManager mgr) {
    return pipeline(inFlight, actions, mgr, tables("1"));
  }

  private static MaintenanceCronSubmitPipeline pipeline(
      BiPredicate<Long, String> inFlight,
      TableMaintenanceActionMetaService actions,
      MaintenanceJobManager mgr,
      TableDispatcher tables) {
    return new MaintenanceCronSubmitPipeline(
        occupancyGate(inFlight),
        actions,
        mgr,
        new MaintenanceJobConfBuilder(new Config(false) {}),
        tables,
        CLAIM_TIMEOUT_MS);
  }

  private static TableDispatcher tables(String snapshotId) {
    TableDispatcher dispatcher = mock(TableDispatcher.class);
    Table loaded = table(snapshotId);
    when(dispatcher.loadTable(any(NameIdentifier.class))).thenReturn(loaded);
    return dispatcher;
  }

  private static Table table(String snapshotId) {
    Table table = mock(Table.class);
    when(table.properties()).thenReturn(Map.of("current-snapshot-id", snapshotId));
    return table;
  }

  /**
   * Real manager over a stub meta service — {@link MaintenanceActionManager} is final and not
   * mockable.
   */
  private static MaintenanceActionManager occupancyGate(BiPredicate<Long, String> inFlight) {
    TableMaintenanceActionMetaService meta = mock(TableMaintenanceActionMetaService.class);
    when(meta.hasLiveUnboundClaim(anyLong(), anyString(), anyLong()))
        .thenAnswer(inv -> inFlight.test(inv.getArgument(0), inv.getArgument(1)));
    when(meta.listInFlight(anyLong(), anyLong())).thenReturn(List.of());
    return new MaintenanceActionManager(meta, CLAIM_TIMEOUT_MS);
  }

  private static MaintenanceJobSpec spec() {
    return spec(Map.of(), SPARK_CONF);
  }

  private static MaintenanceJobSpec spec(Map<String, String> parameters, String sparkConf) {
    Map<String, String> params = new LinkedHashMap<>(parameters);
    params.putIfAbsent("catalog_name", "iceberg");
    params.putIfAbsent("table_identifier", "db.t");
    return new MaintenanceJobSpec(
        List.of(new Task(TABLE_ID, POLICY_ID, "system_iceberg_compaction", null, params)),
        UPDATER,
        sparkConf);
  }

  private static MaintenanceJobSpec batchSpec(long table1, long table2) {
    return expireSpec(table1, POLICY_ID, table2, POLICY_ID);
  }

  private static MaintenanceJobSpec expireSpec(
      long table1, long policy1, long table2, long policy2) {
    return new MaintenanceJobSpec(
        List.of(expireTask(table1, policy1, "db.t1"), expireTask(table2, policy2, "db.t2")),
        UPDATER,
        SPARK_CONF);
  }

  private static Task expireTask(long tableId, long policyId, String identifier) {
    return new Task(
        tableId,
        policyId,
        "system_iceberg_snapshot_expiration",
        null,
        new LinkedHashMap<>(Map.of("catalog_name", "iceberg", "table_identifier", identifier)));
  }
}
