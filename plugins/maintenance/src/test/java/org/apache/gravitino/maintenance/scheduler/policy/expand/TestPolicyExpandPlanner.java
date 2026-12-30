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
package org.apache.gravitino.maintenance.scheduler.policy.expand;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.apache.gravitino.maintenance.MaintenanceActionManager;
import org.apache.gravitino.maintenance.model.TableCandidate;
import org.apache.gravitino.maintenance.scheduler.job.cron.CronJobClient;
import org.apache.gravitino.maintenance.scheduler.policy.NearestPolicyTableEnumerator;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestPolicyExpandPlanner {

  private static final int BATCH_SIZE = 10;
  private static final String CRON = "0 0 2 * * ?";

  private NearestPolicyTableEnumerator tableEnumerator;
  private CronJobClient cronJobClient;
  private MaintenanceActionManager actionManager;
  private PolicyMetaService policyMetaService;
  private PolicyExpandPlanner planner;

  @BeforeEach
  void setUp() {
    tableEnumerator = mock(NearestPolicyTableEnumerator.class);
    cronJobClient = mock(CronJobClient.class);
    actionManager = mock(MaintenanceActionManager.class);
    policyMetaService = mock(PolicyMetaService.class);
    planner =
        new PolicyExpandPlanner(
            tableEnumerator, cronJobClient, actionManager, BATCH_SIZE, policyMetaService);
  }

  @Test
  void testPlanKeepsExpandRowWhenCronHasANextFire() {
    PolicyEntity policy = policy(1L, CRON);
    TableCandidate table = new TableCandidate(10L, "cat", "db.t1", List.of(policy));
    when(policyMetaService.getPolicyById(1L)).thenReturn(policy);
    when(tableEnumerator.listTableIds(policy, BATCH_SIZE, actionManager, cronJobClient))
        .thenReturn(List.of(table));
    when(cronJobClient.scheduleNow(policy, List.of(table), BATCH_SIZE)).thenReturn(1);

    Optional<Instant> nextDue = planner.plan(1L);

    Assertions.assertTrue(nextDue.isPresent());
    Assertions.assertTrue(nextDue.get().isAfter(Instant.now()));
    verify(cronJobClient).scheduleNow(policy, List.of(table), BATCH_SIZE);
  }

  @Test
  void testPlanStillExpandsAFastCron() {
    PolicyEntity policy = policy(2L, "* * * * * ?");
    when(policyMetaService.getPolicyById(2L)).thenReturn(policy);
    when(tableEnumerator.listTableIds(policy, BATCH_SIZE, actionManager, cronJobClient))
        .thenReturn(List.of());
    when(cronJobClient.scheduleNow(eq(policy), eq(List.of()), eq(BATCH_SIZE))).thenReturn(0);

    Optional<Instant> nextDue = planner.plan(2L);

    Assertions.assertTrue(nextDue.isPresent());
    verify(cronJobClient).scheduleNow(policy, List.of(), BATCH_SIZE);
  }

  @Test
  void testPlanSchedulesThenRemovesExpandRowWhenCronHasNoNextFire() {
    PolicyEntity policy = policy(3L, "0 0 2 * * ? 2020");
    TableCandidate table = new TableCandidate(11L, "cat", "db.t2", List.of(policy));
    when(policyMetaService.getPolicyById(3L)).thenReturn(policy);
    when(tableEnumerator.listTableIds(policy, BATCH_SIZE, actionManager, cronJobClient))
        .thenReturn(List.of(table));
    when(cronJobClient.scheduleNow(policy, List.of(table), BATCH_SIZE)).thenReturn(1);

    Optional<Instant> nextDue = planner.plan(3L);

    Assertions.assertTrue(nextDue.isEmpty());
    verify(cronJobClient).scheduleNow(policy, List.of(table), BATCH_SIZE);
  }

  @Test
  void testPlanSchedulesThenRemovesExpandRowWhenCronIsInvalid() {
    PolicyEntity policy = policy(4L, "not-a-cron");
    when(policyMetaService.getPolicyById(4L)).thenReturn(policy);
    when(tableEnumerator.listTableIds(policy, BATCH_SIZE, actionManager, cronJobClient))
        .thenReturn(List.of());
    when(cronJobClient.scheduleNow(eq(policy), eq(List.of()), eq(BATCH_SIZE))).thenReturn(0);

    Optional<Instant> nextDue = planner.plan(4L);

    Assertions.assertTrue(nextDue.isEmpty());
    verify(cronJobClient).scheduleNow(policy, List.of(), BATCH_SIZE);
  }

  @Test
  void testPlanRemovesExpandRowForMissingPolicyWithoutScheduling() {
    when(policyMetaService.getPolicyById(5L)).thenReturn(null);

    Optional<Instant> nextDue = planner.plan(5L);

    Assertions.assertTrue(nextDue.isEmpty());
    verify(tableEnumerator, never()).listTableIds(any(), anyInt(), any(), any());
    verify(cronJobClient, never()).scheduleNow(any(), any(), anyInt());
  }

  private static PolicyEntity policy(long id, String cronTab) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("nightly")
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
        .withContent(compaction(cronTab))
        .withEnabled(true)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  private static PolicyContent compaction(String cronTab) {
    return PolicyContents.icebergDataCompaction(
        IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
        IcebergDataCompactionContent.DEFAULT_REWRITE_OPTIONS,
        Boolean.TRUE,
        cronTab,
        "UTC",
        null,
        null,
        null,
        null);
  }
}
