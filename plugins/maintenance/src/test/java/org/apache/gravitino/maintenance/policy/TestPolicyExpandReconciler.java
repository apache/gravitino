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
package org.apache.gravitino.maintenance.policy;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import javax.sql.DataSource;
import org.apache.gravitino.maintenance.scheduler.policy.expand.PolicyExpandClient;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

class TestPolicyExpandReconciler extends TestJDBCBackend {

  private static final String CRON = "0 0 2 * * ?";
  private static final String LATER_CRON = "0 30 4 * * ?";
  private static final String METALAKE = "metalake_for_expand_reconcile";

  @TestTemplate
  void testReconcileBackfillsExpandRowForExistingPolicy() throws IOException {
    createAndInsertMakeLake(METALAKE);

    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("nightly")
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withContent(compaction(CRON))
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    PolicyMetaService.getInstance().insertPolicy(policy, false);

    DataSource dataSource = entityStoreDataSource();
    PolicyExpandClient reader = PolicyExpandClient.forReads(dataSource);
    Assertions.assertTrue(reader.scheduledExecutionTime(policy.id()).isEmpty());

    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    int aligned =
        new PolicyExpandReconciler(
                writer, MetalakeMetaService.getInstance(), PolicyMetaService.getInstance())
            .reconcileAll();

    Assertions.assertTrue(aligned >= 1);
    Assertions.assertTrue(reader.scheduledExecutionTime(policy.id()).isPresent());
  }

  @TestTemplate
  void testReconcilePreservesOverdueExpandDue() throws IOException {
    createAndInsertMakeLake(METALAKE + "_overdue");
    String metalake = METALAKE + "_overdue";
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("overdue")
            .withNamespace(NamespaceUtil.ofPolicy(metalake))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withContent(compaction(CRON))
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    PolicyMetaService.getInstance().insertPolicy(policy, false);

    // db-scheduler / JDBC timestamps are microsecond precision; truncate so round-trip equals.
    Instant overdue = Instant.now().minusSeconds(3600).truncatedTo(ChronoUnit.MICROS);
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    SessionUtils.doMultipleWithCommit(() -> writer.scheduleAt(policy.id(), overdue));
    Assertions.assertEquals(overdue, reader.scheduledExecutionTime(policy.id()).orElseThrow());

    new PolicyExpandReconciler(
            writer, MetalakeMetaService.getInstance(), PolicyMetaService.getInstance())
        .reconcileAll();

    Assertions.assertEquals(overdue, reader.scheduledExecutionTime(policy.id()).orElseThrow());
  }

  @TestTemplate
  void testReconcileCorrectsStaleExpandDueTime() throws IOException {
    createAndInsertMakeLake(METALAKE + "_stale");
    String metalake = METALAKE + "_stale";
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("stale-due")
            .withNamespace(NamespaceUtil.ofPolicy(metalake))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withContent(compaction(CRON))
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    PolicyMetaService.getInstance().insertPolicy(policy, false);

    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(policy.id(), PolicyExpandClient.nextExecution(LATER_CRON, "UTC")));
    Instant staleDue = reader.scheduledExecutionTime(policy.id()).orElseThrow();

    new PolicyExpandReconciler(
            writer, MetalakeMetaService.getInstance(), PolicyMetaService.getInstance())
        .reconcileAll();

    Instant corrected = reader.scheduledExecutionTime(policy.id()).orElseThrow();
    Assertions.assertNotEquals(staleDue, corrected);
  }

  @TestTemplate
  void testReconcileRemovesExpandRowForInvalidCron() {
    PolicyEntity bad =
        PolicyEntity.builder()
            .withId(7L)
            .withName("bad")
            .withNamespace(NamespaceUtil.ofPolicy("ml"))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withContent(compaction("not a cron"))
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    BaseMetalake metalake = Mockito.mock(BaseMetalake.class);
    Mockito.when(metalake.name()).thenReturn("ml");

    MetalakeMetaService metalakes = Mockito.mock(MetalakeMetaService.class);
    PolicyMetaService policies = Mockito.mock(PolicyMetaService.class);
    Mockito.when(metalakes.listMetalakes()).thenReturn(List.of(metalake));
    Mockito.when(policies.listPoliciesByNamespace(NamespaceUtil.ofPolicy("ml")))
        .thenReturn(List.of(bad));

    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(7L, PolicyExpandClient.nextExecution(CRON, "UTC")));
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    Assertions.assertTrue(reader.scheduledExecutionTime(7L).isPresent());

    Assertions.assertDoesNotThrow(
        () -> new PolicyExpandReconciler(writer, metalakes, policies).reconcileAll());
    Assertions.assertTrue(reader.scheduledExecutionTime(7L).isEmpty());
  }

  @TestTemplate
  void testReconcileRemovesExpandRowForEverySecondCron() {
    PolicyEntity tooFrequent =
        PolicyEntity.builder()
            .withId(8L)
            .withName("every-second")
            .withNamespace(NamespaceUtil.ofPolicy("ml"))
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withContent(compaction("* * * * * ?"))
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();
    BaseMetalake metalake = Mockito.mock(BaseMetalake.class);
    Mockito.when(metalake.name()).thenReturn("ml");

    MetalakeMetaService metalakes = Mockito.mock(MetalakeMetaService.class);
    PolicyMetaService policies = Mockito.mock(PolicyMetaService.class);
    Mockito.when(metalakes.listMetalakes()).thenReturn(List.of(metalake));
    Mockito.when(policies.listPoliciesByNamespace(NamespaceUtil.ofPolicy("ml")))
        .thenReturn(List.of(tooFrequent));

    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(8L, PolicyExpandClient.nextExecution(CRON, "UTC")));
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    Assertions.assertTrue(reader.scheduledExecutionTime(8L).isPresent());

    Assertions.assertDoesNotThrow(
        () -> new PolicyExpandReconciler(writer, metalakes, policies).reconcileAll());
    Assertions.assertTrue(reader.scheduledExecutionTime(8L).isEmpty());
  }

  @TestTemplate
  void testReconcileRemovesOrphanExpandRow() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(99L, PolicyExpandClient.nextExecution(CRON, "UTC")));
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    Assertions.assertTrue(reader.scheduledExecutionTime(99L).isPresent());

    MetalakeMetaService metalakes = Mockito.mock(MetalakeMetaService.class);
    PolicyMetaService policies = Mockito.mock(PolicyMetaService.class);
    Mockito.when(metalakes.listMetalakes()).thenReturn(List.of());

    new PolicyExpandReconciler(writer, metalakes, policies).reconcileAll();
    Assertions.assertTrue(reader.scheduledExecutionTime(99L).isEmpty());
  }

  private static DataSource entityStoreDataSource() {
    return SqlSessionFactoryHelper.getInstance()
        .getSqlSessionFactory()
        .getConfiguration()
        .getEnvironment()
        .getDataSource();
  }

  private static PolicyContent compaction(String timeTrigger) {
    return PolicyContents.icebergDataCompaction(
        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
        IcebergDataCompactionContent.DEFAULT_REWRITE_OPTIONS,
        timeTrigger,
        timeTrigger == null ? null : "UTC",
        null,
        null,
        null,
        null);
  }
}
