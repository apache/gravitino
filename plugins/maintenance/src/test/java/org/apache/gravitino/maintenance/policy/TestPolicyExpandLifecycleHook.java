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
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.maintenance.scheduler.policy.expand.PolicyExpandClient;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

class TestPolicyExpandLifecycleHook extends TestJDBCBackend {

  private static final String CRON = "0 0 2 * * ?";

  @TestTemplate
  void testEnabledMaintenancePolicyIsScheduled() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);

    SessionUtils.doMultipleWithCommit(() -> hook.afterPersist(policy(42L, true, compaction(CRON))));

    Assertions.assertTrue(reader.scheduledExecutionTime(42L).isPresent());
  }

  @TestTemplate
  void testDisabledOrNonMaintenancePolicyRemovesTheRow() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);

    SessionUtils.doMultipleWithCommit(() -> hook.afterPersist(policy(7L, true, compaction(CRON))));
    Assertions.assertTrue(reader.scheduledExecutionTime(7L).isPresent());
    SessionUtils.doMultipleWithCommit(() -> hook.afterUpdate(policy(7L, false, compaction(CRON))));
    Assertions.assertTrue(reader.scheduledExecutionTime(7L).isEmpty());

    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(1L, PolicyExpandClient.nextExecution(CRON, "UTC")));
    Assertions.assertTrue(reader.scheduledExecutionTime(1L).isPresent());
    SessionUtils.doMultipleWithCommit(
        () ->
            hook.afterPersist(
                policy(
                    1L,
                    true,
                    PolicyContents.custom(Map.of(), Set.of(MetadataObject.Type.TABLE), null),
                    Policy.BuiltInType.CUSTOM)));
    Assertions.assertTrue(reader.scheduledExecutionTime(1L).isEmpty());
  }

  @TestTemplate
  void testEverySecondCronIsRejectedOnPersist() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);

    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                SessionUtils.doMultipleWithCommit(
                    () -> hook.afterPersist(policy(55L, true, compaction("* * * * * ?")))));
    Assertions.assertTrue(error.getMessage().contains("once a minute"));
    Assertions.assertTrue(reader.scheduledExecutionTime(55L).isEmpty());
  }

  @TestTemplate
  void testEverySecondCronIsRejectedOnDisabledPersist() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);

    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                SessionUtils.doMultipleWithCommit(
                    () -> hook.afterPersist(policy(56L, false, compaction("* * * * * ?")))));
    Assertions.assertTrue(error.getMessage().contains("once a minute"));
    Assertions.assertTrue(reader.scheduledExecutionTime(56L).isEmpty());
  }

  @TestTemplate
  void testDisableDoesNotFailOnStoredEverySecondCron() throws IOException {
    String metalake = "metalake_for_expand_hook_disable";
    createAndInsertMakeLake(metalake);
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);
    PolicyEntity stored = storedPolicy(metalake, "every-second", true, "* * * * * ?");
    PolicyMetaService.getInstance().insertPolicy(stored, false);
    PolicyEntity disabled =
        PolicyEntity.builder()
            .withId(stored.id())
            .withName(stored.name())
            .withNamespace(stored.namespace())
            .withPolicyType(stored.policyType())
            .withContent(stored.content())
            .withEnabled(false)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();

    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(stored.id(), PolicyExpandClient.nextExecution(CRON, "UTC")));
    Assertions.assertDoesNotThrow(
        () ->
            SessionUtils.doMultipleWithCommit(
                () -> hook.beforeUpdate(disabled), () -> hook.afterUpdate(disabled)));
    Assertions.assertTrue(reader.scheduledExecutionTime(stored.id()).isEmpty());
  }

  @TestTemplate
  void testRenameDoesNotFailOnStoredEverySecondCron() throws IOException {
    String metalake = "metalake_for_expand_hook_rename";
    createAndInsertMakeLake(metalake);
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);
    PolicyEntity stored = storedPolicy(metalake, "every-second", true, "* * * * * ?");
    PolicyMetaService.getInstance().insertPolicy(stored, false);
    PolicyEntity renamed =
        PolicyEntity.builder()
            .withId(stored.id())
            .withName("renamed-every-second")
            .withNamespace(stored.namespace())
            .withPolicyType(stored.policyType())
            .withContent(stored.content())
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();

    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(stored.id(), PolicyExpandClient.nextExecution(CRON, "UTC")));
    Assertions.assertDoesNotThrow(
        () ->
            SessionUtils.doMultipleWithCommit(
                () -> hook.beforeUpdate(renamed), () -> hook.afterUpdate(renamed)));
    Assertions.assertTrue(reader.scheduledExecutionTime(stored.id()).isEmpty());
  }

  @TestTemplate
  void testEnableRejectsStoredEverySecondCron() throws IOException {
    String metalake = "metalake_for_expand_hook_enable";
    createAndInsertMakeLake(metalake);
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);
    PolicyEntity stored = storedPolicy(metalake, "every-second", false, "* * * * * ?");
    PolicyMetaService.getInstance().insertPolicy(stored, false);
    PolicyEntity enabled =
        PolicyEntity.builder()
            .withId(stored.id())
            .withName(stored.name())
            .withNamespace(stored.namespace())
            .withPolicyType(stored.policyType())
            .withContent(stored.content())
            .withEnabled(true)
            .withAuditInfo(AuditInfo.EMPTY)
            .build();

    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                SessionUtils.doMultipleWithCommit(
                    () -> hook.beforeUpdate(enabled), () -> hook.afterUpdate(enabled)));
    Assertions.assertTrue(error.getMessage().contains("once a minute"));
  }

  @TestTemplate
  void testDeleteRemovesByPolicyId() {
    PolicyExpandClient writer = PolicyExpandClient.joiningCurrentTransaction();
    PolicyExpandClient reader = PolicyExpandClient.forReads(entityStoreDataSource());
    PolicyExpandLifecycleHook hook = new PolicyExpandLifecycleHook(writer);

    SessionUtils.doMultipleWithCommit(
        () -> writer.scheduleAt(11L, PolicyExpandClient.nextExecution(CRON, "UTC")));
    Assertions.assertTrue(reader.scheduledExecutionTime(11L).isPresent());

    SessionUtils.doMultipleWithCommit(() -> hook.beforeRemove(11L));
    Assertions.assertTrue(reader.scheduledExecutionTime(11L).isEmpty());
  }

  private static DataSource entityStoreDataSource() {
    return SqlSessionFactoryHelper.getInstance()
        .getSqlSessionFactory()
        .getConfiguration()
        .getEnvironment()
        .getDataSource();
  }

  private static PolicyEntity storedPolicy(
      String metalake, String name, boolean enabled, String timeTrigger) {
    return PolicyEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withNamespace(NamespaceUtil.ofPolicy(metalake))
        .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
        .withContent(compaction(timeTrigger))
        .withEnabled(enabled)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
  }

  private static PolicyEntity policy(long id, boolean enabled, PolicyContent content) {
    return policy(id, enabled, content, Policy.BuiltInType.ICEBERG_COMPACTION);
  }

  private static PolicyEntity policy(
      long id, boolean enabled, PolicyContent content, Policy.BuiltInType type) {
    return PolicyEntity.builder()
        .withId(id)
        .withName("nightly")
        .withNamespace(NamespaceUtil.ofPolicy("ml"))
        .withPolicyType(type)
        .withContent(content)
        .withEnabled(enabled)
        .withAuditInfo(AuditInfo.EMPTY)
        .build();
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
