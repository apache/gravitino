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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.gravitino.Config;
import org.apache.gravitino.maintenance.policy.MaintenanceMinIntervalConfigs;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestMaintenanceSchedulerPools {

  @Test
  void testDefaultCommitMinIntervalUsesPolicyDefault() {
    Config config = new Config(false) {};
    PolicyEntity policy = mock(PolicyEntity.class);
    when(policy.policyType()).thenReturn(Policy.BuiltInType.ICEBERG_COMPACTION);
    PolicyMetaService policies = mock(PolicyMetaService.class);
    when(policies.getPolicyById(7L)).thenReturn(policy);

    Assertions.assertEquals(
        MaintenanceMinIntervalConfigs.minIntervalMs(config, policy),
        MaintenanceSchedulerPools.defaultCommitMinIntervalMs(config, policies, 7L));
  }

  @Test
  void testDefaultCommitMinIntervalIsNullWhenPolicyMissing() {
    PolicyMetaService policies = mock(PolicyMetaService.class);
    when(policies.getPolicyById(8L)).thenReturn(null);

    Assertions.assertNull(
        MaintenanceSchedulerPools.defaultCommitMinIntervalMs(new Config(false) {}, policies, 8L));
  }
}
