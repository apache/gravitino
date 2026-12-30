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

import com.google.common.base.Preconditions;
import java.util.Objects;
import org.apache.gravitino.maintenance.scheduler.policy.expand.PolicyExpandClient;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.hook.PolicyLifecycleHook;
import org.apache.gravitino.storage.relational.service.PolicyMetaService;

/**
 * Forwards policy create / alter / delete onto {@link PolicyExpandClient} inside the policy
 * transaction.
 *
 * <p>{@link PolicyExpandClient#sync} schedules or removes the expand row from policy content.
 * Delete removes the row by policy id. Invalid cron on create, content alter, or enable throws so
 * the policy change rolls back. Disable, rename, and comment do not fail on a stored cron.
 */
public final class PolicyExpandLifecycleHook implements PolicyLifecycleHook {

  private static final ThreadLocal<PolicyEntity> PREVIOUS_POLICY = new ThreadLocal<>();

  private final PolicyExpandClient expandClient;

  /**
   * @param expandClient writes policy-expand rows on the current SQL session
   */
  public PolicyExpandLifecycleHook(PolicyExpandClient expandClient) {
    this.expandClient = Preconditions.checkNotNull(expandClient);
  }

  @Override
  public void afterPersist(PolicyEntity policy) {
    expandClient.sync(policy);
  }

  @Override
  public void beforeUpdate(PolicyEntity policy) {
    PREVIOUS_POLICY.remove();
    PREVIOUS_POLICY.set(PolicyMetaService.getInstance().getPolicyById(policy.id()));
  }

  @Override
  public void afterUpdate(PolicyEntity policy) {
    PolicyEntity previous = PREVIOUS_POLICY.get();
    PREVIOUS_POLICY.remove();
    boolean contentChanged =
        previous == null || !Objects.equals(previous.content(), policy.content());
    boolean enabling = previous != null && !previous.enabled() && policy.enabled();
    expandClient.sync(policy, contentChanged || enabling);
  }

  @Override
  public void beforeRemove(long policyId) {
    expandClient.remove(policyId);
  }
}
