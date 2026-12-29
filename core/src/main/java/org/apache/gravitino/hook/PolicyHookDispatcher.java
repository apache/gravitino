/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.hook;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.PolicyAlreadyExistsException;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.ObjectPolicyResolver;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

public class PolicyHookDispatcher implements PolicyDispatcher {

  private final PolicyDispatcher dispatcher;

  public PolicyHookDispatcher(PolicyDispatcher dispatcher) {
    this.dispatcher = dispatcher;
  }

  @Override
  public String[] listPolicies(String metalake) {
    return dispatcher.listPolicies(metalake);
  }

  @Override
  public PolicyEntity[] listPolicyInfos(String metalake) {
    return dispatcher.listPolicyInfos(metalake);
  }

  @Override
  public PolicyEntity getPolicy(String metalake, String policyName) throws NoSuchPolicyException {
    return dispatcher.getPolicy(metalake, policyName);
  }

  @Override
  public PolicyEntity createPolicy(
      String metalake,
      String name,
      Policy.BuiltInType type,
      String comment,
      boolean enabled,
      PolicyContent content)
      throws PolicyAlreadyExistsException {
    PolicyEntity policy = dispatcher.createPolicy(metalake, name, type, comment, enabled, content);

    // Set the creator as the owner of the policy.
    OwnerDispatcher ownerDispatcher = GravitinoEnv.getInstance().internalOwnerDispatcher();
    if (ownerDispatcher != null) {
      ownerDispatcher.setOwner(
          metalake,
          NameIdentifierUtil.toMetadataObject(
              NameIdentifierUtil.ofPolicy(metalake, name), Entity.EntityType.POLICY),
          PrincipalUtils.getCurrentUserName(),
          Owner.Type.USER);
    }
    return policy;
  }

  @Override
  public PolicyEntity alterPolicy(String metalake, String policyName, PolicyChange... changes) {
    PolicyEntity alteredPolicy = dispatcher.alterPolicy(metalake, policyName, changes);
    if (Arrays.stream(changes).anyMatch(change -> change instanceof PolicyChange.RenamePolicy)) {
      AuthorizationUtils.notifyEntityNameIdMappingChange(
          NameIdentifierUtil.ofPolicy(metalake, policyName), Entity.EntityType.POLICY);
    }
    return alteredPolicy;
  }

  @Override
  public void enablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    dispatcher.enablePolicy(metalake, policyName);
  }

  @Override
  public void disablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    dispatcher.disablePolicy(metalake, policyName);
  }

  @Override
  public boolean deletePolicy(String metalake, String policyName) {
    boolean deleted = dispatcher.deletePolicy(metalake, policyName);
    if (deleted) {
      // A policy created later under the same name gets a new id, so drop the cached mapping.
      AuthorizationUtils.notifyEntityNameIdMappingChange(
          NameIdentifierUtil.ofPolicy(metalake, policyName), Entity.EntityType.POLICY);
    }
    return deleted;
  }

  @Override
  public RelationalEntity<?>[] listTagAssociationsForPolicy(String metalake, String policyName) {
    return dispatcher.listTagAssociationsForPolicy(metalake, policyName);
  }

  @Override
  public PolicyEntity[] listPolicyInfosForMetadataObject(
      String metalake, MetadataObject metadataObject) {
    return dispatcher.listPolicyInfosForMetadataObject(metalake, metadataObject);
  }

  @Override
  public Map<MetadataObject, PolicyEntity[]> listPolicyInfosForMetadataObjects(
      String metalake, List<MetadataObject> metadataObjects) {
    return dispatcher.listPolicyInfosForMetadataObjects(metalake, metadataObjects);
  }

  @Override
  public Map<MetadataObject, ObjectPolicyResolver.ResolutionResult>
      resolvePoliciesForMetadataObjects(String metalake, List<MetadataObject> metadataObjects) {
    return dispatcher.resolvePoliciesForMetadataObjects(metalake, metadataObjects);
  }
}
