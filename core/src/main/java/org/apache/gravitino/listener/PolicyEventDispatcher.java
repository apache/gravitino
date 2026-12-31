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
package org.apache.gravitino.listener;

import java.util.List;
import java.util.Map;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.listener.api.event.policy.AlterPolicyEvent;
import org.apache.gravitino.listener.api.event.policy.AlterPolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.AlterPolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.CreatePolicyEvent;
import org.apache.gravitino.listener.api.event.policy.CreatePolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.CreatePolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.DeletePolicyEvent;
import org.apache.gravitino.listener.api.event.policy.DeletePolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.DeletePolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.DisablePolicyEvent;
import org.apache.gravitino.listener.api.event.policy.DisablePolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.DisablePolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.EnablePolicyEvent;
import org.apache.gravitino.listener.api.event.policy.EnablePolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.EnablePolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.GetPolicyEvent;
import org.apache.gravitino.listener.api.event.policy.GetPolicyFailureEvent;
import org.apache.gravitino.listener.api.event.policy.GetPolicyPreEvent;
import org.apache.gravitino.listener.api.event.policy.ListPoliciesEvent;
import org.apache.gravitino.listener.api.event.policy.ListPoliciesFailureEvent;
import org.apache.gravitino.listener.api.event.policy.ListPoliciesPreEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosFailureEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosForMetadataObjectEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosForMetadataObjectFailureEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosForMetadataObjectPreEvent;
import org.apache.gravitino.listener.api.event.policy.ListPolicyInfosPreEvent;
import org.apache.gravitino.listener.api.info.PolicyInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.policy.ObjectPolicyResolver;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * {@code PolicyEventDispatcher} is a decorator for {@link PolicyDispatcher} that not only delegates
 * policy operations to the underlying policy dispatcher but also dispatches corresponding events to
 * an {@link EventBus} after each operation is completed. This allows for event-driven workflows or
 * monitoring of policy operations.
 */
public class PolicyEventDispatcher implements PolicyDispatcher {
  private final EventBus eventBus;
  private final PolicyDispatcher dispatcher;

  public PolicyEventDispatcher(EventBus eventBus, PolicyDispatcher dispatcher) {
    this.eventBus = eventBus;
    this.dispatcher = dispatcher;
  }

  @Override
  public String[] listPolicies(String metalake) {
    eventBus.dispatchEvent(new ListPoliciesPreEvent(PrincipalUtils.getCurrentUserName(), metalake));
    try {
      String[] policyNames = dispatcher.listPolicies(metalake);
      eventBus.dispatchEvent(
          new ListPoliciesEvent(
              PrincipalUtils.getCurrentUserName(),
              metalake,
              policyNames != null ? policyNames.length : -1));
      return policyNames;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListPoliciesFailureEvent(PrincipalUtils.getCurrentUserName(), metalake, e));
      throw e;
    }
  }

  @Override
  public PolicyEntity[] listPolicyInfos(String metalake) {
    eventBus.dispatchEvent(
        new ListPolicyInfosPreEvent(PrincipalUtils.getCurrentUserName(), metalake));
    try {
      PolicyEntity[] policies = dispatcher.listPolicyInfos(metalake);
      eventBus.dispatchEvent(
          new ListPolicyInfosEvent(
              PrincipalUtils.getCurrentUserName(),
              metalake,
              policies != null ? policies.length : -1));
      return policies;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListPolicyInfosFailureEvent(PrincipalUtils.getCurrentUserName(), metalake, e));
      throw e;
    }
  }

  @Override
  public PolicyEntity getPolicy(String metalake, String policyName) throws NoSuchPolicyException {
    eventBus.dispatchEvent(
        new GetPolicyPreEvent(
            PrincipalUtils.getCurrentUserName(),
            NameIdentifierUtil.ofPolicy(metalake, policyName)));
    try {
      PolicyEntity policy = dispatcher.getPolicy(metalake, policyName);
      PolicyInfo policyInfo = toPolicyInfo(policy);
      eventBus.dispatchEvent(
          new GetPolicyEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              policyInfo));
      return policy;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new GetPolicyFailureEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              e));
      throw e;
    }
  }

  @Override
  public PolicyEntity createPolicy(
      String metalake,
      String name,
      Policy.BuiltInType type,
      String comment,
      boolean enabled,
      PolicyContent content) {
    PolicyInfo policyInfo = new PolicyInfo(name, type.name(), comment, enabled, content, null);
    eventBus.dispatchEvent(
        new CreatePolicyPreEvent(
            PrincipalUtils.getCurrentUserName(),
            NameIdentifierUtil.ofPolicy(metalake, name),
            policyInfo));
    try {
      PolicyEntity policy =
          dispatcher.createPolicy(metalake, name, type, comment, enabled, content);
      eventBus.dispatchEvent(
          new CreatePolicyEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, name),
              toPolicyInfo(policy)));
      return policy;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new CreatePolicyFailureEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, name),
              e,
              policyInfo));
      throw e;
    }
  }

  @Override
  public PolicyEntity alterPolicy(String metalake, String policyName, PolicyChange... changes) {
    AlterPolicyPreEvent preEvent =
        new AlterPolicyPreEvent(
            PrincipalUtils.getCurrentUserName(),
            NameIdentifierUtil.ofPolicy(metalake, policyName),
            changes);

    eventBus.dispatchEvent(preEvent);
    try {
      PolicyEntity policy = dispatcher.alterPolicy(metalake, policyName, changes);
      eventBus.dispatchEvent(
          new AlterPolicyEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              changes,
              toPolicyInfo(policy)));
      return policy;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new AlterPolicyFailureEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              e,
              changes));
      throw e;
    }
  }

  @Override
  public void enablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    NameIdentifier identifier = NameIdentifierUtil.ofPolicy(metalake, policyName);
    eventBus.dispatchEvent(
        new EnablePolicyPreEvent(PrincipalUtils.getCurrentUserName(), identifier));
    try {
      dispatcher.enablePolicy(metalake, policyName);
      eventBus.dispatchEvent(
          new EnablePolicyEvent(PrincipalUtils.getCurrentUserName(), identifier));
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new EnablePolicyFailureEvent(PrincipalUtils.getCurrentUserName(), identifier, e));
      throw e;
    }
  }

  @Override
  public void disablePolicy(String metalake, String policyName) throws NoSuchPolicyException {
    NameIdentifier identifier = NameIdentifierUtil.ofPolicy(metalake, policyName);
    eventBus.dispatchEvent(
        new DisablePolicyPreEvent(PrincipalUtils.getCurrentUserName(), identifier));
    try {
      dispatcher.disablePolicy(metalake, policyName);
      eventBus.dispatchEvent(
          new DisablePolicyEvent(PrincipalUtils.getCurrentUserName(), identifier));
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new DisablePolicyFailureEvent(PrincipalUtils.getCurrentUserName(), identifier, e));
      throw e;
    }
  }

  @Override
  public boolean deletePolicy(String metalake, String policyName) {
    DeletePolicyPreEvent preEvent =
        new DeletePolicyPreEvent(
            PrincipalUtils.getCurrentUserName(), NameIdentifierUtil.ofPolicy(metalake, policyName));

    eventBus.dispatchEvent(preEvent);
    try {
      boolean isExists = dispatcher.deletePolicy(metalake, policyName);
      eventBus.dispatchEvent(
          new DeletePolicyEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              isExists));
      return isExists;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new DeletePolicyFailureEvent(
              PrincipalUtils.getCurrentUserName(),
              NameIdentifierUtil.ofPolicy(metalake, policyName),
              e));
      throw e;
    }
  }

  @Override
  public RelationalEntity<?>[] listTagAssociationsForPolicy(String metalake, String policyName) {
    return dispatcher.listTagAssociationsForPolicy(metalake, policyName);
  }

  @Override
  public PolicyEntity[] listPolicyInfosForMetadataObject(
      String metalake, MetadataObject metadataObject) {
    eventBus.dispatchEvent(
        new ListPolicyInfosForMetadataObjectPreEvent(
            PrincipalUtils.getCurrentUserName(), metalake, metadataObject));
    try {
      PolicyEntity[] policies =
          dispatcher.listPolicyInfosForMetadataObject(metalake, metadataObject);
      eventBus.dispatchEvent(
          new ListPolicyInfosForMetadataObjectEvent(
              PrincipalUtils.getCurrentUserName(),
              metalake,
              metadataObject,
              policies != null ? policies.length : -1));
      return policies;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListPolicyInfosForMetadataObjectFailureEvent(
              PrincipalUtils.getCurrentUserName(), metalake, metadataObject, e));
      throw e;
    }
  }

  @Override
  public Map<MetadataObject, PolicyEntity[]> listPolicyInfosForMetadataObjects(
      String metalake, List<MetadataObject> metadataObjects) {
    metadataObjects.forEach(
        object ->
            eventBus.dispatchEvent(
                new ListPolicyInfosForMetadataObjectPreEvent(
                    PrincipalUtils.getCurrentUserName(), metalake, object)));
    try {
      Map<MetadataObject, PolicyEntity[]> results =
          dispatcher.listPolicyInfosForMetadataObjects(metalake, metadataObjects);
      metadataObjects.forEach(
          object -> {
            PolicyEntity[] policies = results.get(object);
            eventBus.dispatchEvent(
                new ListPolicyInfosForMetadataObjectEvent(
                    PrincipalUtils.getCurrentUserName(),
                    metalake,
                    object,
                    policies != null ? policies.length : -1));
          });
      return results;
    } catch (Exception e) {
      metadataObjects.forEach(
          object ->
              eventBus.dispatchEvent(
                  new ListPolicyInfosForMetadataObjectFailureEvent(
                      PrincipalUtils.getCurrentUserName(), metalake, object, e)));
      throw e;
    }
  }

  private PolicyInfo toPolicyInfo(PolicyEntity policy) {
    return new PolicyInfo(
        policy.name(),
        policy.policyType().name(),
        policy.comment(),
        policy.enabled(),
        policy.content(),
        policy.auditInfo());
  }

  @Override
  public Map<MetadataObject, ObjectPolicyResolver.ResolutionResult>
      resolvePoliciesForMetadataObjects(String metalake, List<MetadataObject> metadataObjects) {
    metadataObjects.forEach(
        object ->
            eventBus.dispatchEvent(
                new ListPolicyInfosForMetadataObjectPreEvent(
                    PrincipalUtils.getCurrentUserName(), metalake, object)));
    try {
      Map<MetadataObject, ObjectPolicyResolver.ResolutionResult> results =
          dispatcher.resolvePoliciesForMetadataObjects(metalake, metadataObjects);
      metadataObjects.forEach(
          object -> {
            ObjectPolicyResolver.ResolutionResult resolution = results.get(object);
            PolicyEntity[] policies = resolution == null ? null : resolution.policies();
            eventBus.dispatchEvent(
                new ListPolicyInfosForMetadataObjectEvent(
                    PrincipalUtils.getCurrentUserName(),
                    metalake,
                    object,
                    policies != null ? policies.length : -1));
          });
      return results;
    } catch (Exception e) {
      metadataObjects.forEach(
          object ->
              eventBus.dispatchEvent(
                  new ListPolicyInfosForMetadataObjectFailureEvent(
                      PrincipalUtils.getCurrentUserName(), metalake, object, e)));
      throw e;
    }
  }
}
