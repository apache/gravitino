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
package org.apache.gravitino.server.web.rest;

import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.CAN_ACCESS_METADATA;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.CAN_ACCESS_METADATA_AND_TAG;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.LOAD_POLICY_AUTHORIZATION_EXPRESSION;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.LOAD_TAG_AUTHORIZATION_EXPRESSION;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.UNBIND_TAG_POLICY_AUTHORIZATION_EXPRESSION;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.AssociationCheck;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Checks the same permissions as explicit removal against the locked entity's dependencies. */
final class AssociationDeletionCheck implements AssociationCheck {
  private static final int SAMPLE_SIZE = 3;
  private final String metalake;
  private final EntityType type;
  private final String name;
  private final boolean force;

  AssociationDeletionCheck(String metalake, EntityType type, String name, boolean force) {
    this.metalake = metalake;
    this.type = type;
    this.name = name;
    this.force = force;
  }

  @Override
  public void check(List<String> bindings, List<MetadataObject> objects) {
    if (bindings.isEmpty() && objects.isEmpty()) {
      return;
    }
    boolean deletingTag = type == EntityType.TAG;
    List<String> visibleBindings = new ArrayList<>();
    List<String> visibleObjects = new ArrayList<>();
    EntityType peer = deletingTag ? EntityType.POLICY : EntityType.TAG;
    AuthorizationExpressionEvaluator bindingAccess =
        new AuthorizationExpressionEvaluator(
            force
                ? UNBIND_TAG_POLICY_AUTHORIZATION_EXPRESSION
                : deletingTag
                    ? LOAD_POLICY_AUTHORIZATION_EXPRESSION
                    : LOAD_TAG_AUTHORIZATION_EXPRESSION);
    for (String binding : bindings) {
      Map<EntityType, NameIdentifier> context =
          NameIdentifierUtil.splitNameIdentifier(
              metalake,
              peer,
              deletingTag
                  ? NameIdentifierUtil.ofPolicy(metalake, binding)
                  : NameIdentifierUtil.ofTag(metalake, binding));
      if (force) {
        context.put(
            type,
            deletingTag
                ? NameIdentifierUtil.ofTag(metalake, name)
                : NameIdentifierUtil.ofPolicy(metalake, name));
      }
      checkAccess(bindingAccess, context, peer, binding, visibleBindings);
    }
    AuthorizationExpressionEvaluator objectAccess =
        new AuthorizationExpressionEvaluator(
            force ? CAN_ACCESS_METADATA_AND_TAG : CAN_ACCESS_METADATA);
    for (MetadataObject object : objects) {
      EntityType objectType = MetadataObjectUtil.toEntityType(object.type());
      Map<EntityType, NameIdentifier> context =
          NameIdentifierUtil.splitNameIdentifier(
              metalake, objectType, MetadataObjectUtil.toEntityIdent(metalake, object));
      if (force) {
        context.put(EntityType.TAG, NameIdentifierUtil.ofTag(metalake, name));
      }
      checkAccess(objectAccess, context, objectType, object.fullName(), visibleObjects);
    }
    if (!force) {
      String summary = summary(deletingTag ? "policies" : "tags", visibleBindings, bindings.size());
      if (deletingTag) {
        summary += ", " + summary("objects", visibleObjects, objects.size());
      }
      throw new InUseException(
          "%s %s is in use (%s). Remove the associations first or retry with force=true.",
          deletingTag ? "Tag" : "Policy", name, summary);
    }
  }

  private void checkAccess(
      AuthorizationExpressionEvaluator evaluator,
      Map<EntityType, NameIdentifier> context,
      EntityType target,
      String dependency,
      List<String> visible) {
    boolean allowed =
        evaluator.evaluate(
            context, Map.of(), new AuthorizationRequestContext(), Optional.of(target.name()));
    if (force && !allowed) {
      throw new ForbiddenException("Insufficient permission to remove all associations.");
    }
    if (!force && allowed) {
      visible.add(dependency);
    }
  }

  private static String summary(String label, List<String> visible, int total) {
    visible.sort(String::compareTo);
    String sample =
        visible.isEmpty() ? "" : " " + visible.subList(0, Math.min(SAMPLE_SIZE, visible.size()));
    return label
        + ": "
        + visible.size()
        + sample
        + (visible.size() == total ? "" : " (others hidden)");
  }
}
