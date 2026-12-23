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
import java.util.Map;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyExistsException;
import org.apache.gravitino.policy.PolicyAssociationSelector;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagAssociationResult;
import org.apache.gravitino.tag.TagChange;
import org.apache.gravitino.tag.TagDispatcher;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.tag.TagValueConstraint;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

public class TagHookDispatcher implements TagDispatcher {

  private final TagDispatcher dispatcher;

  public TagHookDispatcher(TagDispatcher dispatcher) {
    this.dispatcher = dispatcher;
  }

  @Override
  public String[] listTags(String metalake) {
    return dispatcher.listTags(metalake);
  }

  @Override
  public Tag[] listTagsInfo(String metalake) {
    return dispatcher.listTagsInfo(metalake);
  }

  @Override
  public Tag getTag(String metalake, String name) throws NoSuchTagException {
    return dispatcher.getTag(metalake, name);
  }

  @Override
  public Tag createTag(
      String metalake, String name, String comment, Map<String, String> properties) {
    return createTag(metalake, name, comment, properties, TagValueConstraint.anyValue());
  }

  @Override
  public Tag createTag(
      String metalake,
      String name,
      String comment,
      Map<String, String> properties,
      TagValueConstraint valueConstraint) {
    Tag tag = dispatcher.createTag(metalake, name, comment, properties, valueConstraint);

    // Set the creator as the owner of the tag.
    OwnerDispatcher ownerDispatcher = GravitinoEnv.getInstance().internalOwnerDispatcher();
    if (ownerDispatcher != null) {
      ownerDispatcher.setOwner(
          metalake,
          NameIdentifierUtil.toMetadataObject(
              NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG),
          PrincipalUtils.getCurrentUserName(),
          Owner.Type.USER);
    }

    return tag;
  }

  @Override
  public Tag alterTag(String metalake, String name, TagChange... changes)
      throws IllegalArgumentException, TagAlreadyExistsException {
    Tag alteredTag = dispatcher.alterTag(metalake, name, changes);
    if (Arrays.stream(changes).anyMatch(change -> change instanceof TagChange.RenameTag)) {
      AuthorizationUtils.notifyEntityNameIdMappingChange(
          NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG);
    }
    return alteredTag;
  }

  @Override
  public boolean deleteTag(String metalake, String name) {
    boolean deleted = dispatcher.deleteTag(metalake, name);
    if (deleted) {
      // A tag created later under the same name gets a new id, so drop the cached mapping.
      AuthorizationUtils.notifyEntityNameIdMappingChange(
          NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG);
    }
    return deleted;
  }

  @Override
  public MetadataObject[] listMetadataObjectsForTag(String metalake, String name) {
    return dispatcher.listMetadataObjectsForTag(metalake, name);
  }

  @Override
  public MetadataObject[] listMetadataObjectsForTag(String metalake, String name, String value) {
    return dispatcher.listMetadataObjectsForTag(metalake, name, value);
  }

  @Override
  public RelationalEntity<?>[] listPolicyAssociationsForTag(String metalake, String name) {
    return dispatcher.listPolicyAssociationsForTag(metalake, name);
  }

  @Override
  public void addPolicyForTag(
      String metalake, String tagName, String policyName, PolicyAssociationSelector selector) {
    dispatcher.addPolicyForTag(metalake, tagName, policyName, selector);
  }

  @Override
  public void replacePolicySelector(
      String metalake,
      String tagName,
      String policyName,
      PolicyAssociationSelector currentSelector,
      PolicyAssociationSelector newSelector) {
    dispatcher.replacePolicySelector(metalake, tagName, policyName, currentSelector, newSelector);
  }

  @Override
  public void removePolicyFromTag(String metalake, String tagName, String policyName) {
    dispatcher.removePolicyFromTag(metalake, tagName, policyName);
  }

  @Override
  public String[] listTagsForMetadataObject(String metalake, MetadataObject metadataObject) {
    return dispatcher.listTagsForMetadataObject(metalake, metadataObject);
  }

  @Override
  public Tag[] listTagsInfoForMetadataObject(String metalake, MetadataObject metadataObject) {
    return dispatcher.listTagsInfoForMetadataObject(metalake, metadataObject);
  }

  @Override
  public String[] associateTagsForMetadataObject(
      String metalake, MetadataObject metadataObject, String[] tagsToAdd, String[] tagsToRemove) {
    return dispatcher.associateTagsForMetadataObject(
        metalake, metadataObject, tagsToAdd, tagsToRemove);
  }

  @Override
  public String[] associateTagValuesForMetadataObject(
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove) {
    return dispatcher.associateTagValuesForMetadataObject(
        metalake, metadataObject, tagsToAdd, tagsToRemove);
  }

  @Override
  public TagAssociationResult associateTagValuesWithResult(
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove) {
    return dispatcher.associateTagValuesWithResult(
        metalake, metadataObject, tagsToAdd, tagsToRemove);
  }

  @Override
  public Tag getTagForMetadataObject(String metalake, MetadataObject metadataObject, String name) {
    return dispatcher.getTagForMetadataObject(metalake, metadataObject, name);
  }
}
