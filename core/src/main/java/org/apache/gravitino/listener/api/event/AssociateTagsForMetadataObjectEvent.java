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

package org.apache.gravitino.listener.api.event;

import java.util.Arrays;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.annotation.DeveloperApi;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.MetadataObjectUtil;

/**
 * Represents an event that is triggered upon successfully associating tags with a metadata object.
 */
@DeveloperApi
public final class AssociateTagsForMetadataObjectEvent extends TagEvent {
  private final MetadataObject.Type objectType;
  private final String[] tagsToAdd;
  private final String[] tagsToRemove;
  private final String[] associatedTags;
  private final TagValue[] tagValuesToAdd;
  private final TagValue[] tagValuesToRemove;
  private final boolean actualDeltasAvailable;

  /**
   * Constructs an instance of {@code AssociateTagsForMetadataObjectEvent}.
   *
   * @param user The username of the individual who initiated the tag association.
   * @param metalake The metalake from which the tags were associated.
   * @param metadataObject The metadata object with which the tags were associated.
   * @param tagsToAdd The tags that were added.
   * @param tagsToRemove The tags that were removed.
   * @param associatedTags The resulting list of associated tags after the operation.
   */
  public AssociateTagsForMetadataObjectEvent(
      String user,
      String metalake,
      MetadataObject metadataObject,
      String[] tagsToAdd,
      String[] tagsToRemove,
      String[] associatedTags) {
    this(
        user,
        metalake,
        metadataObject,
        tagValues(tagsToAdd),
        tagValues(tagsToRemove),
        associatedTags);
  }

  /**
   * Constructs an instance of {@code AssociateTagsForMetadataObjectEvent}.
   *
   * @param user The username of the individual who initiated the tag association.
   * @param metalake The metalake from which the tags were associated.
   * @param metadataObject The metadata object with which the tags were associated.
   * @param tagsToAdd The tag values that were added.
   * @param tagsToRemove The tag values that were removed.
   * @param associatedTags The resulting list of associated tags after the operation.
   */
  public AssociateTagsForMetadataObjectEvent(
      String user,
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      String[] associatedTags) {
    this(user, metalake, metadataObject, tagsToAdd, tagsToRemove, associatedTags, false);
  }

  /**
   * Constructs an association event with explicit change attribution availability.
   *
   * @param user The initiating user.
   * @param metalake The containing metalake.
   * @param metadataObject The associated object.
   * @param tagsToAdd The added pairs, or the legacy request additions.
   * @param tagsToRemove The removed pairs, or the legacy request removals.
   * @param associatedTags The final associated tag names.
   * @param actualDeltasAvailable Whether the pair arrays describe actual transaction changes.
   */
  public AssociateTagsForMetadataObjectEvent(
      String user,
      String metalake,
      MetadataObject metadataObject,
      TagValue[] tagsToAdd,
      TagValue[] tagsToRemove,
      String[] associatedTags,
      boolean actualDeltasAvailable) {
    super(user, MetadataObjectUtil.toEntityIdent(metalake, metadataObject));
    this.actualDeltasAvailable = actualDeltasAvailable;
    this.objectType = metadataObject.type();
    this.tagsToAdd = tagNames(tagsToAdd);
    this.tagsToRemove = tagNames(tagsToRemove);
    this.associatedTags = associatedTags != null ? associatedTags.clone() : new String[0];
    this.tagValuesToAdd = copyTagValues(tagsToAdd);
    this.tagValuesToRemove = copyTagValues(tagsToRemove);
  }

  /**
   * Indicates whether the pair arrays describe actual changes.
   *
   * <p>V1 events retain the legacy request payload and return false. V2 events return true when the
   * store provides explicit change attribution; an unavailable delta is not a known no-op.
   *
   * @return Whether actual additions and removals are available.
   */
  public boolean hasActualDeltas() {
    return actualDeltasAvailable;
  }

  /**
   * Provides the type of metadata object associated with this event.
   *
   * @return The type of metadata object.
   */
  public MetadataObject.Type objectType() {
    return objectType;
  }

  /**
   * Provides the tags that were added in this operation.
   *
   * @return An array of tag names that were added.
   */
  public String[] tagsToAdd() {
    return tagsToAdd.clone();
  }

  /**
   * Provides the tags that were removed in this operation.
   *
   * @return An array of tag names that were removed.
   */
  public String[] tagsToRemove() {
    return tagsToRemove.clone();
  }

  /**
   * Provides the tag values that were added in this operation.
   *
   * @return An array of tag values that were added.
   */
  public TagValue[] tagValuesToAdd() {
    return tagValuesToAdd.clone();
  }

  /**
   * Provides the tag values that were removed in this operation.
   *
   * @return An array of tag values that were removed.
   */
  public TagValue[] tagValuesToRemove() {
    return tagValuesToRemove.clone();
  }

  /**
   * Provides the resulting list of associated tags after the operation.
   *
   * @return An array of tag names representing the associated tags.
   */
  public String[] associatedTags() {
    return associatedTags.clone();
  }

  /**
   * Returns the type of operation.
   *
   * @return The operation type.
   */
  @Override
  public OperationType operationType() {
    return OperationType.ASSOCIATE_TAGS_FOR_METADATA_OBJECT;
  }

  private static TagValue[] tagValues(String[] tagNames) {
    if (tagNames == null) {
      return new TagValue[0];
    }

    return Arrays.stream(tagNames).map(TagValue::noValue).toArray(TagValue[]::new);
  }

  private static String[] tagNames(TagValue[] tagValues) {
    if (tagValues == null) {
      return new String[0];
    }

    return Arrays.stream(tagValues).map(TagValue::name).toArray(String[]::new);
  }

  private static TagValue[] copyTagValues(TagValue[] tagValues) {
    return tagValues == null ? new TagValue[0] : tagValues.clone();
  }
}
