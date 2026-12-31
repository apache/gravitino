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

package org.apache.gravitino.tag;

import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;

/**
 * Interface for supporting getting or associate tags to objects. This interface will be mixed with
 * metadata objects to provide tag operations.
 */
@Evolving
public interface SupportsTags {

  /**
   * List all the tag names for the specific object.
   *
   * @return The list of tag names.
   */
  String[] listTags();

  /**
   * List the visible tag names and whether authorization filtering omitted other tags.
   *
   * <p>The default implementation preserves compatibility with existing implementations but cannot
   * detect omitted tags. Implementations that support authorization filtering should override this
   * method.
   *
   * @return The visible tag names and authorization-filtering status.
   */
  default TagList<String> listTagsWithVisibility() {
    return new TagList<>(listTags(), false);
  }

  /**
   * List all the tags with details for the specific object.
   *
   * @return The list of tags.
   */
  Tag[] listTagsInfo();

  /**
   * List the visible tags with details and whether authorization filtering omitted other tags.
   *
   * <p>The default implementation preserves compatibility with existing implementations but cannot
   * detect omitted tags. Implementations that support authorization filtering should override this
   * method.
   *
   * @return The visible tags and authorization-filtering status.
   */
  default TagList<Tag> listTagsInfoWithVisibility() {
    return new TagList<>(listTagsInfo(), false);
  }

  /**
   * Get a tag by its name for the specific object.
   *
   * @param name The name of the tag.
   * @return The tag.
   * @throws NoSuchTagException If the tag does not associate with the object.
   */
  Tag getTag(String name) throws NoSuchTagException;

  /**
   * Associate tags with no value to the specific object. The tagsToAdd will be added to the object,
   * and the tagsToRemove will be removed from the object. If any tag in tagsToAdd does not exist,
   * including a tag dropped or renamed while the call runs, the call fails and nothing is changed.
   * Missing tags in tagsToRemove are ignored. If the same tag is in both tagsToAdd and
   * tagsToRemove, it will be ignored.
   *
   * <p>Adding a tag without a value when the object already has valued assignments for that tag is
   * a successful no-op: existing values are preserved, including for tags that require values. This
   * does not change conflict handling for duplicate valueless assignments in the v1 API.
   *
   * @param tagsToAdd The array of tag names to be added to the object.
   * @param tagsToRemove The array of tag names to be removed from the object.
   * @return The array of tag names that are associated with the object.
   * @throws NoSuchTagException If any tag in tagsToAdd does not exist.
   * @throws TagAlreadyAssociatedException If the association cannot be applied.
   */
  String[] associateTags(String[] tagsToAdd, String[] tagsToRemove)
      throws NoSuchTagException, TagAlreadyAssociatedException;

  /**
   * Associate tag values to the specific object.
   *
   * <p>Tags accept at most one value per object by default. Adding a new value replaces the old
   * value. A batch with several distinct values fails unless all values already exist. Submit only
   * the desired value for replacement, so retrying the same request remains a no-op. With tag
   * property {@code multiValue=true}, additions are incremental, up to ten distinct values per
   * object. Removals and additions are applied atomically, and the limit is checked after removals.
   *
   * <p>New values in {@code tagsToAdd} use {@link TagValue#validateValue(String)}. Removal values
   * match exactly and may contain legacy values that no longer satisfy the rules for new values.
   * Adding a tag without a value to an existing valued assignment succeeds without changing its
   * values, including for tags that require values.
   *
   * <p>If any tag in {@code tagsToAdd} does not exist, including a tag dropped or renamed while the
   * call runs, the call fails and nothing is changed. Missing tags in {@code tagsToRemove} are
   * ignored.
   *
   * @param tagsToAdd The tag values to be added to the object.
   * @param tagsToRemove The tag values to be removed from the object.
   * @return The array of tag names that are associated with the object.
   * @throws NoSuchTagException If any tag in tagsToAdd does not exist.
   * @throws TagAlreadyAssociatedException If the association cannot be applied.
   */
  default String[] associateTags(TagValue[] tagsToAdd, TagValue[] tagsToRemove)
      throws NoSuchTagException, TagAlreadyAssociatedException {
    throw new UnsupportedOperationException(
        "The associateTags(TagValue[], TagValue[]) method is not supported.");
  }
}
