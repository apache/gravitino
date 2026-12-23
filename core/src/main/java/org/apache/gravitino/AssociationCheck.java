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
package org.apache.gravitino;

import java.util.List;
import org.apache.gravitino.exceptions.InUseException;

/** Checks the associations that would be removed while the tag or policy is locked. */
@FunctionalInterface
public interface AssociationCheck {
  /** Reject deletion if any user-managed association remains. */
  AssociationCheck RESTRICT =
      (bindings, objects) -> {
        if (!bindings.isEmpty() || !objects.isEmpty()) {
          throw new InUseException(
              "Cannot delete while in use by %d bindings and %d objects.",
              bindings.size(), objects.size());
        }
      };

  /**
   * Throws if removing the supplied associations is not allowed.
   *
   * @param bindings linked policy names for a tag, or user tag names for a policy
   * @param objects objects directly assigned to the tag
   */
  void check(List<String> bindings, List<MetadataObject> objects);
}
