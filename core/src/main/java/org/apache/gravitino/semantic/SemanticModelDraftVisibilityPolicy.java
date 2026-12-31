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
package org.apache.gravitino.semantic;

import java.security.Principal;
import org.apache.gravitino.NameIdentifier;

/** Decides whether a caller with read access may see a Semantic Model draft. */
public interface SemanticModelDraftVisibilityPolicy {

  /**
   * Returns whether the given caller may see drafts of the specified Semantic Model.
   *
   * <p>By default, only callers who can modify the model may see its drafts. Deployments that gate
   * publication may register an implementation via {@link java.util.ServiceLoader} to allow
   * additional callers to view drafts without replacing their authorizer.
   *
   * @param principal The caller principal.
   * @param semanticModel The normalized Semantic Model identifier.
   * @return True to allow the caller to see drafts, or false otherwise.
   */
  boolean canViewDraft(Principal principal, NameIdentifier semanticModel);
}
