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

import org.apache.gravitino.annotation.Evolving;

/** Status of a published Semantic Model dataset's source reference check. */
@Evolving
public enum SourceReferenceStatus {
  /** The declared source name resolves to the exact saved source identity. */
  MATCHED,
  /**
   * The declared source name no longer resolves to the saved source, and the original source
   * identity was resolved at a new name with caller permission.
   */
  RENAMED,
  /** The saved source identity no longer exists and the declared source name does not exist. */
  MISSING,
  /**
   * The declared source name now resolves to a different object than the saved source identity
   * (same-name replacement).
   */
  REPLACED,
  /**
   * Source identity cannot be verified (for example, a legacy model without saved source bindings,
   * or the caller lacks permission to verify the source).
   */
  UNKNOWN
}
