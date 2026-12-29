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

package org.apache.gravitino.glossary;

import com.google.common.base.Preconditions;
import java.util.Iterator;
import java.util.ServiceLoader;
import org.slf4j.LoggerFactory;

/** Server-owned publication policy. Decisions apply to an exact immutable candidate of one term. */
@FunctionalInterface
public interface TermPublicationPolicy {
  /**
   * Discovers the server policy on the context class loader. With no provider, writes publish on
   * save. Registering more than one provider is a startup configuration error.
   */
  static TermPublicationPolicy load() {
    Iterator<TermPublicationPolicy> providers =
        ServiceLoader.load(TermPublicationPolicy.class).iterator();
    if (!providers.hasNext()) {
      return metalake -> false;
    }
    TermPublicationPolicy policy = providers.next();
    Preconditions.checkState(
        !providers.hasNext(), "Multiple glossary term publication policies are registered");
    LoggerFactory.getLogger(TermPublicationPolicy.class)
        .info("Loaded glossary term publication policy {}", policy.getClass().getName());
    return policy;
  }

  /** Returns whether new definitions and edits in the metalake require a server decision. */
  boolean requiresApproval(String metalake);

  /**
   * Authorizes the current authenticated actor to publish, reject, or return this exact submitted
   * revision to draft.
   */
  default boolean canPublishOrRejectCandidate(
      String metalake, long termId, long candidateRevisionId) {
    return false;
  }
}
