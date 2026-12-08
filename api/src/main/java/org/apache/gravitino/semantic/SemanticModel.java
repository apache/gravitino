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

import java.util.Collections;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.Audit;
import org.apache.gravitino.annotation.Evolving;
import org.apache.gravitino.domain.SupportsDomains;
import org.apache.gravitino.glossary.SupportsMetricTerms;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.ontology.SupportsOntologyMappings;
import org.apache.gravitino.policy.SupportsPolicies;
import org.apache.gravitino.tag.SupportsTags;

/**
 * A schema-scoped analytical Semantic Model managed by Gravitino. The entity composes its immutable
 * Ossie-compatible definition with Gravitino properties and audit information.
 */
@Evolving
public interface SemanticModel extends SemanticModelRevision {

  /** The publication status of a Semantic Model revision. */
  enum Status {
    /** Saved and awaiting publication. */
    DRAFT,
    /** Published as the active revision at least once. */
    PUBLISHED
  }

  /**
   * The property key for the Apache Ossie document version.
   *
   * <p>For native Semantic Model creation, Gravitino persists {@link OssieVersion#DEFAULT_VERSION}
   * when this property is omitted and preserves explicitly supplied non-blank values. The persisted
   * value is retained if the server default changes later.
   *
   * <p>This property can be updated or removed. If it is absent, Ossie exports use the current
   * default version.
   */
  String PROPERTY_OSSIE_VERSION = "ossie-version";

  /**
   * Returns the Semantic Model name.
   *
   * @return The Semantic Model name.
   */
  String name();

  /**
   * Returns the Semantic Model comment.
   *
   * @return The comment, or {@code null} if it is not set.
   */
  @Nullable
  String comment();

  /**
   * Returns the immutable Semantic Model definition.
   *
   * @return The Semantic Model definition.
   */
  SemanticModelDefinition definition();

  /**
   * Returns the Gravitino-specific properties of the Semantic Model. Implementations must return an
   * immutable map or a defensive copy.
   *
   * @return The Semantic Model properties, or an empty map if no properties are set.
   */
  default Map<String, String> properties() {
    return Collections.emptyMap();
  }

  /**
   * Returns the tag operations for this Semantic Model.
   *
   * @return The {@link SupportsTags} if the Semantic Model supports tag operations.
   * @throws UnsupportedOperationException If the Semantic Model does not support tag operations.
   */
  default SupportsTags supportsTags() {
    throw new UnsupportedOperationException("Semantic Model does not support tag operations.");
  }

  /**
   * Returns the domain operations for this Semantic Model.
   *
   * @return The {@link SupportsDomains} if the Semantic Model supports domain operations.
   * @throws UnsupportedOperationException If the Semantic Model does not support domain operations.
   */
  default SupportsDomains supportsDomains() {
    throw new UnsupportedOperationException("Semantic Model does not support domain operations.");
  }

  /**
   * Returns the glossary term operations for bindings on the model itself.
   *
   * <p>The Gravitino Java client currently inherits the default implementation, which throws {@link
   * UnsupportedOperationException}. Use {@code GET} to list terms or {@code POST} to add or remove
   * terms at {@code /api/metalakes/{metalake}/objects/semantic_model/{fullName}/terms}.
   *
   * @return Direct glossary term operations for this model.
   * @throws UnsupportedOperationException If the implementation does not support direct term
   *     bindings.
   */
  default SupportsTerms supportsTerms() {
    throw new UnsupportedOperationException("Semantic Model does not support glossary terms.");
  }

  /**
   * Returns the glossary term operations for the metrics of this Semantic Model.
   *
   * @return The {@link SupportsMetricTerms} if the Semantic Model supports glossary term
   *     operations.
   * @throws UnsupportedOperationException If the Semantic Model does not support glossary term
   *     operations.
   */
  default SupportsMetricTerms supportsMetricTerms() {
    throw new UnsupportedOperationException(
        "Semantic Model does not support glossary term operations.");
  }

  /**
   * Returns the tag-derived policy lookup operations for this Semantic Model.
   *
   * @return The {@link SupportsPolicies} if the Semantic Model supports policy operations.
   * @throws UnsupportedOperationException If the Semantic Model does not support policy operations.
   */
  default SupportsPolicies supportsPolicies() {
    throw new UnsupportedOperationException("Semantic Model does not support policy operations.");
  }

  /**
   * @return The ontology mapping operations for this Semantic Model.
   */
  default SupportsOntologyMappings supportsOntologyMappings() {
    throw new UnsupportedOperationException("Semantic Model does not support ontology mappings.");
  }

  /**
   * Returns the audit information for the Semantic Model.
   *
   * @return The audit information.
   */
  @Override
  Audit auditInfo();
}
