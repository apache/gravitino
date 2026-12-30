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
package org.apache.gravitino.dto.glossary;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.dto.tag.MetadataObjectDTO;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.glossary.TermBinding;

/** A visible glossary binding. Metrics and view outputs identify their parents separately. */
public final class TermBindingDTO {
  @JsonProperty("kind")
  private final TermBinding.Kind kind;

  @JsonProperty("object")
  private final MetadataObjectDTO object;

  @JsonProperty("metric")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @Nullable
  private final String metric;

  @JsonProperty("viewColumn")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @Nullable
  private final String viewColumn;

  /**
   * Converts an authorized binding to its REST representation.
   *
   * @param binding The binding to expose.
   * @return Its kind, metadata object and optional metric or view output name.
   */
  public static TermBindingDTO from(TermBinding binding) {
    return new TermBindingDTO(
        binding.kind(),
        DTOConverters.toDTO(binding.object()),
        binding.metric().orElse(null),
        binding.viewColumn().orElse(null));
  }

  /**
   * Creates the wire representation of a metadata object or metric binding.
   *
   * @param kind The relationship between the term and its target.
   * @param object The bound metadata object, or the containing model or view for a child binding.
   * @param metric The metric name for a metric binding, or {@code null} for an object binding.
   */
  public TermBindingDTO(TermBinding.Kind kind, MetadataObjectDTO object, @Nullable String metric) {
    this(kind, object, metric, null);
  }

  /**
   * Creates a binding with the exact child name separate from the parent identity.
   *
   * @param kind The relationship between the term and its target.
   * @param object The bound object or containing view or semantic model.
   * @param metric The metric name for a metric binding, otherwise null.
   * @param viewColumn The exact output name for a view column binding, otherwise null.
   */
  @JsonCreator
  public TermBindingDTO(
      @JsonProperty("kind") TermBinding.Kind kind,
      @JsonProperty("object") MetadataObjectDTO object,
      @JsonProperty("metric") @Nullable String metric,
      @JsonProperty("viewColumn") @Nullable String viewColumn) {
    this.kind = kind;
    this.object = object;
    this.metric = metric;
    this.viewColumn = viewColumn;
  }

  /**
   * @return The relationship between the term and its target.
   */
  public TermBinding.Kind getKind() {
    return kind;
  }

  /**
   * @return The bound metadata object, or the containing model or view for a child binding.
   */
  public MetadataObjectDTO getObject() {
    return object;
  }

  /**
   * @return The metric name for a metric binding, or {@code null} for an object binding.
   */
  @Nullable
  public String getMetric() {
    return metric;
  }

  /**
   * @return The exact output name for a view column binding, or null for other bindings.
   */
  @Nullable
  public String getViewColumn() {
    return viewColumn;
  }

  /** Validates the object and child name for the declared binding kind. */
  public void validate() {
    Preconditions.checkArgument(kind != null, "Binding kind is required");
    Preconditions.checkArgument(
        object != null && object.type() != null && StringUtils.isNotBlank(object.name()),
        "Binding object must have a type and name");
    Preconditions.checkArgument(
        viewColumn == null
            || (kind == TermBinding.Kind.IMPLEMENTED_BY
                && object.type() == MetadataObject.Type.VIEW
                && StringUtils.isNotBlank(viewColumn)),
        "A view column requires an IMPLEMENTED_BY view binding and a nonblank output name");
    if (kind == TermBinding.Kind.IMPLEMENTED_BY) {
      Preconditions.checkArgument(
          TermBinding.IMPLEMENTED_BY_TYPES.contains(object.type()) && metric == null,
          "IMPLEMENTED_BY requires a supported object and no metric");
    } else {
      Preconditions.checkArgument(
          object.type() == MetadataObject.Type.SEMANTIC_MODEL && StringUtils.isNotBlank(metric),
          "USED_BY requires a semantic model and a metric name");
    }
  }
}
