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
package org.apache.gravitino.dto.requests;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import org.apache.gravitino.dto.policy.PolicyAssociationSelectorDTO;
import org.apache.gravitino.dto.tag.MetadataObjectDTO;
import org.apache.gravitino.rest.RESTRequest;

/** Request to preview the effect of one policy or tag binding change on tables. */
@Getter
@ToString
@EqualsAndHashCode
@Builder(setterPrefix = "with")
public class PolicyPreviewRequest implements RESTRequest {

  /** The most tables one preview may cover. */
  public static final int MAX_TABLES = 100;

  @JsonProperty("changeType")
  private final String changeType;

  @JsonProperty("policy")
  @Nullable
  private final String policy;

  @JsonProperty("tag")
  @Nullable
  private final String tag;

  @JsonProperty("value")
  @Nullable
  private final String value;

  @JsonProperty("selector")
  @Nullable
  private final PolicyAssociationSelectorDTO selector;

  @JsonProperty("object")
  @Nullable
  private final MetadataObjectDTO object;

  @JsonProperty("tables")
  private final String[] tables;

  private PolicyPreviewRequest() {
    this(null, null, null, null, null, null, null);
  }

  private PolicyPreviewRequest(
      String changeType,
      @Nullable String policy,
      @Nullable String tag,
      @Nullable String value,
      @Nullable PolicyAssociationSelectorDTO selector,
      @Nullable MetadataObjectDTO object,
      String[] tables) {
    this.changeType = changeType;
    this.policy = policy;
    this.tag = tag;
    this.value = value;
    this.selector = selector;
    this.object = object;
    this.tables = tables;
  }

  @Override
  public void validate() throws IllegalArgumentException {
    Preconditions.checkArgument(changeType != null, "changeType must not be null");
    Preconditions.checkArgument(
        tables != null && tables.length > 0 && tables.length <= MAX_TABLES,
        "tables must list between 1 and %s table names",
        MAX_TABLES);
    for (String table : tables) {
      Preconditions.checkArgument(table != null, "tables must not contain null");
    }
    if (selector != null) {
      selector.validate();
    }
  }
}
