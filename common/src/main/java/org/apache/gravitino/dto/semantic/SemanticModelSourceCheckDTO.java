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
package org.apache.gravitino.dto.semantic;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;
import lombok.experimental.Accessors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.json.JsonUtils;

/** Whether one published dataset still refers to the source object it was saved with. */
@Getter
@Accessors(fluent = true)
@EqualsAndHashCode
@ToString
public class SemanticModelSourceCheckDTO {

  /** The outcome of comparing a saved source identity with what the source name resolves to. */
  public enum Status {
    /** The source name still refers to the saved object. */
    MATCH,
    /** Nothing exists under the source name. */
    MISSING,
    /** The source name now refers to a different object. */
    REPLACED,
    /** The identity cannot be verified for this caller. */
    UNKNOWN
  }

  @JsonProperty("name")
  private final String name;

  @JsonProperty("status")
  @JsonSerialize(using = ToStringSerializer.class)
  private final Status status;

  @Nullable
  @JsonProperty("currentSource")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonSerialize(using = JsonUtils.NameIdentifierSerializer.class)
  @JsonDeserialize(using = JsonUtils.NameIdentifierDeserializer.class)
  private final NameIdentifier currentSource;

  private SemanticModelSourceCheckDTO() {
    this(null, null, null);
  }

  /**
   * Creates a dataset result.
   *
   * @param name The dataset name.
   * @param status The comparison outcome.
   * @param currentSource The {@code catalog.schema.name} where the saved object now lives, or null
   *     if it was not found elsewhere or the caller cannot load it.
   */
  public SemanticModelSourceCheckDTO(
      String name, Status status, @Nullable NameIdentifier currentSource) {
    this.name = name;
    this.status = status;
    this.currentSource = currentSource;
  }
}
