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
package org.apache.gravitino.dto.rel;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.rel.Representation;

/**
 * A DTO mirroring {@link org.apache.gravitino.rel.SQLRepresentation}. Represents a SQL-based view
 * definition for a particular dialect.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class SQLRepresentationDTO extends RepresentationDTO {

  // Preserve the supplied discriminator so validation can reject missing or invalid types.
  @JsonProperty("type")
  @Nullable
  private String type;

  @JsonProperty("dialect")
  private String dialect;

  @JsonProperty("sql")
  private String sql;

  @JsonProperty("expandedSql")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @Nullable
  private String expandedSql;

  private SQLRepresentationDTO() {
    super();
  }

  private SQLRepresentationDTO(String dialect, String sql, @Nullable String expandedSql) {
    this.type = Representation.TYPE_SQL;
    this.dialect = dialect;
    this.sql = sql;
    this.expandedSql = expandedSql;
  }

  /**
   * Creates a new {@link Builder}.
   *
   * @return A new builder instance.
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Returns the supplied representation type.
   *
   * <p>Before successful validation, a deserialized instance may contain a null or invalid type.
   * Instances created by the builder or successfully validated by {@link #validate()} return {@link
   * Representation#TYPE_SQL}.
   *
   * @return The supplied type, or {@code null} if it was omitted or explicitly null.
   */
  @Override
  @Nullable
  public String type() {
    return type;
  }

  /**
   * Returns the SQL dialect of this representation.
   *
   * @return The dialect identifier.
   */
  public String dialect() {
    return dialect;
  }

  /**
   * Returns the SQL text of this representation.
   *
   * @return The SQL text.
   */
  public String sql() {
    return sql;
  }

  /**
   * Returns the expanded SQL supplied by the catalog for this definition.
   *
   * @return The expanded SQL, or null when unavailable.
   */
  @Nullable
  public String expandedSql() {
    return expandedSql;
  }

  /**
   * Returns this representation without catalog-provided SQL for use in write requests.
   *
   * @return A representation containing only the writable fields.
   */
  public SQLRepresentationDTO withoutExpandedSql() {
    if (expandedSql == null) {
      return this;
    }
    SQLRepresentationDTO copy = new SQLRepresentationDTO(dialect, sql, null);
    // Preserve the supplied discriminator until request validation.
    copy.type = type;
    return copy;
  }

  @Override
  public void validate() throws IllegalArgumentException {
    Preconditions.checkArgument(Representation.TYPE_SQL.equals(type), "\"type\" must be \"sql\"");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(dialect), "\"dialect\" field is required and cannot be empty");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(sql), "\"sql\" field is required and cannot be empty");
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof SQLRepresentationDTO)) return false;
    SQLRepresentationDTO that = (SQLRepresentationDTO) o;
    return Objects.equals(dialect, that.dialect)
        && Objects.equals(sql, that.sql)
        && Objects.equals(expandedSql, that.expandedSql);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dialect, sql, expandedSql);
  }

  @Override
  public String toString() {
    return "SQLRepresentationDTO{" + "dialect='" + dialect + '\'' + ", sql='" + sql + '\'' + '}';
  }

  /** Builder for {@link SQLRepresentationDTO}. */
  public static final class Builder {

    private String dialect;
    private String sql;
    @Nullable private String expandedSql;

    private Builder() {}

    /**
     * Sets the dialect.
     *
     * @param dialect The dialect identifier.
     * @return This builder.
     */
    public Builder withDialect(String dialect) {
      this.dialect = dialect;
      return this;
    }

    /**
     * Sets the SQL text.
     *
     * @param sql The SQL text.
     * @return This builder.
     */
    public Builder withSql(String sql) {
      this.sql = sql;
      return this;
    }

    /**
     * Sets the catalog-provided expansion of the SQL text.
     *
     * @param expandedSql The expanded SQL, or null when unavailable.
     * @return This builder.
     */
    public Builder withExpandedSql(@Nullable String expandedSql) {
      this.expandedSql = expandedSql;
      return this;
    }

    /**
     * Builds a new {@link SQLRepresentationDTO}.
     *
     * @return The constructed instance.
     */
    public SQLRepresentationDTO build() {
      SQLRepresentationDTO representation = new SQLRepresentationDTO(dialect, sql, expandedSql);
      representation.validate();
      return representation;
    }
  }
}
