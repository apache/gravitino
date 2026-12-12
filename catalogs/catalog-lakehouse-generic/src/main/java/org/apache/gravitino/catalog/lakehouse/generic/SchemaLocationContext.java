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
package org.apache.gravitino.catalog.lakehouse.generic;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.util.Collections;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;

/**
 * The context passed to the schema callbacks of a {@link LocationProvider}: when a schema is being
 * created, and when a schema has been dropped.
 *
 * <p>As with {@link TableLocationContext}, one type serves both callbacks so that a new input
 * becomes an additional accessor rather than a signature change. Build instances through {@link
 * #builder()}.
 */
public class SchemaLocationContext {

  private final NameIdentifier schemaIdentifier;

  private final long schemaId;

  private final Map<String, String> schemaProperties;

  private final Map<String, String> catalogProperties;

  private SchemaLocationContext(
      NameIdentifier schemaIdentifier,
      long schemaId,
      Map<String, String> schemaProperties,
      Map<String, String> catalogProperties) {
    this.schemaIdentifier = schemaIdentifier;
    this.schemaId = schemaId;
    this.schemaProperties = schemaProperties;
    this.catalogProperties = catalogProperties;
  }

  /**
   * Returns the identifier of the schema this context is about, in the form of {@code
   * metalake.catalog.schema}.
   *
   * @return the schema identifier, never null
   */
  public NameIdentifier schemaIdentifier() {
    return schemaIdentifier;
  }

  /**
   * Returns the stable ID of the schema this context is about. Unlike the name, it is never reused:
   * a schema created under the name of one that was dropped gets a different ID, and the ID does
   * not change when the schema's {@code location} does. The same value reaches both callbacks for
   * the same schema, so a provider can key what it records for a schema by it.
   *
   * @return the schema ID
   */
  public long schemaId() {
    return schemaId;
  }

  /**
   * Returns the properties of the schema this context is about. Which properties those are depends
   * on the callback being served:
   *
   * <ul>
   *   <li>{@link LocationProvider#provisionSchemaLocation(SchemaLocationContext)} gets the
   *       properties of the creation request, so the {@code location} entry holds whatever the
   *       caller supplied, which may be nothing at all.
   *   <li>{@link LocationProvider#unprovisionSchemaLocation(SchemaLocationContext)} gets the
   *       properties that were stored for the dropped schema, so the {@code location} entry holds
   *       its location at the time of the drop.
   * </ul>
   *
   * <p>Values are carried through as they were given, null ones included.
   *
   * @return the schema properties, never null but possibly empty
   */
  public Map<String, String> schemaProperties() {
    return schemaProperties;
  }

  /**
   * Returns the properties of the catalog the schema belongs to, the same ones {@link
   * TableLocationContext#catalogProperties()} carries. A provider selected by several catalogs can
   * read its per-catalog configuration from them, such as a service endpoint, even when a schema
   * callback is the first call it receives for a catalog.
   *
   * <p>Values are carried through as they were given, null ones included.
   *
   * @return the catalog properties, never null but possibly empty
   */
  public Map<String, String> catalogProperties() {
    return catalogProperties;
  }

  /**
   * Creates a builder for {@link SchemaLocationContext}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** A builder for {@link SchemaLocationContext}. */
  public static class Builder {

    private NameIdentifier schemaIdentifier;

    private Long schemaId;

    private Map<String, String> schemaProperties = ImmutableMap.of();

    private Map<String, String> catalogProperties = ImmutableMap.of();

    private Builder() {}

    /**
     * Sets the identifier of the schema this context is about.
     *
     * @param schemaIdentifier the schema identifier
     * @return this builder
     */
    public Builder withSchemaIdentifier(NameIdentifier schemaIdentifier) {
      this.schemaIdentifier = schemaIdentifier;
      return this;
    }

    /**
     * Sets the stable ID of the schema this context is about.
     *
     * @param schemaId the schema ID
     * @return this builder
     */
    public Builder withSchemaId(long schemaId) {
      this.schemaId = schemaId;
      return this;
    }

    /**
     * Sets the properties of the schema this context is about. A null map is treated as an empty
     * one; a null value under a key is kept as it is.
     *
     * @param schemaProperties the schema properties
     * @return this builder
     */
    public Builder withSchemaProperties(Map<String, String> schemaProperties) {
      this.schemaProperties = copyOf(schemaProperties);
      return this;
    }

    /**
     * Sets the properties of the catalog the schema belongs to. A null map is treated as an empty
     * one; a null value under a key is kept as it is.
     *
     * @param catalogProperties the catalog properties
     * @return this builder
     */
    public Builder withCatalogProperties(Map<String, String> catalogProperties) {
      this.catalogProperties = copyOf(catalogProperties);
      return this;
    }

    /**
     * Builds the {@link SchemaLocationContext}.
     *
     * @return the built context
     */
    public SchemaLocationContext build() {
      Preconditions.checkArgument(schemaIdentifier != null, "schemaIdentifier must not be null");
      Preconditions.checkArgument(schemaId != null, "schemaId must be set");
      return new SchemaLocationContext(
          schemaIdentifier, schemaId, schemaProperties, catalogProperties);
    }

    // Tolerates null values, which ImmutableMap.copyOf would reject; see
    // TableLocationContext.Builder#withTableProperties.
    private static Map<String, String> copyOf(Map<String, String> properties) {
      return properties == null
          ? ImmutableMap.of()
          : Collections.unmodifiableMap(Maps.newHashMap(properties));
    }
  }
}
