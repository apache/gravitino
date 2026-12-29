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
package org.apache.gravitino.authorization;

import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.annotation.Unstable;

/**
 * The interface of a privilege. The privilege represents the ability to execute kinds of operations
 * for kinds of entities
 */
@Unstable
public interface Privilege {

  /**
   * @return The generic name of the privilege.
   */
  Name name();

  /**
   * @return A readable string representation for the privilege.
   */
  String simpleString();

  /**
   * @return The condition of the privilege. `ALLOW` means that you are allowed to use the
   *     privilege, `DENY` means that you are denied to use the privilege
   */
  Condition condition();

  /**
   * If the privilege can bind to a securable object, then this method will return true, otherwise
   * false.
   *
   * @param type The securable object type.
   * @return It will return true if the privilege can bind to a securable object, otherwise false.
   */
  boolean canBindTo(MetadataObject.Type type);

  /** The name of this privilege. */
  enum Name {
    /** The privilege to create a catalog. */
    CREATE_CATALOG(0L, 1L),
    /** The privilege to use a catalog. */
    USE_CATALOG(0L, 1L << 2),
    /** The privilege to create a schema. */
    CREATE_SCHEMA(0L, 1L << 3),
    /** the privilege to use a schema. */
    USE_SCHEMA(0L, 1L << 4),
    /** The privilege to create a table. */
    CREATE_TABLE(0L, 1L << 5),
    /** The privilege to write data to a table or modify the table schema. */
    MODIFY_TABLE(0L, 1L << 6),
    /** The privilege to select data from a table. */
    SELECT_TABLE(0L, 1L << 7),
    /** The privilege to create a fileset. */
    CREATE_FILESET(0L, 1L << 8),
    /** The privilege to write a fileset. */
    WRITE_FILESET(0L, 1L << 9),
    /** The privilege to read a fileset. */
    READ_FILESET(0L, 1L << 10),
    /** The privilege to create a topic. */
    CREATE_TOPIC(0L, 1L << 11),
    /** The privilege to produce to a topic. */
    PRODUCE_TOPIC(0L, 1L << 12),
    /** The privilege to consume from a topic. */
    CONSUME_TOPIC(0L, 1L << 13),
    /** The privilege to manage users */
    MANAGE_USERS(0L, 1L << 14),
    /** The privilege to manage groups */
    MANAGE_GROUPS(0L, 1L << 15),
    /** The privilege to create a role */
    CREATE_ROLE(0L, 1L << 16),
    /** The privilege to grant or revoke a role for the user or the group. */
    MANAGE_GRANTS(0L, 1L << 17),
    /** The privilege to register a model */
    REGISTER_MODEL(0L, 1L << 18),
    /**
     * The privilege to create a model. This is deprecated. Please use REGISTER_MODEL.
     *
     * <p>Note: This enum shares the same bit value (1L &lt;&lt; 18) as REGISTER_MODEL for backward
     * compatibility. This unconventional design allows legacy privilege names to be treated as
     * equivalent to new privilege names without requiring runtime privilege translation in the
     * authorization engine. However, this means:
     *
     * <ul>
     *   <li>The bit fields do not uniquely identify an enum value
     *   <li>Converting from bits to enum name is ambiguous
     *   <li>Both CREATE_MODEL and REGISTER_MODEL are functionally identical at the bit level
     * </ul>
     */
    @Deprecated
    CREATE_MODEL(0L, 1L << 18),
    /** The privilege to link a model version */
    LINK_MODEL_VERSION(0L, 1L << 19),
    /**
     * The privilege to create a model version. This is deprecated. Please use LINK_MODEL_VERSION.
     *
     * <p>Note: This enum shares the same bit value (1L &lt;&lt; 19) as LINK_MODEL_VERSION for
     * backward compatibility. This unconventional design allows legacy privilege names to be
     * treated as equivalent to new privilege names without requiring runtime privilege translation
     * in the authorization engine. However, this means:
     *
     * <ul>
     *   <li>The bit fields do not uniquely identify an enum value
     *   <li>Converting from bits to enum name is ambiguous
     *   <li>Both CREATE_MODEL_VERSION and LINK_MODEL_VERSION are functionally identical at the bit
     *       level
     * </ul>
     */
    @Deprecated
    CREATE_MODEL_VERSION(0L, 1L << 19),
    /** The privilege to view the metadata of the model and download all the model versions */
    USE_MODEL(0L, 1L << 20),
    /** The privilege to create a tag */
    CREATE_TAG(0L, 1L << 21),
    /** The privilege to apply a tag */
    APPLY_TAG(0L, 1L << 22),
    /** The privilege to create a policy */
    CREATE_POLICY(0L, 1L << 23),
    /** The privilege to apply a policy */
    APPLY_POLICY(0L, 1L << 24),
    /** The privilege to register a job template */
    REGISTER_JOB_TEMPLATE(0L, 1L << 25),
    /** The privilege to use a job template */
    USE_JOB_TEMPLATE(0L, 1L << 26),
    /** The privilege to run a job */
    RUN_JOB(0L, 1L << 27),
    /** The privilege to create a view. */
    CREATE_VIEW(0L, 1L << 28),
    /** The privilege to select data from a view. */
    SELECT_VIEW(0L, 1L << 29),
    /** The privilege to register a function. */
    REGISTER_FUNCTION(0L, 1L << 30),
    /** The privilege to execute (invoke) a function. */
    EXECUTE_FUNCTION(0L, 1L << 31),
    /** The privilege to alter a function's metadata. */
    MODIFY_FUNCTION(0L, 1L << 32),
    /** The privilege to probe whether a table-like object exists. */
    PROBE_TABLE_LIKE(0L, 1L << 33),
    /** The privilege to view a tag. */
    VIEW_TAG(0L, 1L << 34),
    /** The privilege to view a policy. */
    VIEW_POLICY(0L, 1L << 35),
    /** The privilege to list configured secrets providers. */
    VIEW_SECRET_PROVIDERS(0L, 1L << 36),
    /**
     * Soft-authorizes {@code getSecrets}: without this privilege (and without metalake ownership)
     * the API returns an empty map rather than {@code 403}. Without {@link
     * #INCLUDE_CREDENTIAL_SECRETS}, canonical static credential keys are omitted from the result.
     * For catalog and fileset {@code getCredentials}, metadata access is enough for token
     * providers; static providers are omitted unless this privilege is held together with {@link
     * #INCLUDE_CREDENTIAL_SECRETS} (or the caller owns the metalake).
     */
    USE_SECRETS(0L, 1L << 37),
    /**
     * When held together with {@link #USE_SECRETS} (or metalake ownership), includes canonical
     * static credential keys in the {@code getSecrets} result and allows static providers on
     * catalog and fileset {@code getCredentials}. Alone it does not unlock {@code getSecrets}.
     * Missing this privilege soft-filters static material (omit / dynamic-only); it does not return
     * {@code 403} when metadata access is already granted.
     */
    INCLUDE_CREDENTIAL_SECRETS(0L, 1L << 38),
    /** The privilege to create a semantic model. */
    CREATE_SEMANTIC_MODEL(0L, 1L << 39),
    /** The privilege to discover a semantic model and load its definition. */
    USE_SEMANTIC_MODEL(0L, 1L << 40),
    /** The privilege to rename a semantic model or alter its definition and metadata. */
    MODIFY_SEMANTIC_MODEL(0L, 1L << 41),
    /** The privilege to manage domains, including draft domains. */
    MANAGE_DOMAIN(0L, 1L << 42),
    /** The privilege to discover published domains and browse their members. */
    USE_DOMAIN(0L, 1L << 43),
    /** The privilege to create ontologies. */
    CREATE_ONTOLOGY(0L, 1L << 44),
    /** The privilege to load and export ontologies. */
    USE_ONTOLOGY(0L, 1L << 45),
    /** The privilege to alter ontologies. */
    MODIFY_ONTOLOGY(0L, 1L << 46),
    /** The privilege to read published glossary definitions. */
    VIEW_DEFINITION(0L, 1L << 47),
    /** The privilege to create glossary definitions and maintain owned definitions. */
    CREATE_DEFINITION(0L, 1L << 48),
    /** The privilege to manage all glossary definitions. */
    MANAGE_DEFINITIONS(0L, 1L << 49),
    /**
     * The opt-in privilege to discover a limited approved table summary without granting table
     * load, data read, or credential access.
     */
    BROWSE(0L, 1L << 50);

    private final long highBits;
    private final long lowBits;

    Name(long highBits, long lowBits) {
      this.highBits = highBits;
      this.lowBits = lowBits;
    }

    /**
     * Return the low bits of Name
     *
     * @return The low bits of Name
     */
    public long getLowBits() {
      return lowBits;
    }

    /**
     * Return the high bits of Name
     *
     * @return The high bits of Name
     */
    public long getHighBits() {
      return highBits;
    }
  }

  /**
   * The condition of this privilege. `ALLOW` means that you are allowed to use the privilege,
   * `DENY` means that you are denied to use the privilege. If you have `ALLOW` and `DENY` for the
   * same privilege name of the same securable object, the `DENY` will take effect.
   */
  enum Condition {
    /** Allow to use the privilege */
    ALLOW,
    /** Deny to use the privilege */
    DENY
  }
}
