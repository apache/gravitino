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
package org.apache.gravitino.lance.common.ops;

import java.util.List;
import org.apache.gravitino.Entity;

/** Filters Lance metadata before pagination; {@link #NOOP} keeps authorization-disabled lists. */
public interface LanceMetadataFilter {

  /** Returns all listed names and allows secret resolution when authorization is disabled. */
  LanceMetadataFilter NOOP =
      new LanceMetadataFilter() {
        @Override
        public TableSecretAccess tableSecretAccess(
            String catalogName, String schemaName, String tableName, long registrationId) {
          return TableSecretAccess.ALL;
        }

        @Override
        public boolean canUseSecrets(Entity.EntityType entityType, String... names) {
          return true;
        }

        @Override
        public boolean canIncludeCredentialSecrets(Entity.EntityType entityType, String... names) {
          return true;
        }
      };

  /**
   * Filters the catalogs listed for the root namespace.
   *
   * @param catalogNames the catalog names to filter.
   * @return the catalog names the current caller may see.
   */
  default List<String> filterCatalogs(List<String> catalogNames) {
    return catalogNames;
  }

  /**
   * Filters the schemas listed under a catalog.
   *
   * @param catalogName the catalog holding the schemas.
   * @param schemaNames the schema names to filter.
   * @return the schema names the current caller may see.
   */
  default List<String> filterSchemas(String catalogName, List<String> schemaNames) {
    return schemaNames;
  }

  /**
   * Filters the tables listed under a schema.
   *
   * @param catalogName the catalog holding the schema.
   * @param schemaName the schema holding the tables.
   * @param tableNames the table names to filter.
   * @return the table names the current caller may see.
   */
  default List<String> filterTables(
      String catalogName, String schemaName, List<String> tableNames) {
    return tableNames;
  }

  /**
   * Checks DescribeTable access and the secret privileges for an observed table registration.
   *
   * @param catalogName the catalog holding the schema
   * @param schemaName the schema holding the table
   * @param tableName the table name
   * @param registrationId the ID stored with the table snapshot
   * @return the level of secret access permitted for this registration
   */
  default TableSecretAccess tableSecretAccess(
      String catalogName, String schemaName, String tableName, long registrationId) {
    return TableSecretAccess.NONE;
  }

  /** Secret access levels for a table snapshot. */
  enum TableSecretAccess {
    /** No table secrets. */
    NONE,
    /** Secrets excluding static credentials. */
    NON_STATIC,
    /** Secrets including static credentials. */
    ALL
  }

  /**
   * Returns whether the current caller may resolve secrets on the target metadata object.
   *
   * @param entityType the entity type (catalog, schema, or table).
   * @param names the entity name segments below the metalake.
   * @return true when the caller may resolve secrets; defaults to false. Filters used for
   *     authorization must override this method.
   */
  default boolean canUseSecrets(Entity.EntityType entityType, String... names) {
    return false;
  }

  /**
   * Returns whether the current caller may include static credential secrets when resolving secrets
   * on the target metadata object.
   *
   * @param entityType the entity type (catalog, schema, or table).
   * @param names the entity name segments below the metalake.
   * @return true when static credential secrets may be included; defaults to false. Filters used
   *     for authorization must override this method.
   */
  default boolean canIncludeCredentialSecrets(Entity.EntityType entityType, String... names) {
    return false;
  }
}
