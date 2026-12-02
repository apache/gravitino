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

import javax.annotation.Nullable;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Schema;
import org.apache.gravitino.exceptions.ForbiddenException;

/**
 * Authorizes effective Lance table locations before table creation, declaration, or registration;
 * {@link #NOOP} keeps authorization-disabled operations unchanged.
 */
public interface LanceTableLocationAuthorizer {

  /** An authorizer that allows every table location unchanged. */
  LanceTableLocationAuthorizer NOOP = (catalog, schema, tableName, tableLocation) -> {};

  /**
   * Authorizes the effective table location under the given catalog and schema.
   *
   * @param catalog the target catalog.
   * @param schema the target schema.
   * @param tableName the target table name.
   * @param tableLocation the caller-provided table location, or {@code null} when omitted.
   * @throws ForbiddenException if the caller is not authorized to use the effective location.
   */
  void authorizeTableLocation(
      Catalog catalog, Schema schema, String tableName, @Nullable String tableLocation)
      throws ForbiddenException;

  /**
   * Authorizes the final provisioned table location right before the catalog executes table
   * creation.
   *
   * @param catalog the target catalog.
   * @param schemaName the target schema name.
   * @param provisionedLocation the exact location returned by the catalog's location provider.
   * @throws ForbiddenException if the caller is not authorized to use {@code provisionedLocation}.
   */
  default void authorizeProvisionedLocation(
      Catalog catalog, String schemaName, @Nullable String provisionedLocation)
      throws ForbiddenException {}
}
