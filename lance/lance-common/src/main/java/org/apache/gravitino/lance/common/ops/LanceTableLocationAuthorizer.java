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
import org.apache.gravitino.exceptions.ForbiddenException;

/**
 * Authorizes effective Lance table locations before table creation, declaration, or registration;
 * {@link #NOOP} keeps authorization-disabled operations unchanged.
 */
@FunctionalInterface
public interface LanceTableLocationAuthorizer {

  /** An authorizer that allows every table location unchanged. */
  LanceTableLocationAuthorizer NOOP = (catalog, schema, catalogLocation, tableLocation) -> {};

  /**
   * Checks a location against the catalog configuration used for provisioning. Called before
   * provisioning with the requested location and again with the nonblank provider result.
   *
   * @param catalogName the target catalog name.
   * @param schemaName the target schema name.
   * @param catalogLocation the catalog location supplied to the provider, or null if unset.
   * @param tableLocation the location to check. A blank request leaves allocation to the provider.
   * @throws ForbiddenException if the root or location is outside the caller's scope.
   */
  void authorizeTableLocation(
      String catalogName,
      String schemaName,
      @Nullable String catalogLocation,
      @Nullable String tableLocation)
      throws ForbiddenException;
}
