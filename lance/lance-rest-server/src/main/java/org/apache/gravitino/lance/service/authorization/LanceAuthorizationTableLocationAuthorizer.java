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
package org.apache.gravitino.lance.service.authorization;

import com.google.common.annotations.VisibleForTesting;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Schema;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.lance.common.ops.LanceTableLocationAuthorizer;
import org.apache.gravitino.server.authorization.TableLocationScopeAuthorizer;

/**
 * Authorizes effective Lance table locations when metadata authorization is enabled by delegating
 * to {@link TableLocationScopeAuthorizer}.
 */
public class LanceAuthorizationTableLocationAuthorizer implements LanceTableLocationAuthorizer {

  private final TableLocationScopeAuthorizer delegate;

  /**
   * Creates an authorizer bound to a metalake.
   *
   * @param metalakeName the metalake Lance REST is bound to.
   */
  public LanceAuthorizationTableLocationAuthorizer(String metalakeName) {
    this.delegate = new TableLocationScopeAuthorizer(metalakeName);
  }

  @VisibleForTesting
  LanceAuthorizationTableLocationAuthorizer(Predicate<String> isCatalogOrMetalakeOwner) {
    this.delegate = new TableLocationScopeAuthorizer(isCatalogOrMetalakeOwner);
  }

  @Override
  public void authorizeTableLocation(
      Catalog catalog, Schema schema, String tableName, @Nullable String tableLocation)
      throws ForbiddenException {
    delegate.authorize(catalog, schema, tableName, tableLocation);
  }

  @Override
  public void authorizeProvisionedLocation(
      Catalog catalog, String schemaName, @Nullable String provisionedLocation)
      throws ForbiddenException {
    delegate.authorizeProvisionedLocation(catalog, schemaName, provisionedLocation);
  }
}
