/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.server.web.filter;

import java.lang.reflect.Parameter;
import java.util.Map;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.iceberg.common.ops.IcebergCatalogWrapper;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.IcebergAuthorizationMetadata.RequestType;
import org.apache.gravitino.server.web.filter.BaseMetadataAuthorizationMethodInterceptor.AuthorizationHandler;
import org.apache.gravitino.server.web.filter.IcebergLoadAuthzHandlerHelper.LoadTarget;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;

/** Lets creators distinguish missing objects for DROP IF EXISTS without granting drop access. */
final class DropEntityAuthzHandler implements AuthorizationHandler {
  private final AuthorizationExpression authorization;
  private final LoadTarget target;
  private final boolean table;

  DropEntityAuthzHandler(
      AuthorizationExpression authorization,
      Parameter[] parameters,
      Object[] args,
      RequestType type) {
    this.authorization = authorization;
    this.target = IcebergLoadAuthzHandlerHelper.extractLoadTarget(parameters, args, type);
    this.table = type == RequestType.DROP_TABLE;
  }

  /** {@inheritDoc} */
  @Override
  public void process(Map<EntityType, NameIdentifier> identifiers) {
    IcebergLoadAuthzHandlerHelper.authorizeEntity(
        identifiers,
        authorization.expression(),
        authorization.allowCheckExistence(),
        () -> exists(identifiers),
        () ->
            table
                ? new NoSuchTableException("Table %s not found", target.name())
                : new NoSuchViewException("View %s not found", target.name()),
        table ? "drop table" : "drop view",
        identifiers.get(entityType()));
  }

  /** {@inheritDoc} */
  @Override
  public boolean authorizationCompleted() {
    return true;
  }

  /** {@inheritDoc} */
  @Override
  public EntityType entityType() {
    return table ? EntityType.TABLE : EntityType.VIEW;
  }

  private boolean exists(Map<EntityType, NameIdentifier> identifiers) {
    IcebergCatalogWrapper catalog =
        IcebergLoadAuthzHandlerHelper.getCatalogWrapper(
            identifiers.get(EntityType.CATALOG).name(), identifiers);
    TableIdentifier id = TableIdentifier.of(target.namespace(), target.name());
    if (table) {
      return IcebergLoadAuthzHandlerHelper.physicalTableExists(catalog, id);
    }
    // Without view support we cannot establish absence. Keep the original authorization denial.
    return !catalog.supportsViewOperations() || catalog.viewExists(id);
  }
}
