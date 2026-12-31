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
package org.apache.gravitino.flink.connector.store;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.gateway.api.SqlGatewayService;
import org.apache.flink.table.gateway.api.endpoint.SqlGatewayEndpoint;
import org.apache.flink.table.gateway.api.endpoint.SqlGatewayEndpointFactoryUtils.DefaultEndpointFactoryContext;
import org.apache.flink.table.gateway.api.session.SessionHandle;
import org.apache.flink.table.gateway.rest.SqlGatewayRestEndpointFactory;
import org.apache.flink.table.gateway.service.SqlGatewayServiceImpl;

/** Flink REST endpoint that installs catalog reconciliation when a Gravitino session opens. */
public class GravitinoRestEndpointFactory extends SqlGatewayRestEndpointFactory {
  /** {@inheritDoc} */
  @Override
  public String factoryIdentifier() {
    return "gravitino-rest";
  }

  /** {@inheritDoc} */
  @Override
  public SqlGatewayEndpoint createSqlGatewayEndpoint(Context context) {
    return super.createSqlGatewayEndpoint(
        new DefaultEndpointFactoryContext(
            withCatalogVisibility(context.getSqlGatewayService()),
            Configuration.fromMap(context.getFlinkConfiguration().toMap()),
            context.getEndpointOptions()));
  }

  static SqlGatewayService withCatalogVisibility(SqlGatewayService service) {
    // Flink adds service methods between minors. Forward the REST protocol unchanged and only
    // initialize the shared session CatalogManager before publishing a new session handle.
    return (SqlGatewayService)
        Proxy.newProxyInstance(
            SqlGatewayService.class.getClassLoader(),
            new Class<?>[] {SqlGatewayService.class},
            (proxy, method, arguments) -> {
              Object result;
              try {
                result = method.invoke(service, arguments);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
              if (method.getName().equals("openSession")) {
                SessionHandle handle = (SessionHandle) result;
                try {
                  if (GravitinoCatalogStoreFactoryOptions.GRAVITINO.equals(
                      service.getSessionConfig(handle).get("table.catalog-store.kind"))) {
                    GravitinoCatalogVisibility.enable(
                        ((SqlGatewayServiceImpl) service)
                            .getSession(handle)
                            .createExecutor()
                            .getTableEnvironment());
                  }
                } catch (RuntimeException e) {
                  try {
                    service.closeSession(handle);
                  } catch (RuntimeException closeFailure) {
                    e.addSuppressed(closeFailure);
                  }
                  throw e;
                }
              }
              return result;
            });
  }
}
