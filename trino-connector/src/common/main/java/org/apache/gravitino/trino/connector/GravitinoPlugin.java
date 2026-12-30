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
package org.apache.gravitino.trino.connector;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.spi.Plugin;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.security.SystemAccessControlFactory;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;
import org.apache.gravitino.trino.connector.security.GravitinoSystemAccessControlFactory;

/** Trino plugin endpoint, using java spi mechanism */
public class GravitinoPlugin implements Plugin {
  private GravitinoConnectorFactory factory;
  protected GravitinoAdminClient client;

  public GravitinoPlugin() {}

  public GravitinoPlugin(GravitinoAdminClient client) {
    this.client = client;
  }

  @Override
  public Iterable<ConnectorFactory> getConnectorFactories() {
    return ImmutableList.of(connectorFactory());
  }

  @Override
  public Iterable<SystemAccessControlFactory> getSystemAccessControlFactories() {
    return ImmutableList.of(
        new GravitinoSystemAccessControlFactory(
            () -> connectorFactory().getCatalogConnectorManager()));
  }

  protected GravitinoConnectorFactory createConnectorFactory(GravitinoAdminClient client) {
    return new GravitinoConnectorFactory(client);
  }

  @VisibleForTesting
  CatalogConnectorManager getCatalogConnectorManager() {
    return factory.getCatalogConnectorManager();
  }

  @VisibleForTesting
  int getTrinoVersion() {
    return factory.getTrinoVersion();
  }

  private synchronized GravitinoConnectorFactory connectorFactory() {
    if (factory == null) {
      factory = createConnectorFactory(client);
    }
    return factory;
  }
}
