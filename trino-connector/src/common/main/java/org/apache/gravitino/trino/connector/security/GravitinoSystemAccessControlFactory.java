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
package org.apache.gravitino.trino.connector.security;

import com.google.common.base.Preconditions;
import io.trino.spi.security.SystemAccessControl;
import io.trino.spi.security.SystemAccessControlFactory;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;

/** Creates the catalog visibility access control configured as {@code gravitino}. */
public final class GravitinoSystemAccessControlFactory implements SystemAccessControlFactory {
  private final Supplier<CatalogConnectorManager> manager;

  /**
   * Creates a factory sharing the connector's catalog registration manager.
   *
   * @param manager supplies the manager after connector initialization
   */
  public GravitinoSystemAccessControlFactory(Supplier<CatalogConnectorManager> manager) {
    this.manager = manager;
  }

  @Override
  public String getName() {
    return "gravitino";
  }

  @Override
  public SystemAccessControl create(
      Map<String, String> config, SystemAccessControlContext context) {
    Preconditions.checkArgument(
        config.isEmpty(), "Gravitino access control uses the connector configuration");
    return new GravitinoSystemAccessControl(manager);
  }
}
