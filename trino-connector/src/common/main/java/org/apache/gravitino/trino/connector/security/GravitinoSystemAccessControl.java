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

import static io.trino.spi.StandardErrorCode.SERVER_STARTING_UP;

import io.trino.plugin.base.security.DefaultSystemAccessControl;
import io.trino.spi.TrinoException;
import io.trino.spi.security.SystemSecurityContext;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;

/**
 * Filters Gravitino catalog discovery using the current user's server-authorized catalog list.
 * Other checks compose with the cluster's configured system and connector access controls.
 */
public final class GravitinoSystemAccessControl extends DefaultSystemAccessControl {
  private final Supplier<CatalogConnectorManager> manager;

  /**
   * Creates an access control using the connector's registration manager.
   *
   * @param manager supplies the manager after connector initialization
   */
  public GravitinoSystemAccessControl(Supplier<CatalogConnectorManager> manager) {
    this.manager = manager;
  }

  @Override
  public Set<String> filterCatalogs(SystemSecurityContext context, Set<String> catalogs) {
    CatalogConnectorManager catalogManager = manager.get();
    if (catalogManager == null) {
      throw new TrinoException(SERVER_STARTING_UP, "The Gravitino connector is initializing");
    }
    Map<String, NameIdentifier> managed = new HashMap<>(catalogManager.getCatalogIdentifiers());
    managed.keySet().retainAll(catalogs);
    if (managed.isEmpty()) {
      return Set.copyOf(catalogs);
    }
    Set<String> metalakes =
        managed.values().stream()
            .map(identifier -> identifier.namespace().level(0))
            .collect(Collectors.toSet());
    Map<String, Set<String>> visible =
        catalogManager.listCatalogsForUser(context.getIdentity().toConnectorIdentity(), metalakes);
    Set<String> filtered = new HashSet<>(catalogs);
    managed.forEach(
        (name, identifier) -> {
          if (!visible
              .getOrDefault(identifier.namespace().level(0), Set.of())
              .contains(identifier.name())) {
            filtered.remove(name);
          }
        });
    return Set.copyOf(filtered);
  }
}
