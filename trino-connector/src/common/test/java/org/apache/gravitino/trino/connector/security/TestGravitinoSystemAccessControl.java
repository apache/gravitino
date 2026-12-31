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

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.trino.Session;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SystemSecurityContext;
import io.trino.testing.DistributedQueryRunner;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.trino.connector.GravitinoPlugin;
import org.apache.gravitino.trino.connector.catalog.CatalogConnectorManager;
import org.junit.jupiter.api.Test;

class TestGravitinoSystemAccessControl {
  @Test
  void testVisibilityControlPreservesTrinoImpersonationPolicy() {
    GravitinoSystemAccessControl control = new GravitinoSystemAccessControl(() -> null);
    assertThrows(
        AccessDeniedException.class,
        () -> control.checkCanImpersonateUser(Identity.ofUser("alice"), "bob"));
  }

  @Test
  void testSameNamedCatalogsAreFilteredWithinTheirOwnMetalakes() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getCatalogIdentifiers())
        .thenReturn(
            Map.of(
                "prod.memory", NameIdentifier.of("prod", "memory"),
                "dev.memory", NameIdentifier.of("dev", "memory")));
    when(manager.listCatalogsForUser(any(), eq(Set.of("prod", "dev"))))
        .thenReturn(Map.of("prod", Set.of(), "dev", Set.of("memory")));

    assertEquals(
        Set.of("dev.memory", "memory", "system"),
        new GravitinoSystemAccessControl(() -> manager)
            .filterCatalogs(
                context("alice", "token"),
                Set.of("prod.memory", "dev.memory", "memory", "system")));
  }

  @Test
  void testCatalogVisibilityUsesIdentityCredentialsAndRevocations() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getCatalogIdentifiers())
        .thenReturn(Map.of("prod.memory", NameIdentifier.of("prod", "memory")));
    when(manager.listCatalogsForUser(any(), eq(Set.of("prod"))))
        .thenAnswer(
            invocation -> {
              String token =
                  ((ConnectorIdentity) invocation.getArgument(0))
                      .getExtraCredentials()
                      .get("token");
              return Map.of("prod", "alice-token".equals(token) ? Set.of("memory") : Set.of());
            });
    GravitinoSystemAccessControl control = new GravitinoSystemAccessControl(() -> manager);
    Set<String> candidates = Set.of("prod.memory", "system", "native");
    SystemSecurityContext alice = context("alice", "alice-token");
    assertEquals(candidates, control.filterCatalogs(alice, candidates));
    assertEquals(
        Set.of("system", "native"),
        control.filterCatalogs(context("alice", "replacement-token"), candidates));
    assertEquals(
        Set.of("system", "native"),
        control.filterCatalogs(context("bob", "bob-token"), candidates));
    doReturn(Map.of("prod", Set.of())).when(manager).listCatalogsForUser(any(), eq(Set.of("prod")));
    assertEquals(Set.of("system", "native"), control.filterCatalogs(alice, candidates));
  }

  @Test
  void testVisibilityFailureDoesNotExposeManagedCatalogs() {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getCatalogIdentifiers())
        .thenReturn(Map.of("memory", NameIdentifier.of("prod", "memory")));
    when(manager.listCatalogsForUser(any(), any()))
        .thenThrow(new IllegalStateException("unavailable"));
    GravitinoSystemAccessControl control = new GravitinoSystemAccessControl(() -> manager);
    assertThrows(
        IllegalStateException.class,
        () -> control.filterCatalogs(context("alice", "token"), Set.of("memory")));
    assertThrows(
        TrinoException.class,
        () ->
            new GravitinoSystemAccessControl(() -> null)
                .filterCatalogs(context("alice", "token"), Set.of("memory")));
  }

  @Test
  void testPluginFactoryIsStableAcrossSpiDiscoveryOrder() {
    GravitinoPlugin plugin = new GravitinoPlugin();
    assertEquals("gravitino", plugin.getSystemAccessControlFactories().iterator().next().getName());
    Object first = plugin.getConnectorFactories().iterator().next();
    assertEquals(first, plugin.getConnectorFactories().iterator().next());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            plugin
                .getSystemAccessControlFactories()
                .iterator()
                .next()
                .create(Map.of("unknown", "value"), null));
  }

  @Test
  void testShowCatalogsAndMetadataCatalogsUseTheSameFilter() throws Exception {
    CatalogConnectorManager manager = mock(CatalogConnectorManager.class);
    when(manager.getCatalogIdentifiers())
        .thenReturn(
            Map.of(
                "allowed", NameIdentifier.of("prod", "allowed"),
                "hidden", NameIdentifier.of("prod", "hidden")));
    when(manager.listCatalogsForUser(any(), any()))
        .thenAnswer(
            invocation -> {
              String user = ((ConnectorIdentity) invocation.getArgument(0)).getUser();
              return Map.of("prod", "alice".equals(user) ? Set.of("allowed") : Set.of());
            });
    Session alice = testSessionBuilder().setIdentity(Identity.ofUser("alice")).build();
    Session bob = testSessionBuilder().setIdentity(Identity.ofUser("bob")).build();
    try (DistributedQueryRunner runner =
        DistributedQueryRunner.builder(alice)
            .setWorkerCount(0)
            .setSystemAccessControl(new GravitinoSystemAccessControl(() -> manager))
            .build()) {
      runner.installPlugin(new MemoryPlugin());
      runner.createCatalog("allowed", "memory", Map.of());
      runner.createCatalog("hidden", "memory", Map.of());
      runner.createCatalog("native", "memory", Map.of());
      assertEquals(
          Set.of("allowed", "native", "system"),
          runner.execute(alice, "SHOW CATALOGS").getOnlyColumnAsSet());
      assertEquals(
          Set.of("allowed", "native", "system"),
          runner
              .execute(alice, "SELECT catalog_name FROM system.metadata.catalogs")
              .getOnlyColumnAsSet());
      assertEquals(
          Set.of("native", "system"), runner.execute(bob, "SHOW CATALOGS").getOnlyColumnAsSet());
      doReturn(Map.of("prod", Set.of())).when(manager).listCatalogsForUser(any(), any());
      assertEquals(
          Set.of("native", "system"), runner.execute(alice, "SHOW CATALOGS").getOnlyColumnAsSet());
    }
  }

  private static SystemSecurityContext context(String user, String token) {
    return new SystemSecurityContext(
        Identity.forUser(user).withExtraCredentials(Map.of("token", token)).build(),
        new QueryId("test"),
        Instant.now());
  }
}
