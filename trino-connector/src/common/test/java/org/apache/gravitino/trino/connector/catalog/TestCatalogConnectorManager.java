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
package org.apache.gravitino.trino.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SystemSecurityContext;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.gravitino.Audit;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.credential.Credential;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.SupportsCredentials;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.RESTException;
import org.apache.gravitino.secret.SupportsSecrets;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.apache.gravitino.trino.connector.GravitinoErrorCode;
import org.apache.gravitino.trino.connector.metadata.GravitinoCatalog;
import org.apache.gravitino.trino.connector.security.GravitinoAuthProvider;
import org.apache.gravitino.trino.connector.security.GravitinoSystemAccessControl;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class TestCatalogConnectorManager {

  @Test
  void testDisabledCatalogIsSkippedUntilEnabled() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of(Catalog.PROPERTY_IN_USE, "false"));
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(Map.of());
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister, never()).registerCatalog(any(), any());
    assertEquals(CatalogRegistrationState.Status.SKIPPED, singleState(manager).getStatus());
    assertTrue(singleState(manager).getLastError().contains("not in use"));

    when(catalog.properties()).thenReturn(Map.of(Catalog.PROPERTY_IN_USE, "true"));
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister).registerCatalog(eq("memory"), any());
    assertEquals(CatalogRegistrationState.Status.REGISTERED, singleState(manager).getStatus());
  }

  @Test
  void testDisableAndReenableRegisteredCatalog() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(Map.of());
    manager.loadMetalakeSync();
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", Map.of(), 0L));

    when(catalog.properties()).thenReturn(Map.of(Catalog.PROPERTY_IN_USE, "false"));
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    assertEquals(CatalogRegistrationState.Status.SKIPPED, singleState(manager).getStatus());

    // Older catalogs have no in-use property and must remain usable after re-enabling.
    when(catalog.properties()).thenReturn(Map.of());
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister, times(2)).registerCatalog(eq("memory"), any());
    assertEquals(CatalogRegistrationState.Status.REGISTERED, singleState(manager).getStatus());
  }

  @Test
  void testDisabledCatalogUnregisterFailureIsRetried() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(Map.of());
    manager.loadMetalakeSync();
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", Map.of(), 0L));
    when(catalog.properties()).thenReturn(Map.of(Catalog.PROPERTY_IN_USE, "false"));
    doThrow(new IllegalStateException("temporary failure"))
        .when(fixture.catalogRegister)
        .unregisterCatalog("memory");
    manager.loadMetalakeSync();
    assertTrue(manager.catalogConnectorExist("memory"));
    assertEquals(CatalogRegistrationState.Status.FAILED, singleState(manager).getStatus());
    assertTrue(singleState(manager).getLastError().contains("not in use"));

    Mockito.doNothing().when(fixture.catalogRegister).unregisterCatalog("memory");
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister, times(2)).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    assertEquals(CatalogRegistrationState.Status.SKIPPED, singleState(manager).getStatus());
  }

  @Test
  void testFailedConnectorRetainsCatalogIdentity() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(Map.of());
    when(fixture.catalogFactory.createCatalogConnectorContextBuilder(any()))
        .thenThrow(new IllegalStateException("backend unavailable"));
    assertThrows(
        TrinoException.class,
        () ->
            manager.createCatalogConnectorContext(
                "memory",
                createConnectorConfig(catalogConfigJson("test", "memory")),
                mockContext()));
    assertEquals(
        Map.of("memory", NameIdentifier.of("test", "memory")), manager.getCatalogIdentifiers());
    assertFalse(manager.catalogConnectorExist("memory"));
  }

  @Test
  void testDeletedFailedCatalogReleasesNameForNativeCatalog() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(Map.of());
    when(fixture.catalogFactory.createCatalogConnectorContextBuilder(any()))
        .thenThrow(new IllegalStateException("backend unavailable"));
    assertThrows(
        TrinoException.class,
        () ->
            manager.createCatalogConnectorContext(
                "memory",
                createConnectorConfig(catalogConfigJson("test", "memory")),
                mockContext()));
    assertTrue(manager.getCatalogIdentifiers().containsKey("memory"));
    fixture.withCatalogs();
    manager.loadMetalakeSync();
    assertFalse(manager.getCatalogIdentifiers().containsKey("memory"));
  }

  @Test
  void testDeletedCatalogKeepsFailedStartupRegistrationHidden() throws Exception {
    assertFailedStartupOwnership(false);
  }

  @Test
  void testPrunedMetalakeKeepsFailedStartupRegistrationHidden() throws Exception {
    assertFailedStartupOwnership(true);
  }

  private void assertFailedStartupOwnership(boolean removeMetalake) throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager =
        fixture.createManager(Map.of("gravitino.use-single-metalake", "false"));
    when(fixture.catalogFactory.createCatalogConnectorContextBuilder(any()))
        .thenThrow(new IllegalStateException("backend unavailable"));
    assertThrows(
        TrinoException.class,
        () ->
            manager.createCatalogConnectorContext(
                "memory",
                createConnectorConfig(catalogConfigJson("test", "memory")),
                mockContext()));
    assertFalse(manager.catalogConnectorExist("memory"));
    if (removeMetalake) {
      Mockito.doReturn(new GravitinoMetalake[0]).when(fixture.client).listMetalakes();
    } else {
      fixture.withCatalogs();
    }
    when(fixture.catalogRegister.isPersistedGravitinoCatalog("memory"))
        .thenReturn(true)
        .thenThrow(new IOException("catalog store unavailable"))
        .thenReturn(false);
    fixture.userClient = mock(GravitinoAdminClient.class);
    when(fixture.userClient.loadMetalake("test")).thenThrow(new ForbiddenException("denied"));
    var access = new GravitinoSystemAccessControl(() -> manager);
    var context =
        new SystemSecurityContext(Identity.ofUser("alice"), new QueryId("test"), Instant.now());
    Set<String> catalogs = Set.of("memory", "system");

    manager.loadMetalakeSync();
    assertEquals(Set.of("system"), access.filterCatalogs(context, catalogs));
    manager.loadMetalakeSync();
    assertEquals(Set.of("system"), access.filterCatalogs(context, catalogs));
    manager.loadMetalakeSync();
    assertEquals(catalogs, access.filterCatalogs(context, catalogs));
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());
  }

  @Test
  void testUserCatalogListingRefreshesPrivilegesAndClosesClients() throws Exception {
    LoadFixture fixture = new LoadFixture();
    CatalogConnectorManager manager =
        fixture.createManager(
            Map.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "simple",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));
    ConnectorIdentity alice = ConnectorIdentity.ofUser("alice");
    GravitinoAdminClient userClient = mock(GravitinoAdminClient.class);
    GravitinoMetalake userMetalake = mock(GravitinoMetalake.class);
    when(userClient.loadMetalake("test")).thenReturn(userMetalake);
    when(userClient.loadMetalake("private")).thenThrow(new ForbiddenException("denied"));
    when(userMetalake.listCatalogs()).thenReturn(new String[] {"allowed"}, new String[0]);
    fixture.userClient = userClient;
    assertEquals(
        Map.of("test", Set.of("allowed"), "private", Set.of()),
        manager.listCatalogsForUser(alice, Set.of("test", "private")));
    assertEquals(Map.of("test", Set.of()), manager.listCatalogsForUser(alice, Set.of("test")));
    verify(userClient, times(2)).close();
    verify(userMetalake, times(2)).listCatalogs();
    verify(fixture.metalake, never()).listCatalogs();
  }

  @Test
  void testUserCatalogListingFailureClosesClientAndPropagates() throws Exception {
    LoadFixture fixture = new LoadFixture();
    CatalogConnectorManager manager =
        fixture.createManager(
            Map.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "simple",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));
    ConnectorIdentity alice = ConnectorIdentity.ofUser("alice");
    GravitinoAdminClient userClient = mock(GravitinoAdminClient.class);
    when(userClient.loadMetalake("test")).thenThrow(new RESTException("server unavailable"));
    fixture.userClient = userClient;
    assertThrows(TrinoException.class, () -> manager.listCatalogsForUser(alice, Set.of("test")));
    verify(userClient).close();
    verify(fixture.metalake, never()).listCatalogs();
  }

  @Test
  void testMissingOAuthTokenDoesNotUseServiceIdentity() throws Exception {
    LoadFixture fixture = new LoadFixture();
    CatalogConnectorManager manager =
        fixture.createManager(
            Map.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));
    fixture.userClient = mock(GravitinoAdminClient.class);
    assertEquals(
        Map.of("test", Set.of()),
        manager.listCatalogsForUser(ConnectorIdentity.ofUser("alice"), Set.of("test")));
    verifyNoInteractions(fixture.userClient);
    verify(fixture.metalake, never()).listCatalogs();
  }

  @Test
  public void testSingleMetalakeCatalogNaming() throws Exception {
    CatalogConnectorManager manager =
        createManager(
            ImmutableMap.of(
                "gravitino.uri",
                "http://127.0.0.1:8090",
                "gravitino.metalake",
                "test",
                "gravitino.use-single-metalake",
                "true"));

    assertEquals("memory", manager.getTrinoCatalogName("test", "memory"));
  }

  @Test
  public void testMultiMetalakeCatalogNaming() throws Exception {
    CatalogConnectorManager manager =
        createManager(
            ImmutableMap.of(
                "gravitino.uri",
                "http://127.0.0.1:8090",
                "gravitino.metalake",
                "test",
                "gravitino.use-single-metalake",
                "false"));

    assertEquals("\"test.memory\"", manager.getTrinoCatalogName("test", "memory"));
  }

  @Test
  public void testSingleMetalakeRejectsDifferentMetalakeConnector() throws Exception {
    CatalogConnectorFactory catalogFactory = createCatalogConnectorFactory();
    CatalogConnectorManager manager =
        createManager(
            catalogFactory,
            ImmutableMap.of(
                "gravitino.uri",
                "http://127.0.0.1:8090",
                "gravitino.metalake",
                "test",
                "gravitino.use-single-metalake",
                "true"));

    GravitinoConfig connectorConfig = createConnectorConfig(catalogConfigJson("test", "memory"));
    assertDoesNotThrow(
        () -> manager.createCatalogConnectorContext("test0", connectorConfig, mockContext()));

    GravitinoConfig otherConnectorConfig =
        createConnectorConfig(catalogConfigJson("test2", "memory"));
    TrinoException error =
        assertThrows(
            TrinoException.class,
            () ->
                manager.createCatalogConnectorContext(
                    "test1", otherConnectorConfig, mockContext()));
    assertEquals(
        GravitinoErrorCode.GRAVITINO_UNSUPPORTED_OPERATION.toErrorCode(), error.getErrorCode());
    assertTrue(error.getMessage().contains("belongs to metalake test2"), error.getMessage());
  }

  @Test
  public void testMultiMetalakeAllowsDifferentMetalakeConnector() throws Exception {
    CatalogConnectorFactory catalogFactory = createCatalogConnectorFactory();
    CatalogConnectorManager manager =
        createManager(
            catalogFactory,
            ImmutableMap.of(
                "gravitino.uri",
                "http://127.0.0.1:8090",
                "gravitino.metalake",
                "test",
                "gravitino.use-single-metalake",
                "false"));

    GravitinoConfig connectorConfig = createConnectorConfig(catalogConfigJson("test", "memory"));
    assertDoesNotThrow(
        () -> manager.createCatalogConnectorContext("test0", connectorConfig, mockContext()));

    GravitinoConfig otherConnectorConfig =
        createConnectorConfig(catalogConfigJson("test2", "memory"));
    assertDoesNotThrow(
        () -> manager.createCatalogConnectorContext("test1", otherConnectorConfig, mockContext()));
  }

  @Test
  public void testSkipCatalogPatterns() throws Exception {
    CatalogConnectorManager manager =
        createManager(
            ImmutableMap.of(
                "gravitino.uri",
                "http://127.0.0.1:8090",
                "gravitino.metalake",
                "test1",
                "gravitino.trino.skip-catalog-patterns",
                "a.*, b1"));

    assertTrue(manager.skipCatalog("a1"));
    assertTrue(manager.skipCatalog("b1"));
    assertFalse(manager.skipCatalog("b2"));
  }

  @Test
  public void testSuccessfulRegistrationIsRecorded() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    assertEquals("test", state.getMetalake());
    assertEquals("memory", state.getCatalogName());
    assertEquals("memory", state.getTrinoCatalogName());
    assertEquals("memory", state.getProvider());
    assertNull(state.getLastError());
    assertEquals(0, state.getFailureCount());
    assertTrue(state.getLastSuccessTimeMs() > 0);

    assertTrue(manager.isTrinoReachable());
    assertNull(manager.getLoadOutcome().getLastError());
    assertEquals(0, manager.getLoadOutcome().getConsecutiveFailures());
    assertTrue(manager.getMetalakeErrors().isEmpty());
  }

  @Test
  public void testRegistrationFailureIsRecorded() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    doThrow(
            new TrinoException(
                GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR,
                "Access Denied: Cannot create catalog memory"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("Access Denied"));
    assertEquals(1, state.getFailureCount());
    assertEquals(0, state.getLastSuccessTimeMs());

    // A second failing round must accumulate rather than reset the failure count.
    manager.loadMetalakeSync();
    state = singleState(manager);
    assertEquals(2, state.getFailureCount());
    assertEquals(0, state.getLastSuccessTimeMs());
  }

  @Test
  public void testRegistrationFailureIsReportedByStoredProcedureMessage() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    doThrow(
            new TrinoException(
                GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR,
                "Access Denied: Cannot create catalog memory"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    String description = manager.describeRegistrationFailure("test", "memory");
    assertTrue(description.contains("FAILED"));
    assertTrue(description.contains("Access Denied"));
  }

  @Test
  public void testNonRelationalCatalogIsRecorded() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("files", "hadoop", Catalog.Type.FILESET));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.UNSUPPORTED, state.getStatus());
    assertTrue(state.getLastError().contains("FILESET"));
  }

  @Test
  public void testUnsupportedProviderIsRecorded() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("other", "unknown", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.UNSUPPORTED, state.getStatus());
    assertTrue(state.getLastError().contains("unknown"));
    assertEquals("unknown", state.getProvider());
  }

  @Test
  public void testFailureBeforeProviderIsKnownKeepsPreviousProvider() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertEquals("memory", singleState(manager).getProvider());

    // The next attempt fails before the provider can even be read off the catalog.
    when(catalog.properties()).thenThrow(new RuntimeException("simulated: invalid properties"));
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    // The provider a previous successful attempt discovered must not be blanked out.
    assertEquals("memory", state.getProvider());
  }

  @Test
  public void testSkippedCatalogIsRecorded() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.trino.skip-catalog-patterns", "mem.*"));
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.SKIPPED, state.getStatus());
    assertTrue(state.getLastError().contains("skip-catalog-patterns"));
  }

  @Test
  public void testStaleStateIsPruned() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog first = mockCatalog("a", "memory", Catalog.Type.RELATIONAL);
    Catalog second = mockCatalog("b", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(first, second);

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertEquals(2, manager.getCatalogRegistrationStates().size());

    // The second catalog is dropped in the Gravitino server, its state must not linger.
    fixture.withCatalogs(first);
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals("a", state.getCatalogName());
  }

  @Test
  public void testListCatalogsFailureIsRecordedPerMetalake() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertEquals(CatalogRegistrationState.Status.REGISTERED, singleState(manager).getStatus());

    Mockito.doThrow(new RuntimeException("Connection refused"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    manager.loadMetalakeSync();

    Map<String, String> metalakeErrors = manager.getMetalakeErrors();
    assertEquals(1, metalakeErrors.size());
    assertTrue(metalakeErrors.get("test").contains("Connection refused"));
    // A transient listing failure must not turn a healthy catalog into a failed one.
    assertEquals(CatalogRegistrationState.Status.REGISTERED, singleState(manager).getStatus());
  }

  @Test
  public void testUnreachableServerIsRecordedInLoadStatus() throws Exception {
    LoadFixture fixture = new LoadFixture();
    when(fixture.client.loadMetalake(any())).thenThrow(new RuntimeException("Connection refused"));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorManager.LoadOutcome loadOutcome = manager.getLoadOutcome();
    assertNotNull(loadOutcome.getLastError());
    assertTrue(loadOutcome.getLastError().contains("Connection refused"));
    assertEquals(1, loadOutcome.getConsecutiveFailures());
    assertEquals(0, loadOutcome.getLastSuccessTimeMs());
    assertTrue(manager.getLastLoadAttemptTimeMs() > 0);
    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
  }

  @Test
  public void testUnreachableTrinoIsRecordedInLoadStatus() throws Exception {
    LoadFixture fixture = new LoadFixture();
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    assertFalse(manager.isTrinoReachable());
    String lastError = manager.getLoadOutcome().getLastError();
    assertNotNull(lastError);
    assertTrue(lastError.contains("The Trino server is not reachable"));
    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
  }

  @Test
  public void testCatalogRecoversFromFailure() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertEquals(CatalogRegistrationState.Status.FAILED, singleState(manager).getStatus());

    // The underlying problem is fixed; the row must not stay stuck on FAILED.
    Mockito.reset(fixture.catalogRegister);
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(true);
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    assertNull(state.getLastError());
    assertEquals(0, state.getFailureCount());
    assertTrue(state.getLastSuccessTimeMs() > 0);
  }

  @Test
  public void testFailureAfterSuccessKeepsLastSuccessTime() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    long successTime = singleState(manager).getLastSuccessTimeMs();
    assertTrue(successTime > 0);

    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());
    manager.loadMetalakeSync();

    // A catalog that regressed must keep telling the user when it last worked.
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertEquals(1, state.getFailureCount());
    assertEquals(successTime, state.getLastSuccessTimeMs());
  }

  @Test
  public void testUnsupportedCatalogKeepsLastSuccessTime() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    long successTime = singleState(manager).getLastSuccessTimeMs();

    // The provider changes to one the connector does not support.
    when(catalog.provider()).thenReturn("unknown");
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.UNSUPPORTED, state.getStatus());
    assertEquals(successTime, state.getLastSuccessTimeMs());
  }

  @Test
  public void testSkippedCatalogSurvivesPruning() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.trino.skip-catalog-patterns", "mem.*"));
    manager.loadMetalakeSync();
    manager.loadMetalakeSync();

    // The row must not flicker away on the second iteration.
    assertEquals(CatalogRegistrationState.Status.SKIPPED, singleState(manager).getStatus());
  }

  @Test
  public void testMetalakeErrorClearsOnRecovery() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    Mockito.doThrow(new RuntimeException("Connection refused"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    manager.loadMetalakeSync();
    assertEquals(1, manager.getMetalakeErrors().size());
    // A metalake that cannot be listed is not a healthy loop.
    assertNotNull(manager.getLoadOutcome().getLastError());
    assertEquals(0, manager.getLoadOutcome().getLastSuccessTimeMs());

    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    manager.loadMetalakeSync();

    assertTrue(manager.getMetalakeErrors().isEmpty());
    CatalogConnectorManager.LoadOutcome loadOutcome = manager.getLoadOutcome();
    assertNull(loadOutcome.getLastError());
    assertEquals(0, loadOutcome.getConsecutiveFailures());
    assertTrue(loadOutcome.getLastSuccessTimeMs() > 0);
  }

  @Test
  public void testUnloadFailureKeepsCatalogVisibleInState() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // Trino has the connector, so the manager will try to unload it when it disappears.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .unregisterCatalog(any());
    Mockito.doReturn(new Catalog[0]).when(fixture.metalake).listCatalogsInfo();
    manager.loadMetalakeSync();

    // The catalog is gone from Gravitino but still registered in Trino: the state must say so
    // rather than disappear.
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("could not be unregistered"));
  }

  @Test
  public void testUnloadFailureKeepsStateWhenMetalakeVanishes() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.use-single-metalake", "false"));
    manager.loadMetalakeSync();

    // Trino has the connector, so the manager will try to unload it when the metalake disappears.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .unregisterCatalog(any());
    Mockito.doReturn(new GravitinoMetalake[0]).when(fixture.client).listMetalakes();

    manager.loadMetalakeSync();

    // The whole metalake is gone but the catalog is still registered in Trino: pruning the
    // metalake's state must not take the failure it just recorded with it.
    assertTrue(manager.catalogConnectorExist("memory"));
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("The metalake was removed"));
  }

  @Test
  public void testRefreshFailureKeepsRegisteredCatalogRegistered() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // Trino loaded the catalog Gravitino registered, so it is live from now on.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    when(catalog.properties()).thenThrow(new RuntimeException("simulated: invalid properties"));
    manager.loadMetalakeSync();

    // The catalog is still registered and queryable, so a failed refresh must not flip it to
    // FAILED and hide that it is usable.
    assertTrue(manager.catalogConnectorExist("memory"));
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    assertNull(state.getLastError());
  }

  @Test
  public void testUnknownCatalogTypeFailsTheMetalakeListing() throws Exception {
    LoadFixture fixture = new LoadFixture();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    // The client library cannot map a listed catalog's type, e.g. DTOConverters.toCatalog throwing
    // for a type it does not know, which fails the listing of the whole metalake.
    Mockito.doThrow(new UnsupportedOperationException("Unsupported catalog type: UNKNOWN"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    manager.loadMetalakeSync();

    assertTrue(manager.getMetalakeErrors().get("test").contains("Unsupported catalog type"));
    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
    assertFalse(manager.catalogConnectorExist("memory"));
  }

  @Test
  public void testUnchangedCatalogIsNotReRegistered() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    Audit audit = mock(Audit.class);
    Instant modifiedTime = Instant.ofEpochMilli(1000L);
    when(audit.createTime()).thenReturn(modifiedTime);
    when(audit.lastModifiedTime()).thenReturn(modifiedTime);
    when(catalog.auditInfo()).thenReturn(audit);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // Trino holds a connector built from the very same version the server reports.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getCatalog())
        .thenReturn(
            new GravitinoCatalog(
                "test", "memory", "memory", ImmutableMap.of(), modifiedTime.toEpochMilli()));
    Mockito.clearInvocations(fixture.catalogRegister);

    manager.loadMetalakeSync();

    // Nothing changed, so the connector must be left alone rather than dropped and rebuilt.
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());
    verify(fixture.catalogRegister, never()).registerCatalog(any(), any());
    assertTrue(manager.catalogConnectorExist("memory"));
    assertEquals(CatalogRegistrationState.Status.REGISTERED, singleState(manager).getStatus());
  }

  @Test
  public void testUpdatedCatalogIsReRegistered() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // Trino holds a connector built from an older version than the one the server reports.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));
    Mockito.clearInvocations(fixture.catalogRegister);

    manager.loadMetalakeSync();

    // The old connector is dropped and the new definition registered in its place.
    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    verify(fixture.catalogRegister, times(1)).registerCatalog(Mockito.eq("memory"), any());
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    assertNull(state.getLastError());
  }

  @Test
  public void testCatalogsAreLoadedWithOneDetailedListing() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog first = mockCatalog("a", "memory", Catalog.Type.RELATIONAL);
    Catalog second = mockCatalog("b", "memory", Catalog.Type.RELATIONAL);
    Mockito.doReturn(new Catalog[] {first, second}).when(fixture.metalake).listCatalogsInfo();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    manager.loadMetalakeSync();
    manager.loadMetalakeSync();

    // Every refresh reads all catalogs with one request instead of one request per catalog.
    verify(fixture.metalake, times(2)).listCatalogsInfo();
    verify(fixture.metalake, never()).listCatalogs();
    verify(fixture.metalake, never()).loadCatalog(any());
    List<CatalogRegistrationState> states = manager.getCatalogRegistrationStates();
    assertEquals(2, states.size());
    for (CatalogRegistrationState state : states) {
      assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    }
  }

  @Test
  public void testDeletedCatalogWithConnectorIsRemoved() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    // The catalog is deleted in Gravitino and unregisters cleanly from Trino.
    Mockito.doReturn(new Catalog[0]).when(fixture.metalake).listCatalogsInfo();
    manager.loadMetalakeSync();

    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
    assertNull(manager.getLoadOutcome().getLastError());
  }

  @Test
  public void testVanishedMetalakeCleansUpItsConnectors() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.use-single-metalake", "false"));
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));
    assertTrue(manager.getUsedMetalakes().contains("test"));

    // The metalake is deleted in Gravitino and its catalog unregisters cleanly from Trino.
    Mockito.doReturn(new GravitinoMetalake[0]).when(fixture.client).listMetalakes();
    manager.loadMetalakeSync();

    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
    assertTrue(manager.getMetalakeErrors().isEmpty());
    // getUsedMetalakes() reads the cached metalake handles, so an empty set is what proves the
    // deleted metalake was dropped from the cache too.
    assertTrue(manager.getUsedMetalakes().isEmpty());
  }

  @Test
  public void testUnsetMetalakeLoadsEveryMetalake() throws Exception {
    LoadFixture fixture = new LoadFixture().withoutMetalake();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    fixture.withSecondMetalake("dev", mockCatalog("sandbox", "memory", Catalog.Type.RELATIONAL));

    // The default naming mode, which loads only the configured metalake when there is one.
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    verify(fixture.client, times(1)).listMetalakes();
    verify(fixture.client, never()).loadMetalake(any());
    // Unqualified names: the naming mode is independent from which metalakes are loaded.
    verify(fixture.catalogRegister, times(1)).registerCatalog(eq("memory"), any());
    verify(fixture.catalogRegister, times(1)).registerCatalog(eq("sandbox"), any());
    assertEquals(ImmutableSet.of("test", "dev"), ImmutableSet.copyOf(manager.getUsedMetalakes()));
    assertEquals(2, manager.getCatalogRegistrationStates().size());
    assertEquals(2, manager.getCatalogRegistrationStates(null).size());
    assertEquals(1, manager.getCatalogRegistrationStates("dev").size());
    assertNull(manager.getLoadOutcome().getLastError());
  }

  @Test
  public void testConfiguredMetalakeStillLoadsOnlyItself() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    fixture.withSecondMetalake("dev", mockCatalog("sandbox", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    verify(fixture.client, never()).listMetalakes();
    verify(fixture.catalogRegister, never()).registerCatalog(eq("sandbox"), any());
    assertEquals(ImmutableSet.of("test"), ImmutableSet.copyOf(manager.getUsedMetalakes()));
  }

  @Test
  public void testSameCatalogNameInAnotherMetalakeIsReportedNotRegistered() throws Exception {
    LoadFixture fixture = new LoadFixture().withoutMetalake();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    fixture.withSecondMetalake("dev", mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    // Built from the same definition the server reports, so that the next cycle sees it as up to
    // date. Built outside the answer below: touching the catalog mock while a stubbing is in
    // progress would break that stubbing.
    GravitinoCatalog registered = new GravitinoCatalog("test", catalog, ImmutableMap.of());
    // What Trino does while CREATE CATALOG runs: the first registration creates the connector, so
    // the manager knows which metalake owns the Trino catalog name from then on.
    Mockito.doAnswer(
            invocation -> {
              CatalogConnectorContext context =
                  manager.createCatalogConnectorContext(
                      "memory",
                      createConnectorConfig(catalogConfigJson("test", "memory")),
                      mockContext());
              when(context.getCatalog()).thenReturn(registered);
              return null;
            })
        .when(fixture.catalogRegister)
        .registerCatalog(eq("memory"), any());
    manager.loadMetalakeSync();

    // Registered once, by the metalake listed first.
    verify(fixture.catalogRegister, times(1)).registerCatalog(eq("memory"), any());
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());
    assertEquals(2, manager.getCatalogRegistrationStates().size());
    CatalogRegistrationState winner = manager.getCatalogRegistrationStates("test").get(0);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, winner.getStatus());
    CatalogRegistrationState loser = manager.getCatalogRegistrationStates("dev").get(0);
    assertEquals(CatalogRegistrationState.Status.FAILED, loser.getStatus());
    assertEquals("memory", loser.getTrinoCatalogName());
    assertTrue(
        loser.getLastError().contains("already registered by metalake test"), loser.getLastError());
    assertTrue(manager.describeRegistrationFailure("dev", "memory").contains("already registered"));
    // The other metalake's failure does not fail the run as a whole.
    assertTrue(manager.getMetalakeErrors().isEmpty());

    // The next cycle neither refreshes the first over the second nor unregisters it.
    manager.loadMetalakeSync();
    verify(fixture.catalogRegister, times(1)).registerCatalog(eq("memory"), any());
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());
    assertEquals(
        CatalogRegistrationState.Status.REGISTERED,
        manager.getCatalogRegistrationStates("test").get(0).getStatus());
    assertEquals(
        CatalogRegistrationState.Status.FAILED,
        manager.getCatalogRegistrationStates("dev").get(0).getStatus());
  }

  @Test
  public void testLoserStateIsPrunedWhenItsCatalogIsDeleted() throws Exception {
    LoadFixture fixture = new LoadFixture().withoutMetalake();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    GravitinoMetalake dev =
        fixture.withSecondMetalake("dev", mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    String[] owner = {"test"};
    registerOwnerOnCreate(fixture, manager, owner, catalog);
    manager.loadMetalakeSync();
    assertEquals(
        CatalogRegistrationState.Status.FAILED,
        manager.getCatalogRegistrationStates("dev").get(0).getStatus());

    // The losing catalog is deleted in Gravitino. The winner still holds the Trino name, which
    // must not keep the loser's row alive.
    Mockito.doReturn(new Catalog[0]).when(dev).listCatalogsInfo();
    manager.loadMetalakeSync();

    assertTrue(manager.getCatalogRegistrationStates("dev").isEmpty());
    assertEquals(
        CatalogRegistrationState.Status.REGISTERED,
        manager.getCatalogRegistrationStates("test").get(0).getStatus());
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());

    // The same holds when the losing metalake disappears altogether.
    Mockito.doReturn(new GravitinoMetalake[] {fixture.metalake})
        .when(fixture.client)
        .listMetalakes();
    manager.loadMetalakeSync();
    assertTrue(manager.getCatalogRegistrationStates("dev").isEmpty());
    assertEquals(1, manager.getCatalogRegistrationStates().size());
    verify(fixture.catalogRegister, never()).unregisterCatalog(any());
  }

  @Test
  public void testLoserTakesOverWhenWinnerIsDropped() throws Exception {
    LoadFixture fixture = new LoadFixture().withoutMetalake();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    fixture.withSecondMetalake("dev", catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    String[] owner = {"test"};
    registerOwnerOnCreate(fixture, manager, owner, catalog);
    manager.loadMetalakeSync();
    assertNotNull(manager.getCatalogConnector("test", "memory"));
    assertNull(manager.getCatalogConnector("dev", "memory"));

    // The winning catalog is deleted in Gravitino, which frees the Trino name for the loser.
    Mockito.doReturn(new Catalog[0]).when(fixture.metalake).listCatalogsInfo();
    owner[0] = "dev";
    manager.loadMetalakeSync();

    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    verify(fixture.catalogRegister, times(2)).registerCatalog(eq("memory"), any());
    assertTrue(manager.getCatalogRegistrationStates("test").isEmpty());
    assertEquals(
        CatalogRegistrationState.Status.REGISTERED,
        manager.getCatalogRegistrationStates("dev").get(0).getStatus());
    assertNull(manager.getCatalogConnector("test", "memory"));
    assertNotNull(manager.getCatalogConnector("dev", "memory"));
  }

  // What Trino does while CREATE CATALOG runs: registering creates the connector, whose owning
  // metalake is whatever owner[0] names at that time.
  private static void registerOwnerOnCreate(
      LoadFixture fixture, CatalogConnectorManager manager, String[] owner, Catalog catalog) {
    Mockito.doAnswer(
            invocation -> {
              String metalake = owner[0];
              // Built before the stubbing: touching the catalog mock while a stubbing is in
              // progress would break that stubbing.
              GravitinoCatalog registered =
                  new GravitinoCatalog(metalake, catalog, ImmutableMap.of());
              CatalogConnectorContext context =
                  manager.createCatalogConnectorContext(
                      "memory",
                      createConnectorConfig(catalogConfigJson(metalake, "memory")),
                      mockContext());
              GravitinoMetalake handle = manager.getMetalake(metalake);
              when(context.getCatalog()).thenReturn(registered);
              when(context.getMetalake()).thenReturn(handle);
              return null;
            })
        .when(fixture.catalogRegister)
        .registerCatalog(eq("memory"), any());
  }

  @Test
  public void testCatalogStatesAreFilteredPerMetalake() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    // A second metalake loaded by the same manager, which every entry catalog shares.
    GravitinoMetalake devMetalake = mock(GravitinoMetalake.class);
    when(devMetalake.name()).thenReturn("dev");
    Catalog devCatalog = mockCatalog("sandbox", "memory", Catalog.Type.RELATIONAL);
    Mockito.doReturn(new Catalog[] {devCatalog}).when(devMetalake).listCatalogsInfo();
    Mockito.doReturn(new GravitinoMetalake[] {fixture.metalake, devMetalake})
        .when(fixture.client)
        .listMetalakes();

    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.use-single-metalake", "false"));
    manager.loadMetalakeSync();

    assertEquals(2, manager.getCatalogRegistrationStates().size());

    // Each entry catalog's system tables read through this filter, so it must not leak the other
    // metalake's rows.
    List<CatalogRegistrationState> testStates = manager.getCatalogRegistrationStates("test");
    assertEquals(1, testStates.size());
    assertEquals("memory", testStates.get(0).getCatalogName());
    List<CatalogRegistrationState> devStates = manager.getCatalogRegistrationStates("dev");
    assertEquals(1, devStates.size());
    assertEquals("sandbox", devStates.get(0).getCatalogName());
  }

  @Test
  public void testSkipPatternMatchesQualifiedCatalogName() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    // In multi metalake mode the catalog is registered under its qualified Trino name, and that
    // is the name the skip patterns are matched against.
    CatalogConnectorManager manager =
        fixture.createManager(
            ImmutableMap.of(
                "gravitino.use-single-metalake",
                "false",
                "gravitino.trino.skip-catalog-patterns",
                ".*test\\.memory.*"),
            // The qualified name Trino sees in multi metalake mode, quotes included.
            (metalakeName, catalog) -> "\"" + metalakeName + "." + catalog + "\"");
    assertTrue(manager.skipCatalog(manager.getTrinoCatalogName("test", "memory")));

    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.SKIPPED, state.getStatus());
    assertTrue(state.getLastError().contains("skip-catalog-patterns"));
    verify(fixture.catalogRegister, never()).registerCatalog(any(), any());
  }

  @Test
  public void testRecordedErrorRedactsSecrets() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    // What a driver that echoes the failing CREATE CATALOG back would report.
    doThrow(
            new TrinoException(
                GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR,
                "Query failed: CREATE CATALOG memory USING gravitino WITH ("
                    + "\"trino.bypass.password\"='hunter2')"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // The exception keeps its own message; the text the status tables report does not.
    CatalogRegistrationState state = singleState(manager);
    assertFalse(state.getLastError().contains("hunter2"));
    assertTrue(state.getLastError().contains("\"trino.bypass.password\"='***'"));
  }

  @Test
  public void testRepeatedUnreachableTrinoKeepsItsOwnMessage() throws Exception {
    LoadFixture fixture = new LoadFixture();
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    // The second attempt reports the same message as the first, which is the branch that logs a
    // repeated failure. It carries no cause, and rendering one anyway would fail there.
    manager.loadMetalakeSync();
    manager.loadMetalakeSync();

    CatalogConnectorManager.LoadOutcome outcome = manager.getLoadOutcome();
    assertTrue(outcome.getLastError().contains("The Trino server is not reachable"));
    assertEquals(2, outcome.getConsecutiveFailures());
  }

  @Test
  public void testMetalakeFailureAggregationKeepsItsOwnMessage() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Mockito.doThrow(new RESTException("simulated: listing failed"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    manager.loadMetalakeSync();

    // The aggregated failure has no single cause of its own, and load_status must report it
    // rather than whatever went wrong while trying to log it.
    CatalogConnectorManager.LoadOutcome outcome = manager.getLoadOutcome();
    assertTrue(outcome.getLastError().contains("1 of 1 metalakes failed"));
    assertTrue(outcome.getLastError().contains("simulated: listing failed"));
  }

  @Test
  public void testLiveCatalogBecomingUnsupportedIsUnregistered() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    // The catalog was dropped and recreated under the same name with a provider this connector
    // cannot serve.
    when(catalog.provider()).thenReturn("unsupported-provider");
    manager.loadMetalakeSync();

    // Leaving it registered would keep Trino serving a catalog the status table calls
    // UNSUPPORTED.
    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.UNSUPPORTED, state.getStatus());
    assertTrue(state.getLastError().contains("unsupported-provider"));
  }

  @Test
  public void testLiveCatalogMatchingSkipPatternIsUnregistered() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    // The operator added a skip pattern that now matches a catalog Trino already serves.
    manager.updateConfig(
        fixture.config(ImmutableMap.of("gravitino.trino.skip-catalog-patterns", "mem.*")));
    manager.loadMetalakeSync();

    verify(fixture.catalogRegister, times(1)).unregisterCatalog("memory");
    assertFalse(manager.catalogConnectorExist("memory"));
    assertEquals(CatalogRegistrationState.Status.SKIPPED, singleState(manager).getStatus());
  }

  @Test
  public void testUpdateConfigPropagatesToCatalogFactory() throws Exception {
    LoadFixture fixture = new LoadFixture();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    // The fixture applies an initial config through manager.config(); ignore that call so the
    // assertion targets only the explicit re-application below.
    Mockito.clearInvocations(fixture.catalogFactory);

    GravitinoConfig newConfig =
        fixture.config(ImmutableMap.of("gravitino.iceberg.rest-routing-enabled", "false"));
    manager.updateConfig(newConfig);

    verify(fixture.catalogFactory, times(1)).updateConfig(newConfig);
  }

  @Test
  public void testSkippedCatalogUnregisterFailureIsNotReportedAsDeletion() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .unregisterCatalog(any());

    manager.updateConfig(
        fixture.config(ImmutableMap.of("gravitino.trino.skip-catalog-patterns", "mem.*")));
    manager.loadMetalakeSync();

    // The catalog still exists in Gravitino, so its owner must not be told it was deleted.
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("skip-catalog-patterns"));
    assertFalse(state.getLastError().contains("deleted in Gravitino"));
  }

  @Test
  public void testUnchangedCatalogKeepsItsSuccessTime() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    Audit audit = mock(Audit.class);
    Instant modifiedTime = Instant.ofEpochMilli(1000L);
    when(audit.createTime()).thenReturn(modifiedTime);
    when(audit.lastModifiedTime()).thenReturn(modifiedTime);
    when(catalog.auditInfo()).thenReturn(audit);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getCatalog())
        .thenReturn(
            new GravitinoCatalog(
                "test", "memory", "memory", ImmutableMap.of(), modifiedTime.toEpochMilli()));
    long registeredAt = singleState(manager).getLastSuccessTimeMs();

    Thread.sleep(5);
    manager.loadMetalakeSync();

    // A poll that found nothing to do is not a new registration: advancing the time here would
    // make last_success_time say nothing more than last_attempt_time already does.
    CatalogRegistrationState state = singleState(manager);
    assertEquals(registeredAt, state.getLastSuccessTimeMs());
    // The poll still happened, so the row must not look like a catalog the loop stopped visiting.
    assertTrue(state.getLastAttemptTimeMs() > registeredAt);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
  }

  @Test
  public void testTrinoBecomingUnreachableIsReported() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertTrue(manager.isTrinoReachable());

    // The coordinator restarted, or the connection behind the register died. A reachability that
    // was latched on the first success would keep the loop issuing statements over it and report
    // every catalog failing separately instead of the one reason they all did.
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);
    when(fixture.catalogRegister.getLastConnectionError()).thenReturn("Connection reset");
    manager.loadMetalakeSync();

    assertFalse(manager.isTrinoReachable());
    CatalogConnectorManager.LoadOutcome outcome = manager.getLoadOutcome();
    assertFalse(outcome.isTrinoReachable());
    assertTrue(outcome.getLastError().contains("The Trino server is not reachable"));
    assertTrue(outcome.getLastError().contains("Connection reset"));
  }

  @Test
  public void testUnsupportedUnregisterFailureKeepsTheCatalogVisible() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    when(catalog.provider()).thenReturn("unsupported-provider");
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .unregisterCatalog(any());
    manager.loadMetalakeSync();

    // Reporting it as merely UNSUPPORTED would hide that Trino is still serving it.
    assertTrue(manager.catalogConnectorExist("memory"));
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("could not be unregistered"));
  }

  @Test
  public void testUnreachableTrinoReportsNoMetalakeErrors() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Mockito.doThrow(new RESTException("simulated: listing failed"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertFalse(manager.getLoadOutcome().getMetalakeErrors().isEmpty());

    // Trino goes away. This cycle touches no metalake at all, so the errors left over from the
    // previous one say nothing about it.
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);
    manager.loadMetalakeSync();

    CatalogConnectorManager.LoadOutcome outcome = manager.getLoadOutcome();
    assertFalse(outcome.isTrinoReachable());
    assertTrue(outcome.getMetalakeErrors().isEmpty());
  }

  @Test
  public void testUnreachableTrinoDoesNotQuoteStaleMetalakeErrors() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Mockito.doThrow(new RESTException("simulated: listing failed"))
        .when(fixture.metalake)
        .listCatalogsInfo();
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();
    assertTrue(manager.describeRegistrationFailure("test", "memory").contains("listing failed"));

    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);
    manager.loadMetalakeSync();

    // The stored procedure and the load status table must not describe the same attempt
    // differently: this one stopped at the reachability check and touched no metalake.
    assertTrue(manager.getMetalakeErrors().isEmpty());
    assertFalse(manager.describeRegistrationFailure("test", "memory").contains("listing failed"));
  }

  @Test
  public void testCatalogObservedRegisteredAfterAFailureGetsASuccessTime() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    Audit audit = mock(Audit.class);
    Instant modifiedTime = Instant.ofEpochMilli(1000L);
    when(audit.createTime()).thenReturn(modifiedTime);
    when(audit.lastModifiedTime()).thenReturn(modifiedTime);
    when(catalog.auditInfo()).thenReturn(audit);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    // A live connector whose row is FAILED, e.g. an unregistration that did not go through.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getMetalake()).thenReturn(fixture.metalake);
    when(context.getCatalog())
        .thenReturn(
            new GravitinoCatalog(
                "test", "memory", "memory", ImmutableMap.of(), modifiedTime.toEpochMilli()));
    when(catalog.provider()).thenReturn("unsupported-provider");
    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .unregisterCatalog(any());
    manager.loadMetalakeSync();
    assertEquals(CatalogRegistrationState.Status.FAILED, singleState(manager).getStatus());
    assertEquals(0, singleState(manager).getLastSuccessTimeMs());

    // The catalog is supported again. Nothing changed, so no re-registration runs, but the
    // catalog is demonstrably registered and must not report that it never succeeded.
    when(catalog.provider()).thenReturn("memory");
    manager.loadMetalakeSync();

    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.REGISTERED, state.getStatus());
    assertTrue(state.getLastSuccessTimeMs() > 0);
  }

  @Test
  public void testReloadFailureAfterUnregisterIsRecordedAsFailed() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    // Trino already has a live connector for this catalog, built from an older version.
    CatalogConnectorContext context =
        manager.createCatalogConnectorContext(
            "memory", createConnectorConfig(catalogConfigJson("test", "memory")), mockContext());
    when(context.getCatalog())
        .thenReturn(new GravitinoCatalog("test", "memory", "memory", ImmutableMap.of(), 0L));

    // The Gravitino server now reports a newer version, so the load loop takes the reload path:
    // reloadCatalog() unregisters the old connector before attempting to re-register it.
    Audit audit = mock(Audit.class);
    when(audit.createTime()).thenReturn(Instant.now());
    when(audit.lastModifiedTime()).thenReturn(Instant.now());
    when(catalog.auditInfo()).thenReturn(audit);

    doThrow(new TrinoException(GravitinoErrorCode.GRAVITINO_RUNTIME_ERROR, "Access Denied"))
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    manager.loadMetalakeSync();

    // The old connector is genuinely gone from Trino now; the state must say FAILED with the
    // real cause instead of assuming the catalog is still usable.
    assertFalse(manager.catalogConnectorExist("memory"));
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("Access Denied"));
  }

  @Test
  public void testTrinoConnectionErrorIsReported() throws Exception {
    LoadFixture fixture = new LoadFixture();
    when(fixture.catalogRegister.isTrinoReachable()).thenReturn(false);
    when(fixture.catalogRegister.getLastConnectionError())
        .thenReturn("Authentication failed: Access Denied");

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // "Waiting for Trino" alone would read the same for a misconfiguration that never resolves.
    assertFalse(manager.isTrinoReachable());
    CatalogConnectorManager.LoadOutcome loadOutcome = manager.getLoadOutcome();
    assertTrue(loadOutcome.getLastError().contains("Authentication failed"));
    assertEquals(1, loadOutcome.getConsecutiveFailures());
  }

  @Test
  public void testErrorMessageFallsBackWhenNoMessageIsPresent() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));
    doThrow(new IllegalStateException())
        .when(fixture.catalogRegister)
        .registerCatalog(any(), any());

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // An exception with no message must not produce a null or empty last_error.
    CatalogRegistrationState state = singleState(manager);
    assertEquals(CatalogRegistrationState.Status.FAILED, state.getStatus());
    assertTrue(state.getLastError().contains("IllegalStateException"));
  }

  @Test
  public void testStateOfAVanishedMetalakeIsPruned() throws Exception {
    LoadFixture fixture = new LoadFixture();
    fixture.withCatalogs(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL));

    // Multi metalake mode, so the used metalakes come from listMetalakes().
    CatalogConnectorManager manager =
        fixture.createManager(ImmutableMap.of("gravitino.use-single-metalake", "false"));
    manager.loadMetalakeSync();
    assertEquals(1, manager.getCatalogRegistrationStates().size());

    // The metalake is deleted in Gravitino: its catalog rows must not linger as REGISTERED.
    Mockito.doReturn(new GravitinoMetalake[0]).when(fixture.client).listMetalakes();
    manager.loadMetalakeSync();

    assertTrue(manager.getCatalogRegistrationStates().isEmpty());
    assertTrue(manager.getMetalakeErrors().isEmpty());
  }

  @Test
  public void testRefreshIcebergRestUriCachesDiscoveredUri() throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);
    when(catalogRegister.isTrinoReachable()).thenReturn(true);
    when(client.loadMetalake("test")).thenReturn(mock(GravitinoMetalake.class));
    when(client.icebergRestServiceUri("test"))
        .thenReturn(Optional.of("http://irc-host:9001/iceberg"));

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true"));
    manager.config(config, client);

    manager.loadMetalakeSync();

    assertEquals("http://irc-host:9001/iceberg", config.getDiscoveredIcebergRestUri("test"));
  }

  @Test
  public void testRefreshIcebergRestUriSwallowsFailureAndKeepsCatalogLoadingGoing()
      throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);
    when(catalogRegister.isTrinoReachable()).thenReturn(true);
    when(client.loadMetalake("test")).thenReturn(mock(GravitinoMetalake.class));
    when(client.icebergRestServiceUri("test"))
        .thenThrow(new RESTException("simulated: endpoint not found on an older server"));

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true"));
    manager.config(config, client);

    // A discovery failure must not abort the metalake load (which loads catalogs), and must
    // leave the discovered URI at its previous value rather than throwing out of loadMetalake.
    assertDoesNotThrow(manager::loadMetalakeSync);
    assertEquals("", config.getDiscoveredIcebergRestUri("test"));
  }

  @Test
  public void testConfigRejectsInvalidIcebergRestRoutingEnabledAtStartup() throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true",
                "gravitino.iceberg.rest-routing-enabled", "yes"));

    assertThrows(TrinoException.class, () -> manager.config(config, client));
  }

  @Test
  public void testIcebergRestRoutingDisabledSkipsDiscovery() throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);
    when(catalogRegister.isTrinoReachable()).thenReturn(true);
    when(client.loadMetalake("test")).thenReturn(mock(GravitinoMetalake.class));

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true",
                "gravitino.iceberg.rest-routing-enabled", "false"));
    manager.config(config, client);

    manager.loadMetalakeSync();

    verify(client, never()).icebergRestServiceUri("test");
  }

  @Test
  public void testConfiguredIcebergRestUriSkipsDiscovery() throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);
    when(catalogRegister.isTrinoReachable()).thenReturn(true);
    when(client.loadMetalake("test")).thenReturn(mock(GravitinoMetalake.class));

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true",
                "gravitino.iceberg.rest-uri", "http://irc-host:9001/iceberg"));
    manager.config(config, client);

    manager.loadMetalakeSync();

    verify(client, never()).icebergRestServiceUri("test");
  }

  @Test
  public void testIcebergRestDiscoveryRetriesAndRecovers() throws Exception {
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    CatalogRegister catalogRegister = mock(CatalogRegister.class);
    when(catalogRegister.isTrinoReachable()).thenReturn(true);
    when(client.loadMetalake("test")).thenReturn(mock(GravitinoMetalake.class));
    when(client.icebergRestServiceUri("test"))
        .thenThrow(new RESTException("simulated discovery failure"))
        .thenReturn(Optional.of("http://irc-host:9001/iceberg"));

    CatalogConnectorManager manager =
        new CatalogConnectorManager(catalogRegister, createCatalogConnectorFactory(), null);
    GravitinoConfig config =
        new GravitinoConfig(
            ImmutableMap.of(
                "gravitino.uri", "http://127.0.0.1:8090",
                "gravitino.metalake", "test",
                "gravitino.use-single-metalake", "true"));
    manager.config(config, client);

    manager.loadMetalakeSync();
    manager.loadMetalakeSync();

    verify(client, times(2)).icebergRestServiceUri("test");
    assertEquals("http://irc-host:9001/iceberg", config.getDiscoveredIcebergRestUri("test"));
  }

  @Test
  public void testRegistrationCarriesNoSecrets() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of("visible", "v1", "shared", "from-props"));
    when(catalog.supportsSecrets().getSecrets())
        .thenReturn(Map.of("custom-token", "hunter2", "shared", "from-secret"));
    fixture.withCatalogs(catalog);

    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());
    manager.loadMetalakeSync();

    // The registered definition is what the CREATE CATALOG statement carries and what Trino
    // persists as a catalog properties file, so no secret may be in it.
    ArgumentCaptor<GravitinoCatalog> registered = ArgumentCaptor.forClass(GravitinoCatalog.class);
    verify(fixture.catalogRegister).registerCatalog(eq("memory"), registered.capture());
    Map<String, String> properties = registered.getValue().getProperties();
    assertEquals("v1", properties.get("visible"));
    assertEquals("from-props", properties.get("shared"));
    assertFalse(properties.containsKey("custom-token"));
    assertFalse(properties.toString().contains("hunter2"));
  }

  @Test
  public void testConnectorContextResolvesSecrets() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of("visible", "v1", "shared", "from-props"));
    when(catalog.supportsSecrets().getSecrets())
        .thenReturn(Map.of("custom-token", "hunter2", "shared", "from-secret"));
    when(catalog.supportsCredentials().getCredentials())
        .thenReturn(new Credential[] {new JdbcCredential("u", "jdbc-secret")});
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    // What Trino hands back to the node when it loads the catalog that was registered without
    // secrets.
    manager.createCatalogConnectorContext(
        "memory",
        createConnectorConfig(
            GravitinoCatalog.toJson(
                new GravitinoCatalog(
                    "test",
                    "memory",
                    "memory",
                    Map.of("visible", "v1", "shared", "from-props"),
                    0L))),
        mockContext());

    // The node resolves them against the server, and a secret wins over a visible property of
    // the same name the way the merge at registration time used to.
    ArgumentCaptor<GravitinoCatalog> built = ArgumentCaptor.forClass(GravitinoCatalog.class);
    verify(fixture.catalogFactory).createCatalogConnectorContextBuilder(built.capture());
    Map<String, String> properties = built.getValue().getProperties();
    assertEquals("v1", properties.get("visible"));
    assertEquals("hunter2", properties.get("custom-token"));
    assertEquals("from-secret", properties.get("shared"));
    assertEquals("jdbc-secret", properties.get("jdbc-password"));
    assertEquals("u", properties.get("jdbc-user"));
  }

  @Test
  public void testConnectorContextFailsFastOnSecretsRestException() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of("visible", "v1"));
    when(catalog.supportsSecrets().getSecrets())
        .thenThrow(new RESTException("simulated: /secrets unavailable"));
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    TrinoException error =
        assertThrows(
            TrinoException.class,
            () ->
                manager.createCatalogConnectorContext(
                    "memory",
                    createConnectorConfig(
                        GravitinoCatalog.toJson(
                            new GravitinoCatalog(
                                "test", "memory", "memory", Map.of("visible", "v1"), 0L))),
                    mockContext()));
    assertTrue(error.getMessage().contains("Failed to resolve the secrets"));
  }

  @Test
  public void testConnectorContextToleratesMissingCredentialsEndpoint() throws Exception {
    LoadFixture fixture = new LoadFixture();
    Catalog catalog = mockCatalog("memory", "memory", Catalog.Type.RELATIONAL);
    when(catalog.properties()).thenReturn(Map.of("visible", "v1"));
    when(catalog.supportsSecrets().getSecrets()).thenReturn(Map.of());
    when(catalog.supportsCredentials().getCredentials())
        .thenThrow(new RESTException("simulated: older server lacks /credentials"));
    fixture.withCatalogs(catalog);
    CatalogConnectorManager manager = fixture.createManager(ImmutableMap.of());

    assertDoesNotThrow(
        () ->
            manager.createCatalogConnectorContext(
                "memory",
                createConnectorConfig(
                    GravitinoCatalog.toJson(
                        new GravitinoCatalog(
                            "test", "memory", "memory", Map.of("visible", "v1"), 0L))),
                mockContext()));

    ArgumentCaptor<GravitinoCatalog> built = ArgumentCaptor.forClass(GravitinoCatalog.class);
    verify(fixture.catalogFactory).createCatalogConnectorContextBuilder(built.capture());
    assertEquals("v1", built.getValue().getProperties().get("visible"));
  }

  @Test
  public void testVisiblePropsHandlesNullProperties() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.properties()).thenReturn(null);

    assertTrue(CatalogConnectorManager.visibleProps(catalog).isEmpty());
  }

  private CatalogConnectorManager createManager(ImmutableMap<String, String> configMap)
      throws Exception {
    return createManager(createCatalogConnectorFactory(), configMap);
  }

  private CatalogConnectorManager createManager(
      CatalogConnectorFactory catalogFactory, ImmutableMap<String, String> configMap) {
    CatalogRegister catalogRegister = mock(CatalogRegister.class);

    boolean singleMetalakeMode = !new GravitinoConfig(configMap).catalogNameWithMetalake();
    CatalogConnectorManager manager =
        new CatalogConnectorManager(
            catalogRegister,
            catalogFactory,
            singleMetalakeMode
                ? null
                : (metalake, catalog) -> String.format("\"%s.%s\"", metalake, catalog));
    // Building a connector resolves the catalog's secrets against the server, so the client has
    // to answer for the metalake it is asked about.
    GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    Mockito.doReturn(metalake).when(client).loadMetalake(any());
    Mockito.doReturn(mockCatalog("memory", "memory", Catalog.Type.RELATIONAL))
        .when(metalake)
        .loadCatalog(any());
    manager.config(new GravitinoConfig(configMap), client);
    return manager;
  }

  private CatalogConnectorFactory createCatalogConnectorFactory() throws Exception {
    CatalogConnectorFactory catalogFactory = mock(CatalogConnectorFactory.class);
    CatalogConnectorContext.Builder builder = mock(CatalogConnectorContext.Builder.class);
    when(catalogFactory.createCatalogConnectorContextBuilder(any())).thenReturn(builder);
    when(builder.withMetalake(any())).thenReturn(builder);
    when(builder.withContext(any())).thenReturn(builder);
    when(builder.build()).thenReturn(mock(CatalogConnectorContext.class));
    return catalogFactory;
  }

  private static GravitinoConfig createConnectorConfig(String catalogConfigJson) {
    return new GravitinoConfig(
        ImmutableMap.of(
            "gravitino.uri",
            "http://127.0.0.1:8090",
            "gravitino.metalake",
            "test",
            GravitinoConfig.GRAVITINO_DYNAMIC_CONNECTOR,
            "true",
            GravitinoConfig.GRAVITINO_DYNAMIC_CONNECTOR_CATALOG_CONFIG,
            catalogConfigJson));
  }

  private static String catalogConfigJson(String metalake, String name) throws Exception {
    GravitinoCatalog catalog =
        new GravitinoCatalog(metalake, "memory", name, ImmutableMap.of(), 0L);
    return GravitinoCatalog.toJson(catalog);
  }

  private static ConnectorContext mockContext() {
    return mock(ConnectorContext.class);
  }

  private static CatalogRegistrationState singleState(CatalogConnectorManager manager) {
    List<CatalogRegistrationState> states = manager.getCatalogRegistrationStates();
    assertEquals(1, states.size());
    return states.get(0);
  }

  private static Catalog mockCatalog(String name, String provider, Catalog.Type type) {
    Catalog catalog = mock(Catalog.class);
    when(catalog.name()).thenReturn(name);
    when(catalog.provider()).thenReturn(provider);
    when(catalog.type()).thenReturn(type);
    when(catalog.properties()).thenReturn(ImmutableMap.of());
    SupportsSecrets supportsSecrets = mock(SupportsSecrets.class);
    when(supportsSecrets.getSecrets()).thenReturn(Map.of());
    when(catalog.supportsSecrets()).thenReturn(supportsSecrets);
    SupportsCredentials supportsCredentials = mock(SupportsCredentials.class);
    when(supportsCredentials.getCredentials()).thenReturn(new Credential[0]);
    when(catalog.supportsCredentials()).thenReturn(supportsCredentials);
    Audit audit = mock(Audit.class);
    when(audit.createTime()).thenReturn(Instant.now());
    when(audit.lastModifiedTime()).thenReturn(null);
    when(catalog.auditInfo()).thenReturn(audit);
    return catalog;
  }

  /** Wires up a manager whose load loop can be driven with {@code loadMetalakeSync()}. */
  private static class LoadFixture {
    private final CatalogRegister catalogRegister = mock(CatalogRegister.class);
    private final GravitinoAdminClient client = mock(GravitinoAdminClient.class);
    private final GravitinoMetalake metalake = mock(GravitinoMetalake.class);
    private final CatalogConnectorFactory catalogFactory = mock(CatalogConnectorFactory.class);
    private boolean metalakeConfigured = true;
    private GravitinoAdminClient userClient;

    LoadFixture() throws Exception {
      when(catalogRegister.isTrinoReachable()).thenReturn(true);
      when(metalake.name()).thenReturn("test");
      when(client.loadMetalake(any())).thenReturn(metalake);
      Mockito.doReturn(new GravitinoMetalake[] {metalake}).when(client).listMetalakes();
      when(catalogFactory.getSupportedCatalogProviders()).thenReturn(ImmutableSet.of("memory"));
      CatalogConnectorContext.Builder builder = mock(CatalogConnectorContext.Builder.class);
      when(catalogFactory.createCatalogConnectorContextBuilder(any())).thenReturn(builder);
      when(builder.withMetalake(any())).thenReturn(builder);
      when(builder.withContext(any())).thenReturn(builder);
      when(builder.build()).thenReturn(mock(CatalogConnectorContext.class));
    }

    LoadFixture withoutMetalake() {
      metalakeConfigured = false;
      return this;
    }

    void withCatalogs(Catalog... catalogs) {
      String[] names = new String[catalogs.length];
      for (int i = 0; i < catalogs.length; i++) {
        names[i] = catalogs[i].name();
        Mockito.doReturn(catalogs[i]).when(metalake).loadCatalog(names[i]);
      }
      Mockito.doReturn(catalogs).when(metalake).listCatalogsInfo();
    }

    CatalogConnectorManager createManager(Map<String, String> extraConfig) {
      return createManager(extraConfig, (metalakeName, catalog) -> catalog);
    }

    CatalogConnectorManager createManager(
        Map<String, String> extraConfig,
        CatalogConnectorManager.TrinoCatalogNameHandler nameHandler) {
      CatalogConnectorManager manager =
          new CatalogConnectorManager(catalogRegister, catalogFactory, nameHandler) {
            @Override
            protected GravitinoAdminClient createUserClient(ConnectorIdentity identity) {
              return userClient == null ? super.createUserClient(identity) : userClient;
            }
          };
      manager.config(config(extraConfig), client);
      return manager;
    }

    /** The manager configuration this fixture builds, so a test can re-apply a changed one. */
    GravitinoConfig config(Map<String, String> extraConfig) {
      Map<String, String> defaults = new HashMap<>();
      defaults.put("gravitino.uri", "http://127.0.0.1:8090");
      if (metalakeConfigured) {
        defaults.put("gravitino.metalake", "test");
      }
      defaults.put("gravitino.use-single-metalake", "true");
      defaults.putAll(extraConfig);
      return new GravitinoConfig(ImmutableMap.copyOf(defaults));
    }

    /** A second metalake the mock client lists after the fixture's own. */
    GravitinoMetalake withSecondMetalake(String name, Catalog... catalogs) {
      GravitinoMetalake second = mock(GravitinoMetalake.class);
      when(second.name()).thenReturn(name);
      String[] names = new String[catalogs.length];
      for (int i = 0; i < catalogs.length; i++) {
        names[i] = catalogs[i].name();
        Mockito.doReturn(catalogs[i]).when(second).loadCatalog(names[i]);
      }
      Mockito.doReturn(catalogs).when(second).listCatalogsInfo();
      Mockito.doReturn(second).when(client).loadMetalake(name);
      Mockito.doReturn(new GravitinoMetalake[] {metalake, second}).when(client).listMetalakes();
      return second;
    }
  }
}
