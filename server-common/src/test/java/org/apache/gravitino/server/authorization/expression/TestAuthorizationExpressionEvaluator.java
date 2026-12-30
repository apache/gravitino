/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.gravitino.server.authorization.expression;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import ognl.OgnlException;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.exceptions.IllegalMetadataObjectException;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.MockGravitinoAuthorizer;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

/** Test for {@link AuthorizationExpressionEvaluator} */
public class TestAuthorizationExpressionEvaluator {

  @BeforeEach
  public void clearCache() {
    AuthorizationExpressionEvaluator.clearParsedExpressionCache();
  }

  @Test
  public void testEvaluator() {
    String expression =
        "CATALOG::USE_CATALOG && SCHEMA::USE_SCHEMA && (TABLE::SELECT_TABLE || TABLE::MODIFY_TABLE)";
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());
      AuthorizationExpressionEvaluator authorizationExpressionEvaluator =
          new AuthorizationExpressionEvaluator(expression);

      Map<Entity.EntityType, NameIdentifier> metadataNames = new HashMap<>();
      metadataNames.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("testMetalake"));
      metadataNames.put(
          Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog("testMetalake", "testCatalog"));
      metadataNames.put(
          Entity.EntityType.SCHEMA,
          NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "testSchema"));
      metadataNames.put(
          Entity.EntityType.TABLE,
          NameIdentifierUtil.ofTable(
              "testMetalake", "testCatalog", "testSchema", "testTableHasNotPermission"));
      Assertions.assertFalse(
          authorizationExpressionEvaluator.evaluate(
              metadataNames, new AuthorizationRequestContext()));
      metadataNames.put(
          Entity.EntityType.TABLE,
          NameIdentifierUtil.ofTable("testMetalake", "testCatalog", "testSchema", "testTable"));
      Assertions.assertTrue(
          authorizationExpressionEvaluator.evaluate(
              metadataNames, new AuthorizationRequestContext()));
    }
  }

  /**
   * Verifies that blank names are classified as invalid metadata before the authorizer is called.
   *
   * @param catalogName the whitespace-only catalog name
   */
  @ParameterizedTest
  @ValueSource(strings = {" ", "\t", "\n", " \t\n"})
  public void testBlankCatalogNameIsInvalidMetadata(String catalogName) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    AuthorizationExpressionEvaluator evaluator =
        new AuthorizationExpressionEvaluator("CATALOG::USE_CATALOG", authorizer);
    Map<Entity.EntityType, NameIdentifier> names =
        Map.of(Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog("metalake", catalogName));

    IllegalMetadataObjectException error =
        Assertions.assertThrows(
            IllegalMetadataObjectException.class,
            () ->
                evaluator.evaluate(
                    names,
                    new AuthorizationRequestContext(),
                    new UserPrincipal("tester"),
                    Optional.empty()));

    Assertions.assertEquals("Metadata object full name cannot be blank", error.getMessage());
    Assertions.assertInstanceOf(IllegalArgumentException.class, error.getCause());
    verifyNoInteractions(authorizer);
  }

  /** Verifies that existing identifier-validation errors retain their exception type. */
  @Test
  public void testDottedCatalogNameRetainsIdentifierError() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    AuthorizationExpressionEvaluator evaluator =
        new AuthorizationExpressionEvaluator("CATALOG::USE_CATALOG", authorizer);
    Map<Entity.EntityType, NameIdentifier> names =
        Map.of(Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog("metalake", "sales.2024"));

    Assertions.assertThrows(
        IllegalNameIdentifierException.class,
        () ->
            evaluator.evaluate(
                names,
                new AuthorizationRequestContext(),
                new UserPrincipal("tester"),
                Optional.empty()));
    verifyNoInteractions(authorizer);
  }

  @Test
  public void testEvaluatorWithOwner() {
    String expression = "METALAKE::OWNER || CATALOG::CREATE_CATALOG";
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      AuthorizationExpressionEvaluator authorizationExpressionEvaluator =
          new AuthorizationExpressionEvaluator(expression);
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));

      Map<Entity.EntityType, NameIdentifier> metadataNames = new HashMap<>();
      metadataNames.put(
          Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("metalakeWithOutOwner"));
      metadataNames.put(
          Entity.EntityType.CATALOG,
          NameIdentifierUtil.ofCatalog("metalakeWithOwner", "testCatalog"));
      Assertions.assertFalse(
          authorizationExpressionEvaluator.evaluate(
              metadataNames, new AuthorizationRequestContext()));
      metadataNames.put(
          Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("metalakeWithOwner"));
      Assertions.assertTrue(
          authorizationExpressionEvaluator.evaluate(
              metadataNames, new AuthorizationRequestContext()));
    }
  }

  @Test
  public void testParsedExpressionTreeIsReused() {
    String expression = "CATALOG::USE_CATALOG && SCHEMA::USE_SCHEMA";
    try (MockedStatic<GravitinoAuthorizerProvider> mockStatic =
        mockStatic(GravitinoAuthorizerProvider.class)) {
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      AuthorizationExpressionEvaluator first = new AuthorizationExpressionEvaluator(expression);
      AuthorizationExpressionEvaluator second = new AuthorizationExpressionEvaluator(expression);
      Assertions.assertSame(
          first.getOgnlAuthorizationExpressionTree(),
          second.getOgnlAuthorizationExpressionTree(),
          "The same expression should reuse one cached parsed AST");

      AuthorizationExpressionEvaluator other =
          new AuthorizationExpressionEvaluator("CATALOG::USE_CATALOG");
      Assertions.assertNotSame(
          first.getOgnlAuthorizationExpressionTree(),
          other.getOgnlAuthorizationExpressionTree(),
          "Different expressions should not share a parsed AST");
    }
  }

  @Test
  public void testConcurrentEvaluationOnSharedTree() throws Exception {
    String expression =
        "CATALOG::USE_CATALOG && SCHEMA::USE_SCHEMA && (TABLE::SELECT_TABLE || TABLE::MODIFY_TABLE)";
    // No static mocks here: the evaluate overload takes an explicit principal and the constructor
    // an
    // explicit authorizer, so worker threads never depend on thread-confined Mockito static mocks.
    UserPrincipal principal = new UserPrincipal("tester");
    AuthorizationExpressionEvaluator evaluator =
        new AuthorizationExpressionEvaluator(expression, new MockGravitinoAuthorizer());

    int threads = 16;
    int iterations = 200;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch startGate = new CountDownLatch(1);
    AtomicInteger failures = new AtomicInteger();
    AtomicReference<Throwable> firstError = new AtomicReference<>();
    Future<?>[] results = new Future<?>[threads];
    for (int t = 0; t < threads; t++) {
      boolean expectAuthorized = t % 2 == 0;
      results[t] =
          pool.submit(
              () -> {
                try {
                  startGate.await();
                  for (int i = 0; i < iterations; i++) {
                    boolean actual =
                        evaluator.evaluate(
                            metadataNames(expectAuthorized),
                            new AuthorizationRequestContext(),
                            principal,
                            Optional.empty());
                    if (actual != expectAuthorized) {
                      failures.incrementAndGet();
                    }
                  }
                } catch (Throwable e) {
                  failures.incrementAndGet();
                  firstError.compareAndSet(null, e);
                }
              });
    }
    startGate.countDown();
    for (Future<?> result : results) {
      result.get(30, TimeUnit.SECONDS);
    }
    pool.shutdownNow();
    Assertions.assertEquals(
        0,
        failures.get(),
        "Concurrent evaluation on a shared AST produced wrong or failed results; first error: "
            + firstError.get());
  }

  @Test
  public void testConstructorFailsFastOnInvalidExpression() {
    try (MockedStatic<AuthorizationExpressionConverter> converterMocked =
        mockStatic(AuthorizationExpressionConverter.class)) {
      converterMocked
          .when(() -> AuthorizationExpressionConverter.convertToOgnlExpression("BAD"))
          .thenReturn("a b c ((");
      RuntimeException e =
          Assertions.assertThrows(
              RuntimeException.class,
              () -> new AuthorizationExpressionEvaluator("BAD", new MockGravitinoAuthorizer()));
      Assertions.assertInstanceOf(OgnlException.class, e.getCause());
    }
  }

  @Test
  public void testProbeSchemaExpressionAllowsCreateAndHonorsDeny() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    Set<Privilege.Name> allowed = Set.of(Privilege.Name.USE_CATALOG, Privilege.Name.CREATE_SCHEMA);
    Set<Privilege.Name> denied = new HashSet<>();
    when(authorizer.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(invocation -> allowed.contains(invocation.getArgument(3)));
    when(authorizer.deny(any(), any(), any(), any(), any()))
        .thenAnswer(invocation -> denied.contains(invocation.getArgument(3)));
    when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(false);
    UserPrincipal principal = new UserPrincipal("tester");
    Map<Entity.EntityType, NameIdentifier> metadataNames = metadataNames(false);

    Assertions.assertTrue(
        evaluate(
            AuthorizationExpressionConstants.PROBE_SCHEMA_AUTHORIZATION_EXPRESSION,
            authorizer,
            principal,
            metadataNames));
    Assertions.assertFalse(
        evaluate(
            AuthorizationExpressionConstants.LOAD_SCHEMA_AUTHORIZATION_EXPRESSION,
            authorizer,
            principal,
            metadataNames),
        "CREATE_SCHEMA must permit only the existence probe, not loading schema metadata");

    denied.add(Privilege.Name.CREATE_SCHEMA);
    Assertions.assertFalse(
        evaluate(
            AuthorizationExpressionConstants.PROBE_SCHEMA_AUTHORIZATION_EXPRESSION,
            authorizer,
            principal,
            metadataNames),
        "A CREATE_SCHEMA deny must override the corresponding allow");

    denied.clear();
    denied.add(Privilege.Name.USE_CATALOG);
    Assertions.assertFalse(
        evaluate(
            AuthorizationExpressionConstants.PROBE_SCHEMA_AUTHORIZATION_EXPRESSION,
            authorizer,
            principal,
            metadataNames),
        "A USE_CATALOG deny on the required parent path must reject the probe");
  }

  @Test
  public void testLoadBuiltInJobTemplateRequiresOnlyMetalakeUser() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    AtomicReference<Boolean> metalakeUser = new AtomicReference<>(true);
    when(authorizer.isMetalakeUser(any(), any())).thenAnswer(invocation -> metalakeUser.get());
    UserPrincipal principal = new UserPrincipal("tester");
    String expression = AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION;

    Assertions.assertTrue(
        evaluate(expression, authorizer, principal, jobTemplateNames("builtin-sparkpi")),
        "A metalake user must be able to load a built-in job template");
    Assertions.assertFalse(
        evaluate(expression, authorizer, principal, jobTemplateNames("custom-template")),
        "A custom job template still requires ownership or USE_JOB_TEMPLATE");

    metalakeUser.set(false);
    Assertions.assertFalse(
        evaluate(expression, authorizer, principal, jobTemplateNames("builtin-sparkpi")),
        "A user outside the metalake must not load a built-in job template");
  }

  @Test
  public void testLoadBuiltInJobTemplateHonorsDeny() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    Set<MetadataObject.Type> deniedOn = new HashSet<>();
    AtomicReference<Boolean> metalakeOwner = new AtomicReference<>(false);
    when(authorizer.isMetalakeUser(any(), any())).thenReturn(true);
    when(authorizer.deny(any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return invocation.getArgument(3) == Privilege.Name.USE_JOB_TEMPLATE
                  && deniedOn.contains(object.type());
            });
    when(authorizer.isOwner(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              MetadataObject object = invocation.getArgument(2);
              return object.type() == MetadataObject.Type.METALAKE && metalakeOwner.get();
            });
    UserPrincipal principal = new UserPrincipal("tester");
    String expression = AuthorizationExpressionConstants.LOAD_JOB_TEMPLATE_AUTHORIZATION_EXPRESSION;
    Map<Entity.EntityType, NameIdentifier> builtIn = jobTemplateNames("builtin-sparkpi");

    deniedOn.add(MetadataObject.Type.METALAKE);
    Assertions.assertFalse(
        evaluate(expression, authorizer, principal, builtIn),
        "A metalake-level USE_JOB_TEMPLATE deny must hide built-in job templates");

    deniedOn.clear();
    deniedOn.add(MetadataObject.Type.JOB_TEMPLATE);
    Assertions.assertFalse(
        evaluate(expression, authorizer, principal, builtIn),
        "A template-level USE_JOB_TEMPLATE deny must hide that built-in job template");

    metalakeOwner.set(true);
    Assertions.assertTrue(
        evaluate(expression, authorizer, principal, builtIn),
        "The metalake owner sees built-in job templates regardless of deny");
  }

  @Test
  public void testBuiltInJobTemplateTokenWithoutJobTemplateIsFalse() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.isMetalakeUser(any(), any())).thenReturn(true);
    Map<Entity.EntityType, NameIdentifier> metadataNames = new HashMap<>();
    metadataNames.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("testMetalake"));

    Assertions.assertFalse(
        evaluate(
            AuthorizationExpressionConstants.BUILT_IN_JOB_TEMPLATE + " && METALAKE_USER",
            authorizer,
            new UserPrincipal("tester"),
            metadataNames),
        "The built-in token must be false, not fail, when no job template is in the context");
  }

  private static Map<Entity.EntityType, NameIdentifier> jobTemplateNames(String jobTemplate) {
    Map<Entity.EntityType, NameIdentifier> metadataNames = new HashMap<>();
    metadataNames.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("testMetalake"));
    metadataNames.put(
        Entity.EntityType.JOB_TEMPLATE,
        NameIdentifierUtil.ofJobTemplate("testMetalake", jobTemplate));
    return metadataNames;
  }

  private static boolean evaluate(
      String expression,
      GravitinoAuthorizer authorizer,
      UserPrincipal principal,
      Map<Entity.EntityType, NameIdentifier> metadataNames) {
    return new AuthorizationExpressionEvaluator(expression, authorizer)
        .evaluate(metadataNames, new AuthorizationRequestContext(), principal, Optional.empty());
  }

  private static Map<Entity.EntityType, NameIdentifier> metadataNames(boolean authorized) {
    Map<Entity.EntityType, NameIdentifier> metadataNames = new HashMap<>();
    metadataNames.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake("testMetalake"));
    metadataNames.put(
        Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog("testMetalake", "testCatalog"));
    metadataNames.put(
        Entity.EntityType.SCHEMA,
        NameIdentifierUtil.ofSchema("testMetalake", "testCatalog", "testSchema"));
    metadataNames.put(
        Entity.EntityType.TABLE,
        NameIdentifierUtil.ofTable(
            "testMetalake",
            "testCatalog",
            "testSchema",
            authorized ? "testTable" : "testTableHasNotPermission"));
    return metadataNames;
  }
}
