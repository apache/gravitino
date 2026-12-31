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

package org.apache.gravitino.server.web.filter;

import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.CAN_ACCESS_METADATA_AND_TAG;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION;
import static org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants.TEST_CATALOG_CONNECTION_WITH_CHANGES_AUTHORIZATION_EXPRESSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.security.Principal;
import java.security.PrivilegedExceptionAction;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.ActiveRoles;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.SemanticModelDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.credential.CatalogCredentialContext;
import org.apache.gravitino.credential.CatalogCredentialManager;
import org.apache.gravitino.credential.JdbcCredential;
import org.apache.gravitino.credential.JdbcCredentialProvider;
import org.apache.gravitino.credential.SupportsDynamicCredential;
import org.apache.gravitino.dto.requests.CatalogUpdateRequest;
import org.apache.gravitino.dto.requests.CatalogUpdatesRequest;
import org.apache.gravitino.dto.requests.JobRunRequest;
import org.apache.gravitino.dto.requests.OwnerSetRequest;
import org.apache.gravitino.dto.requests.PolicyTagAddRequest;
import org.apache.gravitino.dto.requests.PolicyUpdatesRequest;
import org.apache.gravitino.dto.requests.PrivilegeGrantRequest;
import org.apache.gravitino.dto.requests.PrivilegeRevokeRequest;
import org.apache.gravitino.dto.requests.SchemaCreateRequest;
import org.apache.gravitino.dto.requests.SemanticModelCreateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdatesRequest;
import org.apache.gravitino.dto.requests.TagValuesAssociateRequest;
import org.apache.gravitino.dto.requests.TagsAssociateRequest;
import org.apache.gravitino.dto.responses.ErrorConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.lineage.source.rest.LineageOperations;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.server.AuthorizationDenialFailureEvent;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.metalake.MetalakeManager;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.server.authorization.AuthorizationRequestScope;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.annotations.AuthorizationExpression;
import org.apache.gravitino.server.authorization.annotations.AuthorizationFullName;
import org.apache.gravitino.server.authorization.annotations.AuthorizationMetadata;
import org.apache.gravitino.server.authorization.annotations.AuthorizationObjectType;
import org.apache.gravitino.server.authorization.annotations.AuthorizationRequest;
import org.apache.gravitino.server.web.ServerHealth;
import org.apache.gravitino.server.web.Utils;
import org.apache.gravitino.server.web.filter.authorization.AuthorizationExecutor;
import org.apache.gravitino.server.web.filter.authorization.AuthorizeExecutorFactory;
import org.apache.gravitino.server.web.rest.ArticleOperations;
import org.apache.gravitino.server.web.rest.CatalogOperations;
import org.apache.gravitino.server.web.rest.DomainMembershipOperations;
import org.apache.gravitino.server.web.rest.DomainOperations;
import org.apache.gravitino.server.web.rest.JobOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectCredentialOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectDomainOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectPolicyOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectSemanticModelOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectTagOperations;
import org.apache.gravitino.server.web.rest.MetadataObjectTermOperations;
import org.apache.gravitino.server.web.rest.OwnerOperations;
import org.apache.gravitino.server.web.rest.PermissionOperations;
import org.apache.gravitino.server.web.rest.PolicyOperations;
import org.apache.gravitino.server.web.rest.SchemaOperations;
import org.apache.gravitino.server.web.rest.SecretsProviderOperations;
import org.apache.gravitino.server.web.rest.SemanticModelMetricOperations;
import org.apache.gravitino.server.web.rest.SemanticModelOperations;
import org.apache.gravitino.server.web.rest.TableOperations;
import org.apache.gravitino.server.web.rest.TagOperations;
import org.apache.gravitino.server.web.rest.TermOperations;
import org.apache.gravitino.server.web.rest.VersionOperations;
import org.apache.gravitino.server.web.rest.ViewOperations;
import org.apache.gravitino.tag.TagDispatcher;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.RequestContext;
import org.apache.gravitino.utils.ThrowableFunction;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.AbstractConfiguration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.glassfish.hk2.api.Descriptor;
import org.glassfish.hk2.utilities.BuilderHelper;
import org.glassfish.jersey.server.ResourceConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;

/** Test for {@link GravitinoInterceptionService}. */
public class TestGravitinoInterceptionService {

  @Test
  void testAnnotatedResourceMethodsAreIntercepted() {
    GravitinoInterceptionService service = new GravitinoInterceptionService();
    Set<Class<?>> resources =
        new ResourceConfig()
            .packages(
                CatalogOperations.class.getPackageName(), LineageOperations.class.getPackageName())
            .getClasses();
    Assertions.assertTrue(resources.contains(CatalogOperations.class));
    Assertions.assertTrue(resources.contains(LineageOperations.class));
    for (Class<?> resource : resources) {
      for (Method method : resource.getMethods()) {
        if (method.isAnnotationPresent(AuthorizationExpression.class)) {
          Assertions.assertTrue(
              service
                  .getDescriptorFilter()
                  .matches(BuilderHelper.createDescriptorFromClass(resource)),
              resource::getName);
          assertEquals(1, service.getMethodInterceptors(method).size(), method::toString);
        }
      }
    }
  }

  @Test
  void testPublicVersionEndpointHasNoAuthorizationInterceptor() throws NoSuchMethodException {
    Method method = VersionOperations.class.getMethod("getVersion");
    Assertions.assertTrue(
        new GravitinoInterceptionService().getMethodInterceptors(method).isEmpty());
  }

  /**
   * Models an existing custom provider that returns stored credentials without a capability marker.
   */
  public static class LegacyStaticCredentialProvider extends JdbcCredentialProvider {
    private static final String CREDENTIAL_TYPE = "legacy-static";

    @Override
    public String credentialType() {
      return CREDENTIAL_TYPE;
    }
  }

  @AfterEach
  public void clearRequestContext() {
    RequestContext.resetOperationFailureFired();
    RequestContext.clear();
  }

  /**
   * Checks that token vending retains the standard catalog metadata authorization gate.
   *
   * @param useCatalog whether the caller can access the catalog
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCredentialsRequireCatalogMetadataAccess(boolean useCatalog) throws Throwable {
    Method method =
        MetadataObjectCredentialOperations.class.getMethod(
            "getCredentials", String.class, String.class, String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(new Object[] {"testMetalake", "catalog", "testCatalog"});
    when(invocation.proceed()).thenReturn(Utils.ok("ok"));

    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation())
        .thenReturn(MetadataObjectCredentialOperations.class.getName());
    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));

    try (Response response =
        invokeWithAuthorizer(
            catalogConnectionAuthorizer(useCatalog, false),
            mock(EventBus.class),
            invocation,
            credentialCatalogManager("custom-session"))) {
      assertEquals(useCatalog ? 200 : 403, response.getStatus());
    }
    if (useCatalog) {
      verify(invocation).proceed();
    } else {
      verify(invocation, never()).proceed();
    }
  }

  /**
   * Catalog {@code getCredentials} interception only requires metadata access. Static vs token
   * filtering is applied inside the REST method (soft filter), not as a secondary 403 gate.
   *
   * @param providers the configured providers
   * @param useSecrets whether the caller may use secrets (ignored at interception)
   * @param includeSecrets whether the caller may receive static credential secrets (ignored here)
   */
  @ParameterizedTest
  @CsvSource({
    "custom-stored,false,false", "custom-stored,false,true",
    "custom-stored,true,false", "custom-stored,true,true",
    "'custom-session,custom-stored',false,false", "'custom-session,custom-stored',false,true",
    "'custom-session,custom-stored',true,false", "'custom-session,custom-stored',true,true",
    "'',false,false", "custom-session,false,false"
  })
  public void testCatalogCredentialInterceptionAllowsMetadataAccess(
      String providers, boolean useSecrets, boolean includeSecrets) throws Throwable {
    MethodInvocation invocation = credentialInvocation("catalog");
    GravitinoAuthorizer authorizer = credentialAuthorizer(useSecrets, includeSecrets);
    when(invocation.proceed()).thenReturn(Utils.ok("ok"));
    try (Response response =
        invokeWithAuthorizer(
            authorizer, mock(EventBus.class), invocation, credentialCatalogManager(providers))) {
      assertEquals(200, response.getStatus());
    }
    verify(invocation).proceed();
  }

  /**
   * Legacy static providers still load through the SPI; interception lets metadata access through
   * so the REST soft filter can omit static credentials without forbidding the call.
   */
  @Test
  public void testLegacyStaticProviderProceedsWithMetadataAccess() throws Throwable {
    Map<String, String> properties =
        Map.of(
            "credential-providers",
            LegacyStaticCredentialProvider.CREDENTIAL_TYPE,
            JdbcCredential.GRAVITINO_JDBC_USER,
            "legacy-user",
            JdbcCredential.GRAVITINO_JDBC_PASSWORD,
            "legacy-password");
    try (CatalogCredentialManager credentials =
        spy(new CatalogCredentialManager("testCatalog", properties))) {
      Assertions.assertInstanceOf(
          LegacyStaticCredentialProvider.class,
          credentials.getCredentialProvider(LegacyStaticCredentialProvider.CREDENTIAL_TYPE).get());
      Assertions.assertFalse(
          credentials.getCredentialProvider(LegacyStaticCredentialProvider.CREDENTIAL_TYPE).get()
              instanceof SupportsDynamicCredential);
      Assertions.assertFalse(credentials.hasOnlyDynamicCredentialProviders());
      MethodInvocation invocation = credentialInvocation("catalog");
      when(invocation.proceed())
          .thenAnswer(
              ignored -> {
                JdbcCredential credential =
                    Assertions.assertInstanceOf(
                        JdbcCredential.class,
                        credentials
                            .getCredential(
                                LegacyStaticCredentialProvider.CREDENTIAL_TYPE,
                                new CatalogCredentialContext("tester"))
                            .get());
                Assertions.assertEquals("legacy-user", credential.jdbcUser());
                Assertions.assertEquals("legacy-password", credential.jdbcPassword());
                return Utils.ok("ok");
              });
      try (Response response =
          invokeWithAuthorizer(
              credentialAuthorizer(false, false),
              mock(EventBus.class),
              invocation,
              credentialCatalogManager(credentials))) {
        assertEquals(200, response.getStatus());
      }
      verify(invocation).proceed();
      verify(credentials).getCredential(any(), any());
    }
  }

  /**
   * Static catalog credentials are not denied at the interception layer without secret privileges.
   */
  @Test
  public void testStaticCredentialsNotDeniedBeforeInvocationWithoutSecretPrivileges()
      throws Throwable {
    MethodInvocation invocation = credentialInvocation("catalog");
    when(invocation.proceed()).thenReturn(Utils.ok("ok"));
    try (Response response =
        invokeWithAuthorizer(
            credentialAuthorizer(false, false),
            mock(EventBus.class),
            invocation,
            credentialCatalogManager("custom-stored"))) {
      assertEquals(200, response.getStatus());
      verify(invocation).proceed();
    }
  }

  /** Checks that metalake ownership remains sufficient for static credentials. */
  @Test
  public void testMetalakeOwnerCanReadStaticCredentials() throws Throwable {
    GravitinoAuthorizer authorizer = credentialAuthorizer(false, false);
    when(authorizer.isOwner(
            any(),
            any(),
            ArgumentMatchers.argThat(object -> object.type() == MetadataObject.Type.METALAKE),
            any()))
        .thenReturn(true);
    CatalogManager manager = credentialCatalogManager("custom-stored");
    MethodInvocation invocation = credentialInvocation("catalog");
    when(invocation.proceed()).thenReturn(Utils.ok("ok"));
    try (Response response =
        invokeWithAuthorizer(authorizer, mock(EventBus.class), invocation, manager)) {
      assertEquals(200, response.getStatus());
    }
    verify(manager, never()).doWithCatalog(any(), any());
  }

  /**
   * Checks that filesets and operation errors retain their existing behavior.
   *
   * @param type the requested metadata object type
   * @param status the operation response status
   */
  @ParameterizedTest
  @CsvSource({"catalog,200", "fileset,200", "catalog,400", "catalog,500"})
  public void testCredentialExecutorPreservesOperationErrors(String type, int status)
      throws Throwable {
    MethodInvocation invocation = credentialInvocation(type);
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            call -> {
              Privilege.Name privilege = call.getArgument(3);
              return privilege != Privilege.Name.USE_SECRETS
                  && privilege != Privilege.Name.INCLUDE_CREDENTIAL_SECRETS;
            });
    try (Response original = Response.status(status).entity("unchanged").build()) {
      when(invocation.proceed()).thenReturn(original);
      try (Response response =
          invokeWithAuthorizer(
              authorizer,
              mock(EventBus.class),
              invocation,
              credentialCatalogManager("custom-session"))) {
        Assertions.assertSame(original, response);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"table", "view"})
  public void testDeniedSourceLookupDoesNotReachDispatcher(String type) throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv env = mock(GravitinoEnv.class);
      EventBus eventBus = mock(EventBus.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.eventBus()).thenReturn(eventBus);

      SemanticModelDispatcher dispatcher = mock(SemanticModelDispatcher.class);
      MetadataObjectSemanticModelOperations operations =
          new MetadataObjectSemanticModelOperations(dispatcher);
      FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
      Method method =
          MetadataObjectSemanticModelOperations.class.getMethod(
              "listSemanticModelDatasets", String.class, String.class, String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(new Object[] {"testMetalake", type, "testCatalog.testSchema.source"});
      when(invocation.proceed())
          .thenAnswer(
              ignored ->
                  operations.listSemanticModelDatasets(
                      "testMetalake", type, "testCatalog.testSchema.source"));

      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(dispatcher, never()).listSemanticModelDatasets(any(), any());
    }
  }

  @Test
  public void testSourceLookupIsRegisteredForInterception() {
    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation())
        .thenReturn(MetadataObjectSemanticModelOperations.class.getName());
    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));
  }

  @Test
  public void testPathMetalakeValidationPrecedesExecutorConstruction() throws Throwable {
    Method method =
        SchemaOperations.class.getMethod(
            "createSchema", String.class, String.class, SchemaCreateRequest.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    SchemaCreateRequest malformedRequest = mock(SchemaCreateRequest.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(new Object[] {"metalake", "catalog", malformedRequest});

    try (MockedStatic<PrincipalUtils> principalUtils = mockStatic(PrincipalUtils.class);
        MockedStatic<AuthorizationUtils> authorizationUtils =
            mockStatic(AuthorizationUtils.class)) {
      principalUtils.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authorizationUtils
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.eq("metalake"),
                      ArgumentMatchers.eq("tester"),
                      any(AuthorizationRequestContext.class)))
          .thenThrow(new ForbiddenException("User tester is not a member"));

      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      verify(malformedRequest, never()).getName();
      verify(invocation, never()).proceed();
    }
  }

  /** Verifies that every domain and glossary endpoint rejects non-members before dispatch. */
  @Test
  public void testDomainAndTermEndpointsValidateMetalakeMembershipBeforeDispatch()
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<AuthorizationUtils> authorization = mockStatic(AuthorizationUtils.class)) {
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authorization
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.eq("metalake"),
                      ArgumentMatchers.eq("tester"),
                      any(AuthorizationRequestContext.class)))
          .thenThrow(new ForbiddenException("Not a member"));
      GravitinoInterceptionService service = new GravitinoInterceptionService();
      for (Class<?> resource :
          Arrays.asList(
              DomainOperations.class,
              TermOperations.class,
              MetadataObjectTermOperations.class,
              ArticleOperations.class,
              DomainMembershipOperations.class,
              MetadataObjectDomainOperations.class)) {
        Descriptor descriptor = mock(Descriptor.class);
        when(descriptor.getImplementation()).thenReturn(resource.getName());
        Assertions.assertTrue(service.getDescriptorFilter().matches(descriptor));
        for (Method method : resource.getDeclaredMethods()) {
          if (method.getReturnType() != Response.class
              || !Modifier.isPublic(method.getModifiers())) {
            continue;
          }
          Assertions.assertNotNull(method.getAnnotation(AuthorizationExpression.class));
          Object[] args = new Object[method.getParameterCount()];
          for (int index = 0; index < args.length; index++) {
            AuthorizationMetadata metadata =
                method.getParameters()[index].getAnnotation(AuthorizationMetadata.class);
            if (metadata != null && metadata.type() == Entity.EntityType.METALAKE) {
              args[index] = "metalake";
            }
          }
          MethodInvocation invocation = mock(MethodInvocation.class);
          when(invocation.getMethod()).thenReturn(method);
          when(invocation.getArguments()).thenReturn(args);
          Response response =
              (Response) service.getMethodInterceptors(method).get(0).invoke(invocation);
          assertEquals(403, response.getStatus());
          verify(invocation, never()).proceed();
        }
      }
    }
  }

  @Test
  public void testSemanticModelOperationsIsRegisteredForInterception() {
    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation()).thenReturn(SemanticModelOperations.class.getName());
    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));
  }

  @Test
  public void testMetricOperationsIsRegisteredForInterception() {
    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation()).thenReturn(SemanticModelMetricOperations.class.getName());
    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));
  }

  @Test
  public void testSemanticModelEndpointAuthorization() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtils = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtils = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> environments = mockStatic(GravitinoEnv.class)) {
      principalUtils
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtils.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
      GravitinoEnv env = mock(GravitinoEnv.class);
      environments.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.eventBus()).thenReturn(mock(EventBus.class));
      Method create =
          SemanticModelOperations.class.getMethod(
              "createSemanticModel",
              String.class,
              String.class,
              String.class,
              SemanticModelCreateRequest.class);
      Method load =
          SemanticModelOperations.class.getMethod(
              "loadSemanticModel", String.class, String.class, String.class, String.class);
      Method list =
          SemanticModelOperations.class.getMethod(
              "listSemanticModels", String.class, String.class, String.class);
      Method alter =
          SemanticModelOperations.class.getMethod(
              "alterSemanticModel",
              String.class,
              String.class,
              String.class,
              String.class,
              SemanticModelUpdatesRequest.class);
      Method drop =
          SemanticModelOperations.class.getMethod(
              "dropSemanticModel", String.class, String.class, String.class, String.class);
      Method importOssie =
          SemanticModelOperations.class.getMethod(
              "importOssieDocument",
              String.class,
              String.class,
              String.class,
              String.class,
              HttpHeaders.class);
      Method exportOssie =
          SemanticModelOperations.class.getMethod(
              "exportOssieDocument",
              String.class,
              String.class,
              String.class,
              String.class,
              String.class);
      Method metrics =
          SemanticModelMetricOperations.class.getMethod(
              "listMetrics", String.class, String.class, String.class, boolean.class);
      int metricMode = 0;
      for (Method method :
          List.of(create, load, list, alter, drop, importOssie, exportOssie, metrics, metrics)) {
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        Object[] args;
        if (method.equals(metrics)) {
          args = new Object[] {"metalake", "catalog", "schema", metricMode++ == 1};
        } else if (method.equals(list)) {
          args = new Object[] {"metalake", "catalog", "schema"};
        } else if (method.equals(importOssie)) {
          args =
              new Object[] {"metalake", "catalog", "schema", "document", mock(HttpHeaders.class)};
        } else if (method.equals(exportOssie)) {
          args = new Object[] {"metalake", "catalog", "schema", "sales", "yaml"};
        } else if (method.equals(alter)) {
          args =
              new Object[] {
                "metalake", "catalog", "schema", "sales", mock(SemanticModelUpdatesRequest.class)
              };
        } else {
          args =
              new Object[] {
                "metalake",
                "catalog",
                "schema",
                method.equals(create) ? mock(SemanticModelCreateRequest.class) : "sales"
              };
        }
        when(invocation.getArguments()).thenReturn(args);
        MethodInterceptor interceptor =
            new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
        Response denied = (Response) interceptor.invoke(invocation);
        assertEquals(403, denied.getStatus());
        verify(invocation, never()).proceed();
        when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
        when(invocation.proceed()).thenReturn(Response.ok().build());
        Response allowed = (Response) interceptor.invoke(invocation);
        assertEquals(200, allowed.getStatus());
        verify(invocation).proceed();
        when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(false);
      }
    }
  }

  @Test
  public void testViewOperationsIsRegisteredForInterception() {
    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation()).thenReturn(ViewOperations.class.getName());

    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));
  }

  @Test
  public void testSecretsProviderOperationsIsRegisteredForInterception() {
    Descriptor descriptor = mock(Descriptor.class);
    when(descriptor.getImplementation()).thenReturn(SecretsProviderOperations.class.getName());

    Assertions.assertTrue(
        new GravitinoInterceptionService().getDescriptorFilter().matches(descriptor));
  }

  @Test
  public void testDeniedListViewsDoesNotReachDispatcher() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv env = mock(GravitinoEnv.class);
      EventBus eventBus = mock(EventBus.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.eventBus()).thenReturn(eventBus);

      ViewDispatcher dispatcher = mock(ViewDispatcher.class);
      ViewOperations operations = new ViewOperations(dispatcher);
      FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
      Method method =
          ViewOperations.class.getMethod("listViews", String.class, String.class, String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(new Object[] {"testMetalake", "testCatalog", "testSchema"});
      when(invocation.proceed())
          .thenAnswer(ignored -> operations.listViews("testMetalake", "testCatalog", "testSchema"));

      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(dispatcher, never()).listViews(any());
    }
  }

  /** The Gravitino list endpoint receives entry state and never leaks it into the next request. */
  @Test
  public void testListTablesReusesEntryContextAndCleansUp() throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authorization = mockStatic(AuthorizationUtils.class)) {
      UserPrincipal principal = new UserPrincipal("tester");
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(principal);
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn(principal.getName());
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
      when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
      AtomicReference<AuthorizationRequestContext> entry = new AtomicReference<>();
      authorization
          .when(() -> AuthorizationUtils.checkCurrentUser(any(), any(), any()))
          .thenAnswer(
              call -> {
                entry.set(call.getArgument(2));
                return null;
              });
      Method method =
          TableOperations.class.getMethod("listTables", String.class, String.class, String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments()).thenReturn(new Object[] {"metalake", "catalog", "schema"});
      when(invocation.proceed())
          .thenAnswer(unused -> AuthorizationRequestScope.getOrCreate("metalake"));
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Object first = interceptor.invoke(invocation);
      Assertions.assertSame(entry.get(), first);
      Assertions.assertNotSame(first, AuthorizationRequestScope.getOrCreate("metalake"));
      Object second = interceptor.invoke(invocation);
      Assertions.assertSame(entry.get(), second);
      Assertions.assertNotSame(first, second);
      doThrow(new IllegalStateException("list failed")).when(invocation).proceed();
      try (Response failure = (Response) interceptor.invoke(invocation)) {
        assertEquals(500, failure.getStatus());
      }
      Assertions.assertNotSame(entry.get(), AuthorizationRequestScope.getOrCreate("metalake"));
    }
  }

  @Test
  public void testMetadataAuthorizationMethodInterceptor() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class);
        MockedStatic<MetalakeManager> metalakeManagerMocked = mockStatic(MetalakeManager.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      // Mock GravitinoEnv and EntityStore
      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      EntityStore mockStore = mock(EntityStore.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.entityStore()).thenReturn(mockStore);

      // Mock MetalakeManager.checkMetalake to do nothing (metalake exists)
      metalakeManagerMocked
          .when(() -> MetalakeManager.checkMetalake(ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoInterceptionService gravitinoInterceptionService =
          new GravitinoInterceptionService();
      Class<TestOperations> testOperationsClass = TestOperations.class;
      Method[] methods = testOperationsClass.getMethods();
      Method testMethod = methods[0];
      List<MethodInterceptor> methodInterceptors =
          gravitinoInterceptionService.getMethodInterceptors(testMethod);
      MethodInterceptor methodInterceptor = methodInterceptors.get(0);
      assertEquals(1, methodInterceptors.size());
      when(methodInvocation.proceed()).thenReturn(new TestOperations().testMethod("testMetalake"));
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake"});
      Response response = (Response) methodInterceptor.invoke(methodInvocation);
      assertEquals("ok", response.getEntity());
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake2"});
      Response response2 = (Response) methodInterceptor.invoke(methodInvocation);
      assertEquals(
          "User 'tester' is not authorized to perform operation 'testMethod' on metadata 'testMetalake2'",
          ((ErrorResponse) response2.getEntity()).getMessage());
    }
  }

  @Test
  public void testNoAuthResponseUsesFullMetadataNameIdentifier() throws Exception {
    MethodInterceptor methodInterceptor =
        new GravitinoInterceptionService()
            .getMethodInterceptors(TestOperations.class.getMethods()[0])
            .get(0);
    Method buildNoAuthResponse =
        methodInterceptor
            .getClass()
            .getDeclaredMethod(
                "buildNoAuthResponse",
                String.class,
                NameIdentifier.class,
                String.class,
                String.class);
    buildNoAuthResponse.setAccessible(true);

    Response response =
        (Response)
            buildNoAuthResponse.invoke(
                methodInterceptor,
                "",
                NameIdentifier.of("testMetalake", "testCatalog", "testSchema", "testTable"),
                "tester",
                "loadTable");

    assertEquals(
        "User 'tester' is not authorized to perform operation 'loadTable' on metadata "
            + "'testMetalake.testCatalog.testSchema.testTable'",
        ((ErrorResponse) response.getEntity()).getMessage());
  }

  @Test
  public void testRejectsUnheldActiveRolesWith403() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class);
        MockedStatic<MetalakeManager> metalakeManagerMocked = mockStatic(MetalakeManager.class)) {
      // The caller declares an active role via the header; the authorizer reports it as unheld.
      UserPrincipal principal =
          new UserPrincipal("tester")
              .withActiveRoles(ActiveRoles.of(Collections.singletonList("ghostRole")));
      principalUtilsMocked.when(PrincipalUtils::getCurrentPrincipal).thenReturn(principal);
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);
      when(authorizer.findUnheldRoles(
              ArgumentMatchers.any(),
              ArgumentMatchers.eq("testMetalake"),
              ArgumentMatchers.any(),
              ArgumentMatchers.any()))
          .thenReturn(Collections.singleton("ghostRole"));

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      EntityStore mockStore = mock(EntityStore.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.entityStore()).thenReturn(mockStore);
      metalakeManagerMocked
          .when(() -> MetalakeManager.checkMetalake(ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoInterceptionService service = new GravitinoInterceptionService();
      Method testMethod = TestOperations.class.getMethod("testMethod", String.class);
      MethodInterceptor interceptor = service.getMethodInterceptors(testMethod).get(0);
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake"});

      Response response = (Response) interceptor.invoke(methodInvocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      Assertions.assertTrue(
          ((ErrorResponse) response.getEntity()).getMessage().contains("ghostRole"));
      verify(methodInvocation, never()).proceed();
    }
  }

  @Test
  public void testInvalidMetadataObjectTypeReturnsBadRequest() throws Throwable {
    Method method =
        TestMetadataObjectTagAssociationOperations.class.getMethod(
            "associateTagValuesForObject",
            String.class,
            String.class,
            String.class,
            TagValuesAssociateRequest.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(new Object[] {"testMetalake", "bogusType", "a.b.c", null});

    MethodInterceptor interceptor =
        new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
    Response response = (Response) interceptor.invoke(invocation);

    assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
    assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, errorResponse.getCode());
    assertEquals(IllegalArgumentException.class.getSimpleName(), errorResponse.getType());
    Assertions.assertTrue(errorResponse.getMessage().contains("bogusType"));
    Assertions.assertFalse(
        errorResponse.getMessage().contains("Authorization failed due to system internal error"));
    verify(invocation, never()).proceed();
  }

  @Test
  void testDottedColumnNamePreservedForAuthorization() throws NoSuchMethodException {
    Method method =
        MetadataObjectTagOperations.class.getMethod(
            "associateTagValuesForObject",
            String.class,
            String.class,
            String.class,
            TagValuesAssociateRequest.class);
    Map<Entity.EntityType, NameIdentifier> identifiers =
        ParameterUtil.extractNameIdentifierFromParameters(
            method.getParameters(), new Object[] {"testMetalake", "column", "a.b.c.d.e", null});

    assertEquals(
        NameIdentifier.of("testMetalake", "a", "b", "c", "d.e"),
        identifiers.get(Entity.EntityType.COLUMN));
    assertEquals(
        NameIdentifier.of("testMetalake", "a", "b", "c"), identifiers.get(Entity.EntityType.TABLE));
  }

  @ParameterizedTest
  @CsvSource({
    "table,a.b",
    "table,a.b.c.d",
    "schema,a",
    "schema,a.b.c",
    "column,a.b.c",
    "column,a.b.c.*",
    "catalog,a.b"
  })
  void testMalformedMetadataObjectNameReturnsBadRequest(String type, String fullName)
      throws Throwable {
    Method method =
        TestMetadataObjectTagAssociationOperations.class.getMethod(
            "associateTagValuesForObject",
            String.class,
            String.class,
            String.class,
            TagValuesAssociateRequest.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments()).thenReturn(new Object[] {"testMetalake", type, fullName, null});
    MethodInterceptor interceptor =
        new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
    try (Response response = (Response) interceptor.invoke(invocation)) {
      assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      ErrorResponse error = (ErrorResponse) response.getEntity();
      assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
      assertEquals(IllegalArgumentException.class.getSimpleName(), error.getType());
      Assertions.assertFalse(error.getMessage().contains("system internal error"));
    }
    verify(invocation, never()).proceed();
  }

  @Test
  public void testInvalidDomainNameRejectedBeforeOwnerAndGrantAuthorization() throws Throwable {
    Method owner =
        OwnerOperations.class.getMethod(
            "getOwnerForObject", String.class, String.class, String.class);
    Method grant =
        PermissionOperations.class.getMethod(
            "grantPrivilegeToRole",
            String.class,
            String.class,
            String.class,
            String.class,
            PrivilegeGrantRequest.class);
    for (Method method : new Method[] {owner, grant}) {
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(
              method.equals(owner)
                  ? new Object[] {"metalake", "domain", "Finance "}
                  : new Object[] {"metalake", "role", "domain", "Finance ", null});
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      try (Response response = (Response) interceptor.invoke(invocation)) {
        assertEquals(400, response.getStatus());
        assertEquals(
            ErrorConstants.ILLEGAL_ARGUMENTS_CODE,
            ((ErrorResponse) response.getEntity()).getCode());
      }
      verify(invocation, never()).proceed();
    }
  }

  @Test
  public void testSystemInternalErrorHandling() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);

      // Mock an exception during authorization
      when(mockedProvider.getGravitinoAuthorizer())
          .thenThrow(new RuntimeException("Database connection failed"));

      GravitinoInterceptionService gravitinoInterceptionService =
          new GravitinoInterceptionService();
      Class<TestOperations> testOperationsClass = TestOperations.class;
      Method[] methods = testOperationsClass.getMethods();
      Method testMethod = methods[0];
      List<MethodInterceptor> methodInterceptors =
          gravitinoInterceptionService.getMethodInterceptors(testMethod);
      MethodInterceptor methodInterceptor = methodInterceptors.get(0);

      // Test system internal error
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake"});
      Response response = (Response) methodInterceptor.invoke(methodInvocation);

      // Verify the system internal error message
      ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
      assertEquals(
          "Authorization failed due to system internal error. Please contact administrator.",
          errorResponse.getMessage());

      // Verify correct HTTP status
      assertEquals(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), response.getStatus());
    }
  }

  /** Verifies that authorizer failures after successful input validation remain server errors. */
  @Test
  public void testAuthorizerIllegalArgumentExceptionRemainsInternalError() throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtils = mockStatic(AuthorizationUtils.class)) {
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("tester"));
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
      when(authorizer.isOwner(any(), any(), any(), any()))
          .thenThrow(new IllegalArgumentException("Invalid authorizer policy"));
      Method method = JobOperations.class.getMethod("runJob", String.class, JobRunRequest.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(
              new Object[] {"metalake", new JobRunRequest("template", Collections.emptyMap())});

      Response response =
          (Response)
              new GravitinoInterceptionService()
                  .getMethodInterceptors(method)
                  .get(0)
                  .invoke(invocation);

      assertEquals(500, response.getStatus());
      Assertions.assertTrue(
          ((ErrorResponse) response.getEntity())
              .getMessage()
              .contains("Authorization failed due to system internal error"));
      verify(authorizer).isOwner(any(), any(), any(), any());
      verify(invocation, never()).proceed();
    }
  }

  /** Verifies that unexpected authorizer configuration errors retain server-error handling. */
  @Test
  public void testUnexpectedIllegalArgumentExceptionRemainsInternalError() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> mockStatic =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<ServerHealth> healths = mockStatic(ServerHealth.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      mockStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      IllegalArgumentException failure =
          new IllegalArgumentException("Invalid authorizer configuration");
      when(mockedProvider.getGravitinoAuthorizer()).thenThrow(failure);
      ServerHealth health = mock(ServerHealth.class);
      healths.when(ServerHealth::getInstance).thenReturn(health);

      GravitinoInterceptionService gravitinoInterceptionService =
          new GravitinoInterceptionService();
      Method testMethod = TestOperations.class.getMethods()[0];
      MethodInterceptor methodInterceptor =
          gravitinoInterceptionService.getMethodInterceptors(testMethod).get(0);
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake"});

      Response response = (Response) methodInterceptor.invoke(methodInvocation);

      ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
      assertEquals(
          "Authorization failed due to system internal error. Please contact administrator.",
          errorResponse.getMessage());
      assertEquals(RuntimeException.class.getSimpleName(), errorResponse.getType());
      assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResponse.getCode());
      assertEquals(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), response.getStatus());
      verify(health).recordFailure(failure);
      verify(methodInvocation, never()).proceed();
    }
  }

  /**
   * Verifies that raw execution failures are not classified as malformed client input.
   *
   * @param failInExecutor whether the executor fails instead of the REST resource method
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testExecutionIllegalArgumentExceptionRemainsInternalError(boolean failInExecutor)
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<AuthorizationUtils> authorization = mockStatic(AuthorizationUtils.class);
        MockedStatic<AuthorizeExecutorFactory> factories =
            mockStatic(AuthorizeExecutorFactory.class);
        MockedStatic<ServerHealth> healths = mockStatic(ServerHealth.class)) {
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      ServerHealth health = mock(ServerHealth.class);
      healths.when(ServerHealth::getInstance).thenReturn(health);
      AuthorizationExecutor executor = mock(AuthorizationExecutor.class);
      factories
          .when(
              () ->
                  AuthorizeExecutorFactory.create(
                      any(), any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(executor);
      Method method = TestOperations.class.getMethod("testMethod", String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments()).thenReturn(new Object[] {"metalake"});
      IllegalArgumentException failure =
          new IllegalArgumentException("Invalid backend configuration");
      if (failInExecutor) {
        when(executor.execute(any())).thenThrow(failure);
      } else {
        when(executor.execute(any())).thenReturn(true);
        when(invocation.proceed()).thenThrow(failure);
      }

      try (Response response =
          (Response)
              new GravitinoInterceptionService()
                  .getMethodInterceptors(method)
                  .get(0)
                  .invoke(invocation)) {
        assertEquals(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), response.getStatus());
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, error.getCode());
        assertEquals(RuntimeException.class.getSimpleName(), error.getType());
        assertEquals(
            "Authorization failed due to system internal error. Please contact administrator.",
            error.getMessage());
      }
      verify(health).recordFailure(failure);
      verify(executor).execute(any());
      if (failInExecutor) {
        verify(invocation, never()).proceed();
      } else {
        verify(invocation).proceed();
      }
    }
  }

  /**
   * Verifies that blank Catalog names are rejected before the resource method is invoked.
   *
   * @param catalogName the whitespace-only Catalog name
   */
  @ParameterizedTest
  @ValueSource(strings = {" ", "\t", "\n", " \t\n"})
  public void testBlankCatalogNameReturnsBadRequest(String catalogName) throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        // Bypass checkCurrentUser's GravitinoEnv lookup to isolate catalog-name validation.
        MockedStatic<AuthorizationUtils> authUtils = mockStatic(AuthorizationUtils.class)) {
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("tester"));
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(mock(GravitinoAuthorizer.class));

      Method method = CatalogOperations.class.getMethod("loadCatalog", String.class, String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments()).thenReturn(new Object[] {"testMetalake", catalogName});

      Response response =
          (Response)
              new GravitinoInterceptionService()
                  .getMethodInterceptors(method)
                  .get(0)
                  .invoke(invocation);

      assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      ErrorResponse errorResponse = (ErrorResponse) response.getEntity();
      assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, errorResponse.getCode());
      assertEquals(IllegalArgumentException.class.getSimpleName(), errorResponse.getType());
      assertEquals("Metadata object full name cannot be blank", errorResponse.getMessage());
      verify(invocation, never()).proceed();
    }
  }

  @Test
  public void testDottedMetadataNameReturnsBadRequest() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authorizationUtilsMocked =
            mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      envMocked.when(GravitinoEnv::getInstance).thenReturn(null);
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authorizationUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);

      Method method =
          TestTableLoadOperations.class.getMethod(
              "loadTable", String.class, String.class, String.class, String.class, String.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(
              new Object[] {"testMetalake", "testCatalog", "testSchema", "sales.2024", null});

      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      assertEquals(
          "The TABLE name 'sales.2024' is unsupported because '.' is reserved as the "
              + "qualified-name separator.",
          ((ErrorResponse) response.getEntity()).getMessage());
      verify(invocation, never()).proceed();
    }
  }

  @Test
  public void testMissingAndInaccessibleMetalakeHaveSameResponse() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<AuthorizationUtils> authorizationUtilsMocked =
            mockStatic(AuthorizationUtils.class)) {
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      authorizationUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenThrow(new NoSuchMetalakeException("Metalake target does not exist"))
          .thenThrow(new ForbiddenException("User is not a member of target"));
      authorizationUtilsMocked
          .when(() -> AuthorizationUtils.metalakeMembershipFailureMessage("target", "tester"))
          .thenCallRealMethod();

      Method method = TestOperations.class.getMethods()[0];
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments()).thenReturn(new Object[] {"target"});
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);

      Response missingResponse = (Response) interceptor.invoke(invocation);
      Response inaccessibleResponse = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), missingResponse.getStatus());
      assertEquals(missingResponse.getStatus(), inaccessibleResponse.getStatus());
      ErrorResponse missingError = (ErrorResponse) missingResponse.getEntity();
      ErrorResponse inaccessibleError = (ErrorResponse) inaccessibleResponse.getEntity();
      assertEquals(missingError.getCode(), inaccessibleError.getCode());
      assertEquals(missingError.getType(), inaccessibleError.getType());
      assertEquals(
          "Current user tester is not a member of metalake target, or the metalake does not exist",
          missingError.getMessage());
      assertEquals(missingError.getMessage(), inaccessibleError.getMessage());
      verify(invocation, never()).proceed();
    }
  }

  @Test
  public void testEmptyExpressionSkipsAuthorization() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<org.apache.gravitino.GravitinoEnv> envMocked =
            mockStatic(org.apache.gravitino.GravitinoEnv.class);
        MockedStatic<org.apache.gravitino.metalake.MetalakeManager> metalakeManagerMocked =
            mockStatic(org.apache.gravitino.metalake.MetalakeManager.class)) {

      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      EntityStore mockStore = mock(EntityStore.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.entityStore()).thenReturn(mockStore);

      // Mock MetalakeManager.checkMetalake to do nothing (metalake exists)
      metalakeManagerMocked
          .when(() -> MetalakeManager.checkMetalake(ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoInterceptionService gravitinoInterceptionService =
          new GravitinoInterceptionService();
      Class<TestOperationsWithEmptyExpression> testOperationsClass =
          TestOperationsWithEmptyExpression.class;
      Method[] methods = testOperationsClass.getMethods();
      Method testMethod = methods[0];
      List<MethodInterceptor> methodInterceptors =
          gravitinoInterceptionService.getMethodInterceptors(testMethod);
      MethodInterceptor methodInterceptor = methodInterceptors.get(0);

      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      when(methodInvocation.getMethod()).thenReturn(testMethod);
      when(methodInvocation.getArguments()).thenReturn(new Object[] {"testMetalake"});
      when(methodInvocation.proceed()).thenReturn(Utils.ok("success"));

      // Test with empty expression - should skip authorization and proceed
      Response response = (Response) methodInterceptor.invoke(methodInvocation);

      // Verify that the method was allowed to proceed without authorization check
      assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
      assertEquals("success", response.getEntity());
    }
  }

  /** Verifies that malformed object names return client errors for tag and policy endpoints. */
  @Test
  public void testInvalidMetadataObjectFullNameReturnsBadRequest() throws Throwable {
    Method tags =
        MetadataObjectTagOperations.class.getMethod(
            "associateTagsForObject",
            String.class,
            String.class,
            String.class,
            TagsAssociateRequest.class);
    Method policies =
        MetadataObjectPolicyOperations.class.getMethod(
            "listPoliciesForMetadataObject",
            String.class,
            String.class,
            String.class,
            boolean.class);
    for (Method method : new Method[] {tags, policies}) {
      for (String fullName : new String[] {"catalog", "catalog.schema.extra", "catalog.*", " "}) {
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        Object request =
            method.equals(tags) ? new TagsAssociateRequest(new String[] {"tag"}, null) : false;
        when(invocation.getArguments())
            .thenReturn(new Object[] {"metalake", "schema", fullName, request});
        Response response =
            (Response)
                new GravitinoInterceptionService()
                    .getMethodInterceptors(method)
                    .get(0)
                    .invoke(invocation);
        assertEquals(400, response.getStatus(), fullName);
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
        assertEquals(IllegalArgumentException.class.getSimpleName(), error.getType());
        Assertions.assertFalse(error.getMessage().contains("Authorization failed"));
        verify(invocation, never()).proceed();
      }
    }
  }

  /** Verifies that permission and owner paths validate metadata before authorization. */
  @Test
  public void testInvalidPermissionMetadataReturnsBadRequest() throws Throwable {
    for (Method method : permissionMutationMethods()) {
      for (String fullName : new String[] {"catalog.schema", "a.b.c.d.e", "catalog..table", " "}) {
        for (String type : new String[] {"nosuchtype", "table"}) {
          MethodInvocation invocation = permissionMutationInvocation(method, type, fullName);
          Response response =
              (Response)
                  new GravitinoInterceptionService()
                      .getMethodInterceptors(method)
                      .get(0)
                      .invoke(invocation);
          assertEquals(400, response.getStatus(), method.getName() + ": " + type + "/" + fullName);
          ErrorResponse error = (ErrorResponse) response.getEntity();
          assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
          Assertions.assertFalse(error.getMessage().contains("Authorization failed"));
          verify(invocation, never()).proceed();
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testValidPermissionMetadataPreservesAuthorization(boolean allowed) throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtils = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> environments = mockStatic(GravitinoEnv.class)) {
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("tester"));
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
      when(authorizer.hasSetOwnerPermission(any(), any(), any(), any())).thenReturn(allowed);
      when(authorizer.hasMetadataPrivilegePermission(any(), any(), any(), any()))
          .thenReturn(allowed);
      GravitinoEnv env = mock(GravitinoEnv.class);
      environments.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.eventBus()).thenReturn(mock(EventBus.class));
      for (Method method : permissionMutationMethods()) {
        MethodInvocation invocation =
            permissionMutationInvocation(method, "table", "catalog.schema.table");
        when(invocation.proceed()).thenReturn(Utils.ok("success"));
        Response response =
            (Response)
                new GravitinoInterceptionService()
                    .getMethodInterceptors(method)
                    .get(0)
                    .invoke(invocation);
        assertEquals(allowed ? 200 : 403, response.getStatus(), method.getName());
        if (allowed) {
          verify(invocation).proceed();
        } else {
          verify(invocation, never()).proceed();
        }
      }
    }
  }

  /** Verifies that invalid privileges return 400 even after a valid MODIFY_TABLE privilege. */
  @Test
  public void testInvalidLoadTablePrivilegesReturnsBadRequest() throws Throwable {
    try (MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> providers =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtils = mockStatic(AuthorizationUtils.class)) {
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("tester"));
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(mock(GravitinoAuthorizer.class));
      Method method =
          TableOperations.class.getMethod(
              "loadTable", String.class, String.class, String.class, String.class, String.class);
      for (String privileges :
          new String[] {
            "BOGUS",
            "select_table",
            "SELECT_TABLE,BOGUS",
            "MODIFY_TABLE,BOGUS",
            "BOGUS,MODIFY_TABLE"
          }) {
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        when(invocation.getArguments())
            .thenReturn(new Object[] {"metalake", "catalog", "schema", "table", privileges});
        Response response =
            (Response)
                new GravitinoInterceptionService()
                    .getMethodInterceptors(method)
                    .get(0)
                    .invoke(invocation);
        assertEquals(400, response.getStatus(), privileges);
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
        assertEquals(
            "Invalid privilege: " + (privileges.equals("select_table") ? "select_table" : "BOGUS"),
            error.getMessage());
        verify(invocation, never()).proceed();
      }
    }
  }

  /** Verifies that invalid job bodies produce client errors before the resource is invoked. */
  @Test
  public void testInvalidJobRunBodyReturnsBadRequest() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(mock(GravitinoAuthorizer.class));

      Method method = JobOperations.class.getMethod("runJob", String.class, JobRunRequest.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      for (String body :
          new String[] {
            "{}",
            "{\"jobConf\":{}}",
            "{\"jobTemplateName\":null}",
            "{\"jobTemplateName\":\"\"}",
            "{\"jobTemplateName\":\" \"}"
          }) {
        JobRunRequest request = JsonUtils.objectMapper().readValue(body, JobRunRequest.class);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        when(invocation.getArguments()).thenReturn(new Object[] {"testMetalake", request});

        Response response = (Response) interceptor.invoke(invocation);

        assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus(), body);
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
        assertEquals("\"jobTemplateName\" is required and cannot be empty", error.getMessage());
        verify(invocation, never()).proceed();
      }
    }
  }

  /** Verifies that empty V1 tag association bodies remain client errors with authorization. */
  @Test
  public void testEmptyTagAssociationBodyReturnsBadRequest() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      principalUtilsMocked.when(() -> PrincipalUtils.doAs(any(), any())).thenCallRealMethod();
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(mock(GravitinoAuthorizer.class));
      TagDispatcher dispatcher = mock(TagDispatcher.class);
      MetadataObjectTagOperations operations = new MetadataObjectTagOperations(dispatcher);
      FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
      Method method =
          MetadataObjectTagOperations.class.getMethod(
              "associateTagsForObject",
              String.class,
              String.class,
              String.class,
              TagsAssociateRequest.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      for (String body : new String[] {"{}", "{\"tagsToAdd\":null,\"tagsToRemove\":null}"}) {
        TagsAssociateRequest request =
            JsonUtils.objectMapper().readValue(body, TagsAssociateRequest.class);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        when(invocation.getArguments())
            .thenReturn(new Object[] {"testMetalake", "schema", "catalog.schema", request});
        when(invocation.proceed())
            .thenAnswer(
                ignored ->
                    operations.associateTagsForObject(
                        "testMetalake", "schema", "catalog.schema", request));

        Response response = (Response) interceptor.invoke(invocation);

        assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus(), body);
        ErrorResponse error = (ErrorResponse) response.getEntity();
        assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
        Assertions.assertTrue(
            error.getMessage().contains("tagsToAdd and tagsToRemove cannot both be null"));
        verify(invocation).proceed();
      }
      verify(dispatcher, never()).associateTagsForMetadataObject(any(), any(), any(), any());
    }
  }

  @Test
  void testMissingPolicyAndInvalidSelectorReturnsBadRequest() throws Throwable {
    try (TesterRequestMocks mocks = new TesterRequestMocks()) {
      when(mocks.authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
      PolicyDispatcher policies = mock(PolicyDispatcher.class);
      when(mocks.env.policyDispatcher()).thenReturn(policies);
      when(policies.getPolicy("lake", "missing")).thenThrow(new NoSuchPolicyException("missing"));
      Method method =
          TagOperations.class.getMethod(
              "addPolicyForTag",
              String.class,
              String.class,
              String.class,
              PolicyTagAddRequest.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(new Object[] {"lake", "tag", "missing", new PolicyTagAddRequest()});
      when(invocation.proceed()).thenReturn(Response.status(400).build());
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) interceptor.invoke(invocation);
      assertEquals(400, response.getStatus());
    }
  }

  @Test
  void testDeniedPolicyWideningDoesNotReachMutation() throws Throwable {
    try (TesterRequestMocks mocks = new TesterRequestMocks()) {
      when(mocks.authorizer.isOwner(any(), any(), any(), any()))
          .thenAnswer(
              invocation ->
                  ((MetadataObject) invocation.getArgument(2)).type()
                      == MetadataObject.Type.POLICY);
      PolicyDispatcher policies = mock(PolicyDispatcher.class);
      when(mocks.env.policyDispatcher()).thenReturn(policies);
      PolicyEntity policy = mock(PolicyEntity.class);
      when(policy.policyType()).thenReturn(Policy.BuiltInType.ACCESS_CONTROL);
      when(policy.content())
          .thenReturn(
              PolicyContents.accessControl(
                  List.of(Privilege.Name.SELECT_TABLE), List.of("reader")));
      when(policies.getPolicy("lake", "policy")).thenReturn(policy);
      RelationalEntity<?> relation = mock(RelationalEntity.class);
      TagEntity tag = mock(TagEntity.class);
      when(tag.name()).thenReturn("visible");
      doReturn(tag).when(relation).targetEntity();
      when(policies.listTagAssociationsForPolicy("lake", "policy"))
          .thenReturn(new RelationalEntity<?>[] {relation});
      PolicyUpdatesRequest request =
          JsonUtils.objectMapper()
              .readValue(
                  "{\"updates\":[{\"@type\":\"rename\",\"newName\":\"renamed\"},"
                      + "{\"@type\":\"updateContent\",\"policyType\":\"system_access_control\","
                      + "\"newContent\":{\"privileges\":[\"SELECT_TABLE\",\"MODIFY_TABLE\"],"
                      + "\"applicableRoles\":[\"reader\"]}}]}",
                  PolicyUpdatesRequest.class);
      Method method =
          PolicyOperations.class.getMethod(
              "alterPolicy", String.class, String.class, PolicyUpdatesRequest.class);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments()).thenReturn(new Object[] {"lake", "policy", request});
      Response response =
          (Response)
              new GravitinoInterceptionService()
                  .getMethodInterceptors(method)
                  .get(0)
                  .invoke(invocation);
      assertEquals(403, response.getStatus());
      verify(invocation, never()).proceed();
      verify(policies, never()).alterPolicy(any(), any(), any());
    }
  }

  @Test
  void testMixedTagBatchesAreRejectedBeforeMutation() throws Throwable {
    try (TesterRequestMocks mocks = new TesterRequestMocks()) {
      when(mocks.authorizer.authorize(any(), any(), any(), any(), any())).thenReturn(true);
      when(mocks.authorizer.deny(any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                MetadataObject object = invocation.getArgument(2);
                Privilege.Name privilege = invocation.getArgument(3);
                return object.type() == MetadataObject.Type.TAG
                    && object.name().equals("access")
                    && privilege == Privilege.Name.APPLY_TAG;
              });
      Object[] requests = {
        new TagsAssociateRequest(new String[] {"descriptive", "access"}, null),
        new TagValuesAssociateRequest(
            new TagValue[] {TagValue.noValue("descriptive"), TagValue.of("access", "finance")},
            null),
        new TagsAssociateRequest(new String[] {"descriptive", "access"}, null)
      };
      for (int i = 0; i < requests.length; i++) {
        Object request = requests[i];
        String methodName =
            request instanceof TagsAssociateRequest
                ? "associateTagsForObject"
                : "associateTagValuesForObject";
        Class<?> resource = i == 2 ? TagOperations.class : MetadataObjectTagOperations.class;
        Method method =
            resource.getMethod(
                methodName, String.class, String.class, String.class, request.getClass());
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        when(invocation.getArguments())
            .thenReturn(new Object[] {"testMetalake", "catalog", "object1", request});
        Response response =
            (Response)
                new GravitinoInterceptionService()
                    .getMethodInterceptors(method)
                    .get(0)
                    .invoke(invocation);
        assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
        verify(invocation, never()).proceed();
      }
    }
  }

  @Test
  void testHiddenTagNamesCannotBeProbed() throws Throwable {
    try (TesterRequestMocks mocks = new TesterRequestMocks()) {
      TagDispatcher dispatcher = mock(TagDispatcher.class);
      when(mocks.env.tagDispatcher()).thenReturn(dispatcher);
      when(dispatcher.listPolicyAssociationsForTag("testMetalake", "gravitino_hidden_123"))
          .thenReturn(new RelationalEntity<?>[0]);
      when(dispatcher.listPolicyAssociationsForTag("testMetalake", "gravitino_hidden_999"))
          .thenThrow(new NoSuchTagException("missing"));
      Method method =
          MetadataObjectTagOperations.class.getMethod(
              "associateTagsForObject",
              String.class,
              String.class,
              String.class,
              TagsAssociateRequest.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      MethodInvocation existing = mock(MethodInvocation.class);
      when(existing.getMethod()).thenReturn(method);
      when(existing.getArguments())
          .thenReturn(
              new Object[] {
                "testMetalake",
                "catalog",
                "object1",
                new TagsAssociateRequest(new String[] {"gravitino_hidden_123"}, null)
              });
      MethodInvocation missing = mock(MethodInvocation.class);
      when(missing.getMethod()).thenReturn(method);
      when(missing.getArguments())
          .thenReturn(
              new Object[] {
                "testMetalake",
                "catalog",
                "object1",
                new TagsAssociateRequest(new String[] {"gravitino_hidden_999"}, null)
              });
      Response existingResponse = (Response) interceptor.invoke(existing);
      Response missingResponse = (Response) interceptor.invoke(missing);
      assertEquals(Response.Status.NOT_FOUND.getStatusCode(), existingResponse.getStatus());
      assertEquals(missingResponse.getStatus(), existingResponse.getStatus());
    }
  }

  @Test
  public void testInvalidV2TagAssociationBodyReturnsBadRequestAfterAuthorization()
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class)) {

      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked
          .when(() -> PrincipalUtils.doAs(ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenCallRealMethod();
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);
      when(authorizer.authorize(any(), any(), any(), any(), any())).thenReturn(true);
      when(authorizer.deny(any(), any(), any(), any(), any())).thenReturn(false);
      when(authorizer.isOwner(any(), any(), any(), any())).thenReturn(true);
      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      TagValuesAssociateRequest request =
          JsonUtils.objectMapper()
              .readValue(
                  "{\"tagsToAdd\":[{\"name\":\"data_domain\",\"value\":\" \"}]}",
                  TagValuesAssociateRequest.class);
      Method method =
          TestMetadataObjectTagAssociationOperations.class.getMethod(
              "associateTagValuesForObject",
              String.class,
              String.class,
              String.class,
              TagValuesAssociateRequest.class);
      Object[] args = new Object[] {"testMetalake", "catalog", "object1", request};
      TagDispatcher tagDispatcher = mock(TagDispatcher.class);
      MetadataObjectTagOperations operations = new MetadataObjectTagOperations(tagDispatcher);
      HttpServletRequest httpRequest = mock(HttpServletRequest.class);
      FieldUtils.writeField(operations, "httpRequest", httpRequest, true);
      Response invalidBodyResponse =
          operations.associateTagValuesForObject(
              (String) args[0],
              (String) args[1],
              (String) args[2],
              (TagValuesAssociateRequest) args[3]);

      MethodInvocation methodInvocation = mock(MethodInvocation.class);
      when(methodInvocation.getMethod()).thenReturn(method);
      when(methodInvocation.getArguments()).thenReturn(args);
      when(methodInvocation.proceed()).thenReturn(invalidBodyResponse);

      MethodInterceptor methodInterceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      Response response = (Response) methodInterceptor.invoke(methodInvocation);

      assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      verify(tagDispatcher, never())
          .associateTagValuesForMetadataObject(any(), any(), any(), any());
    }
  }

  /**
   * When the authorization executor returns {@code false}, {@code buildNoAuthResponse} is called
   * with {@code emitEvent=true}. Verify that:
   *
   * <ul>
   *   <li>An {@link AuthorizationDenialFailureEvent} is dispatched via the EventBus.
   *   <li>{@code RequestContext.operationFailureFired} is set so {@code HttpAuditFilter} skips
   *       emitting a duplicate failure event for the same request.
   * </ul>
   */
  @Test
  public void testExecutorDenialDispatchesEventAndSetsFlag() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class);
        MockedStatic<MetalakeManager> metalakeManagerMocked = mockStatic(MetalakeManager.class)) {

      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      EntityStore mockStore = mock(EntityStore.class);
      EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.entityStore()).thenReturn(mockStore);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);

      metalakeManagerMocked
          .when(() -> MetalakeManager.checkMetalake(ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoInterceptionService service = new GravitinoInterceptionService();
      Method testMethod = TestOperations.class.getMethods()[0];
      MethodInterceptor interceptor = service.getMethodInterceptors(testMethod).get(0);

      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(testMethod);
      // testMetalake2 triggers denial in MockGravitinoAuthorizer
      when(invocation.getArguments()).thenReturn(new Object[] {"testMetalake2"});

      Assertions.assertFalse(RequestContext.isOperationFailureFired());
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      // Event dispatched
      ArgumentCaptor<AuthorizationDenialFailureEvent> captor =
          ArgumentCaptor.forClass(AuthorizationDenialFailureEvent.class);
      verify(mockEventBus).dispatchEvent(captor.capture());
      AuthorizationDenialFailureEvent event = captor.getValue();
      assertEquals("tester", event.user());
      assertEquals("testMethod", event.methodName());
      // Flag set so HttpAuditFilter skips duplicate
      Assertions.assertTrue(RequestContext.isOperationFailureFired());
    }
  }

  /**
   * When {@code checkCurrentUser} throws {@link ForbiddenException} (user is not a metalake
   * member), the interceptor must dispatch an {@link AuthorizationDenialFailureEvent} and set
   * {@code operationFailureFired}, while logging the original exception for server-side diagnosis.
   */
  @Test
  public void testForbiddenExceptionDispatchesEventSetsFlagAndLogsThrowable() throws Throwable {
    String loggerName =
        GravitinoInterceptionService.class.getName() + "$MetadataAuthorizationMethodInterceptor";
    LoggerContext loggerContext =
        (LoggerContext)
            LogManager.getContext(GravitinoInterceptionService.class.getClassLoader(), false);
    AbstractConfiguration configuration = (AbstractConfiguration) loggerContext.getConfiguration();
    LoggerConfig previousLoggerConfig = configuration.getLoggers().get(loggerName);
    CaptureAppender captureAppender = new CaptureAppender("authorizationCapture");
    ForbiddenException forbiddenException = new ForbiddenException("User outsider is not a member");
    try {
      captureAppender.start();
      configuration.addAppender(captureAppender);
      LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.WARN, false);
      loggerConfig.addAppender(captureAppender, Level.WARN, null);
      configuration.addLogger(loggerName, loggerConfig);
      loggerContext.updateLoggers();

      try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
          MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
              mockStatic(GravitinoAuthorizerProvider.class);
          MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
          MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {

        principalUtilsMocked
            .when(PrincipalUtils::getCurrentPrincipal)
            .thenReturn(new UserPrincipal("outsider"));
        principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("outsider");

        GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
        authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
        when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

        authUtilsMocked
            .when(
                () ->
                    AuthorizationUtils.checkCurrentUser(
                        ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
            .thenThrow(forbiddenException);

        GravitinoEnv mockEnv = mock(GravitinoEnv.class);
        EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
        envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
        when(mockEnv.eventBus()).thenReturn(mockEventBus);

        GravitinoInterceptionService service = new GravitinoInterceptionService();
        Method testMethod = TestOperations.class.getMethods()[0];
        MethodInterceptor interceptor = service.getMethodInterceptors(testMethod).get(0);

        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(testMethod);
        when(invocation.getArguments()).thenReturn(new Object[] {"testMetalake"});

        Assertions.assertFalse(RequestContext.isOperationFailureFired());
        Response response = (Response) interceptor.invoke(invocation);

        assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
        ArgumentCaptor<AuthorizationDenialFailureEvent> captor =
            ArgumentCaptor.forClass(AuthorizationDenialFailureEvent.class);
        verify(mockEventBus).dispatchEvent(captor.capture());
        AuthorizationDenialFailureEvent event = captor.getValue();
        assertEquals("outsider", event.user());
        Assertions.assertTrue(RequestContext.isOperationFailureFired());
        Assertions.assertTrue(
            captureAppender.getEvents().stream()
                .anyMatch(logEvent -> logEvent.getThrown() == forbiddenException));
      }
    } finally {
      configuration.removeLogger(loggerName);
      if (previousLoggerConfig != null) {
        configuration.addLogger(loggerName, previousLoggerConfig);
      }
      configuration.removeAppender(captureAppender.getName());
      captureAppender.stop();
      loggerContext.updateLoggers();
    }
  }

  @Test
  public void testLoadTableAuthorizationTerminatesWhenProbeAllowedTableDoesNotExist()
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      TableDispatcher tableDispatcher = mock(TableDispatcher.class);
      EventBus mockEventBus = mock(EventBus.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.internalTableDispatcher()).thenReturn(tableDispatcher);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);
      when(tableDispatcher.loadTable(ArgumentMatchers.any()))
          .thenThrow(new NoSuchTableException("Table is absent"));

      MethodInterceptor interceptor = tableLoadInterceptor();
      MethodInvocation invocation = tableLoadInvocation();
      Response notFound = Utils.notFound("NoSuchTableException", "Table does not exist");
      when(invocation.proceed()).thenReturn(notFound);

      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      assertEquals(
          NoSuchTableException.class.getSimpleName(),
          ((ErrorResponse) response.getEntity()).getType());
      verify(tableDispatcher).loadTable(ArgumentMatchers.any());
      verify(mockEventBus, never()).dispatchEvent(ArgumentMatchers.any());
    }
  }

  @Test
  public void testLoadTableAuthorizationReturnsForbiddenWhenProbeAllowedTableExists()
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      TableDispatcher tableDispatcher = mock(TableDispatcher.class);
      EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.internalTableDispatcher()).thenReturn(tableDispatcher);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);
      when(tableDispatcher.loadTable(ArgumentMatchers.any())).thenReturn(mock(Table.class));

      MethodInterceptor interceptor = tableLoadInterceptor();
      MethodInvocation invocation = tableLoadInvocation();

      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(tableDispatcher).loadTable(ArgumentMatchers.any());
      verify(mockEventBus)
          .dispatchEvent(ArgumentMatchers.any(AuthorizationDenialFailureEvent.class));
    }
  }

  /**
   * Unsupported view probes preserve the primary denial and its authorization event.
   *
   * @throws Throwable If authorization interception fails.
   */
  @Test
  public void testLoadViewAuthorizationReturnsForbiddenWhenViewsAreUnsupported() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      ViewDispatcher viewDispatcher = mock(ViewDispatcher.class);
      EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.internalViewDispatcher()).thenReturn(viewDispatcher);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);
      when(viewDispatcher.loadView(ArgumentMatchers.any()))
          .thenThrow(new UnsupportedOperationException("Catalog does not support view operations"));

      Method method =
          ViewOperations.class.getMethod(
              "loadView", String.class, String.class, String.class, String.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(new Object[] {"testMetalake", "testCatalog", "testSchema", "missingView"});

      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(viewDispatcher).loadView(ArgumentMatchers.any());
      verify(mockEventBus)
          .dispatchEvent(ArgumentMatchers.any(AuthorizationDenialFailureEvent.class));
    }
  }

  /**
   * An absent view probe is terminal even when a concurrent create makes the view loadable.
   *
   * @throws Throwable If authorization interception fails.
   */
  @Test
  public void testMissingViewProbeDoesNotLoadConcurrentlyCreatedView() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      ViewDispatcher viewDispatcher = mock(ViewDispatcher.class);
      EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.internalViewDispatcher()).thenReturn(viewDispatcher);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);
      AtomicReference<View> created = new AtomicReference<>();
      View view = mock(View.class);
      when(view.name()).thenReturn("missingView");
      when(view.columns()).thenReturn(new Column[0]);
      when(view.representations())
          .thenReturn(
              new Representation[] {
                SQLRepresentation.builder()
                    .withDialect("spark")
                    .withSql("SELECT secret FROM private_table")
                    .build()
              });
      when(view.properties()).thenReturn(Collections.emptyMap());
      when(view.auditInfo())
          .thenReturn(
              AuditInfo.builder().withCreator("owner").withCreateTime(Instant.now()).build());
      when(viewDispatcher.loadView(ArgumentMatchers.any()))
          .thenAnswer(
              ignored -> {
                if (created.get() == null) {
                  // The load observed absence; another request creates the view before the handler
                  // can run.
                  created.set(view);
                  throw new NoSuchViewException("View is absent");
                }
                return created.get();
              });
      ViewOperations operations = new ViewOperations(viewDispatcher);
      FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
      principalUtilsMocked
          .when(() -> PrincipalUtils.doAs(any(), any()))
          .thenAnswer(
              invocation -> ((PrivilegedExceptionAction<?>) invocation.getArgument(1)).run());

      Method method =
          ViewOperations.class.getMethod(
              "loadView", String.class, String.class, String.class, String.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(new Object[] {"testMetalake", "testCatalog", "testSchema", "missingView"});

      when(invocation.proceed())
          .thenAnswer(
              ignored ->
                  operations.loadView("testMetalake", "testCatalog", "testSchema", "missingView"));
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(viewDispatcher).loadView(ArgumentMatchers.any());
      Assertions.assertSame(view, created.get());
      Assertions.assertTrue(response.getEntity() instanceof ErrorResponse);
      assertEquals(
          NoSuchViewException.class.getSimpleName(),
          ((ErrorResponse) response.getEntity()).getType());

      verify(mockEventBus, never()).dispatchEvent(ArgumentMatchers.any());
    }
  }

  /**
   * An absent table probe is terminal even when a concurrent create makes the table loadable.
   *
   * @throws Throwable If authorization interception fails.
   */
  @Test
  public void testMissingTableProbeDoesNotLoadConcurrentlyCreatedTable() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(invocation -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      GravitinoAuthorizer authorizer = tableProbeAuthorizer();
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      TableDispatcher tableDispatcher = mock(TableDispatcher.class);
      EventBus mockEventBus = spy(new EventBus(Collections.emptyList()));
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.internalTableDispatcher()).thenReturn(tableDispatcher);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);
      AtomicReference<Table> created = new AtomicReference<>();
      Table table = mock(Table.class);
      when(table.name()).thenReturn("missingTable");
      when(table.columns()).thenReturn(new Column[0]);
      when(table.sortOrder()).thenReturn(new SortOrder[0]);
      when(table.partitioning()).thenReturn(new Transform[0]);
      when(table.index()).thenReturn(new Index[0]);
      when(table.distribution()).thenReturn(Distributions.NONE);
      when(table.properties()).thenReturn(Collections.emptyMap());
      when(table.auditInfo())
          .thenReturn(
              AuditInfo.builder().withCreator("owner").withCreateTime(Instant.now()).build());
      when(tableDispatcher.loadTable(ArgumentMatchers.any()))
          .thenAnswer(
              ignored -> {
                if (created.get() == null) {
                  // The load observed absence; another request creates the table before the handler
                  // can run.
                  created.set(table);
                  throw new NoSuchTableException("Table is absent");
                }
                return created.get();
              });
      TableOperations operations = new TableOperations(tableDispatcher);
      FieldUtils.writeField(operations, "httpRequest", mock(HttpServletRequest.class), true);
      principalUtilsMocked
          .when(() -> PrincipalUtils.doAs(any(), any()))
          .thenAnswer(
              invocation -> ((PrivilegedExceptionAction<?>) invocation.getArgument(1)).run());

      Method method =
          TableOperations.class.getMethod(
              "loadTable", String.class, String.class, String.class, String.class, String.class);
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(method);
      when(invocation.getArguments())
          .thenReturn(
              new Object[] {"testMetalake", "testCatalog", "testSchema", "missingTable", null});

      when(invocation.proceed())
          .thenAnswer(
              ignored ->
                  operations.loadTable(
                      "testMetalake", "testCatalog", "testSchema", "missingTable", null));
      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
      verify(invocation, never()).proceed();
      verify(tableDispatcher).loadTable(ArgumentMatchers.any());
      Assertions.assertSame(table, created.get());
      Assertions.assertTrue(response.getEntity() instanceof ErrorResponse);
      assertEquals(
          NoSuchTableException.class.getSimpleName(),
          ((ErrorResponse) response.getEntity()).getType());

      verify(mockEventBus, never()).dispatchEvent(ArgumentMatchers.any());
    }
  }

  /**
   * When {@code checkCurrentUser} throws {@link NoSuchMetalakeException}, the 403 is a
   * resource-not-found masquerading as forbidden — no {@link AuthorizationDenialFailureEvent} is
   * dispatched, leaving {@code operationFailureFired} false so that {@code HttpAuditFilter} can
   * emit a generic {@code HttpRequestFailureEvent}.
   */
  @Test
  public void testNoSuchMetalakeExceptionDoesNotDispatchEventAndFlagStaysFalse() throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {

      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(new MockGravitinoAuthorizer());

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenThrow(new NoSuchMetalakeException("Metalake gone does not exist"));

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      EventBus mockEventBus = mock(EventBus.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.eventBus()).thenReturn(mockEventBus);

      GravitinoInterceptionService service = new GravitinoInterceptionService();
      Method testMethod = TestOperations.class.getMethods()[0];
      MethodInterceptor interceptor = service.getMethodInterceptors(testMethod).get(0);

      MethodInvocation invocation = mock(MethodInvocation.class);
      when(invocation.getMethod()).thenReturn(testMethod);
      when(invocation.getArguments()).thenReturn(new Object[] {"gone"});

      Response response = (Response) interceptor.invoke(invocation);

      assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
      // No AuthorizationDenialFailureEvent dispatched — HttpAuditFilter handles this 403
      verify(mockEventBus, never()).dispatchEvent(ArgumentMatchers.any());
      Assertions.assertFalse(
          RequestContext.isOperationFailureFired(),
          "operationFailureFired must stay false so HttpAuditFilter emits the HTTP-level event");
    }
  }

  @Test
  @ResourceLock(Resources.LOCALE)
  public void testArticleOwnerGetUsesLocaleIndependentType() throws Throwable {
    Method method =
        OwnerOperations.class.getMethod(
            "getOwnerForObject", String.class, String.class, String.class);
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.canAccessArticle(any(), ArgumentMatchers.eq("metalake"), any(), any()))
        .thenReturn(true);
    Locale previous = Locale.getDefault();
    try {
      for (Locale locale : List.of(Locale.ROOT, Locale.forLanguageTag("tr-TR"))) {
        Locale.setDefault(locale);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getMethod()).thenReturn(method);
        when(invocation.getArguments())
            .thenReturn(new Object[] {"metalake", "knowledge_base_article", "guide"});
        when(invocation.proceed()).thenReturn(Response.ok().build());
        assertEquals(
            200, invokeWithAuthorizer(authorizer, mock(EventBus.class), invocation).getStatus());
        verify(invocation).proceed();
      }
    } finally {
      Locale.setDefault(previous);
    }
  }

  @Test
  public void testExistingCatalogConnectionAllowsUseCatalogWithoutProposedChanges()
      throws Throwable {
    GravitinoAuthorizer authorizer = catalogConnectionAuthorizer(true, false);

    MethodInvocation noBody = testExistingConnectionInvocation(null);
    Response noBodyResponse = invokeWithAuthorizer(authorizer, mock(EventBus.class), noBody);
    assertEquals(Response.Status.OK.getStatusCode(), noBodyResponse.getStatus());
    verify(noBody).proceed();

    MethodInvocation emptyChanges =
        testExistingConnectionInvocation(new CatalogUpdatesRequest(Collections.emptyList()));
    Response emptyChangesResponse =
        invokeWithAuthorizer(authorizer, mock(EventBus.class), emptyChanges);
    assertEquals(Response.Status.OK.getStatusCode(), emptyChangesResponse.getStatus());
    verify(emptyChanges).proceed();
  }

  @Test
  public void testExistingCatalogConnectionWithProposedChangesDeniesUseCatalog() throws Throwable {
    EventBus eventBus = spy(new EventBus(Collections.emptyList()));
    MethodInvocation invocation = testExistingConnectionInvocation(proposedCatalogChanges());

    Response response =
        invokeWithAuthorizer(catalogConnectionAuthorizer(true, false), eventBus, invocation);

    assertEquals(Response.Status.FORBIDDEN.getStatusCode(), response.getStatus());
    verify(invocation, never()).proceed();
    // The denial event reports the owner expression the executor evaluated, not the default one.
    ArgumentCaptor<AuthorizationDenialFailureEvent> captor =
        ArgumentCaptor.forClass(AuthorizationDenialFailureEvent.class);
    verify(eventBus).dispatchEvent(captor.capture());
    assertEquals(
        TEST_CATALOG_CONNECTION_WITH_CHANGES_AUTHORIZATION_EXPRESSION,
        captor.getValue().expression());
  }

  @Test
  public void testExistingCatalogConnectionWithProposedChangesAllowsCatalogOwner()
      throws Throwable {
    MethodInvocation invocation = testExistingConnectionInvocation(proposedCatalogChanges());

    Response response =
        invokeWithAuthorizer(
            catalogConnectionAuthorizer(false, true), mock(EventBus.class), invocation);

    assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    verify(invocation).proceed();
  }

  public static class TestMetadataObjectTagAssociationOperations {

    @AuthorizationExpression(expression = CAN_ACCESS_METADATA_AND_TAG)
    public Response associateTagValuesForObject(
        @AuthorizationMetadata(type = Entity.EntityType.METALAKE) String metalake,
        @AuthorizationObjectType String type,
        @AuthorizationFullName String fullName,
        @AuthorizationRequest(type = AuthorizationRequest.RequestType.ASSOCIATE_TAG)
            TagValuesAssociateRequest request) {
      return Utils.ok("unused");
    }
  }

  public static class TestTableLoadOperations {

    @AuthorizationExpression(
        expression = LOAD_TABLE_AUTHORIZATION_EXPRESSION,
        allowCheckExistence = PROBE_TABLE_LIKE_AUTHORIZATION_EXPRESSION,
        accessMetadataType = MetadataObject.Type.TABLE)
    public Response loadTable(
        @AuthorizationMetadata(type = Entity.EntityType.METALAKE) String metalake,
        @AuthorizationMetadata(type = Entity.EntityType.CATALOG) String catalog,
        @AuthorizationMetadata(type = Entity.EntityType.SCHEMA) String schema,
        @AuthorizationMetadata(type = Entity.EntityType.TABLE) String table,
        @AuthorizationRequest(type = AuthorizationRequest.RequestType.LOAD_TABLE)
            String requiredPrivileges) {
      return Utils.ok("unused");
    }
  }

  public static class TestOperations {

    @AuthorizationExpression(
        expression = "METALAKE::USE_CATALOG || METALAKE::OWNER",
        accessMetadataType = MetadataObject.Type.METALAKE)
    public Response testMethod(
        @AuthorizationMetadata(type = Entity.EntityType.METALAKE) String metalake) {
      return Utils.ok("ok");
    }
  }

  public static class TestOperationsWithEmptyExpression {

    @AuthorizationExpression(expression = "", accessMetadataType = MetadataObject.Type.METALAKE)
    public Response testMethodWithEmptyExpression(
        @AuthorizationMetadata(type = Entity.EntityType.METALAKE) String metalake) {
      return Utils.ok("success");
    }
  }

  private Method[] permissionMutationMethods() throws NoSuchMethodException {
    return new Method[] {
      PermissionOperations.class.getMethod(
          "grantPrivilegeToRole",
          String.class,
          String.class,
          String.class,
          String.class,
          PrivilegeGrantRequest.class),
      PermissionOperations.class.getMethod(
          "revokePrivilegeFromRole",
          String.class,
          String.class,
          String.class,
          String.class,
          PrivilegeRevokeRequest.class),
      OwnerOperations.class.getMethod(
          "setOwnerForObject", String.class, String.class, String.class, OwnerSetRequest.class)
    };
  }

  private MethodInvocation permissionMutationInvocation(Method method, String type, String fullName)
      throws IOException {
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    boolean owner = method.getDeclaringClass() == OwnerOperations.class;
    Object request =
        owner
            ? new OwnerSetRequest("admin", Owner.Type.USER)
            : JsonUtils.objectMapper()
                .readValue(
                    "{\"privileges\":[{\"name\":\"SELECT_TABLE\",\"condition\":\"ALLOW\"}]}",
                    method.getParameterTypes()[method.getParameterCount() - 1]);
    when(invocation.getArguments())
        .thenReturn(
            owner
                ? new Object[] {"metalake", type, fullName, request}
                : new Object[] {"metalake", "role", type, fullName, request});
    return invocation;
  }

  private MethodInterceptor tableLoadInterceptor() throws NoSuchMethodException {
    Method method =
        TestTableLoadOperations.class.getMethod(
            "loadTable", String.class, String.class, String.class, String.class, String.class);
    return new GravitinoInterceptionService().getMethodInterceptors(method).get(0);
  }

  private MethodInvocation tableLoadInvocation() throws NoSuchMethodException {
    Method method =
        TestTableLoadOperations.class.getMethod(
            "loadTable", String.class, String.class, String.class, String.class, String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(
            new Object[] {"testMetalake", "testCatalog", "testSchema", "missingTable", null});
    return invocation;
  }

  private GravitinoAuthorizer tableProbeAuthorizer() {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(
            ArgumentMatchers.any(),
            ArgumentMatchers.eq("testMetalake"),
            ArgumentMatchers.argThat(
                metadataObject ->
                    metadataObject.type() == MetadataObject.Type.CATALOG
                        && "testCatalog".equals(metadataObject.name())),
            ArgumentMatchers.eq(Privilege.Name.USE_CATALOG),
            ArgumentMatchers.any()))
        .thenReturn(true);
    when(authorizer.authorize(
            ArgumentMatchers.any(),
            ArgumentMatchers.eq("testMetalake"),
            ArgumentMatchers.argThat(
                metadataObject ->
                    metadataObject.type() == MetadataObject.Type.SCHEMA
                        && "testSchema".equals(metadataObject.name())),
            ArgumentMatchers.eq(Privilege.Name.USE_SCHEMA),
            ArgumentMatchers.any()))
        .thenReturn(true);
    when(authorizer.authorize(
            ArgumentMatchers.any(),
            ArgumentMatchers.eq("testMetalake"),
            ArgumentMatchers.argThat(
                metadataObject ->
                    metadataObject.type() == MetadataObject.Type.METALAKE
                        && "testMetalake".equals(metadataObject.name())),
            ArgumentMatchers.eq(Privilege.Name.PROBE_TABLE_LIKE),
            ArgumentMatchers.any()))
        .thenReturn(true);
    return authorizer;
  }

  private MethodInvocation credentialInvocation(String type) throws NoSuchMethodException {
    Method method =
        MetadataObjectCredentialOperations.class.getMethod(
            "getCredentials", String.class, String.class, String.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(
            new Object[] {
              "testMetalake",
              type,
              "catalog".equals(type) ? "testCatalog" : "testCatalog.schema.fileset"
            });
    return invocation;
  }

  private GravitinoAuthorizer credentialAuthorizer(boolean useSecrets, boolean includeSecrets) {
    GravitinoAuthorizer authorizer = catalogConnectionAuthorizer(true, false);
    when(authorizer.authorize(
            any(), any(), any(), ArgumentMatchers.eq(Privilege.Name.USE_SECRETS), any()))
        .thenReturn(useSecrets);
    when(authorizer.authorize(
            any(),
            any(),
            any(),
            ArgumentMatchers.eq(Privilege.Name.INCLUDE_CREDENTIAL_SECRETS),
            any()))
        .thenReturn(includeSecrets);
    return authorizer;
  }

  private CatalogManager credentialCatalogManager(String providers) {
    CatalogCredentialManager credentials = mock(CatalogCredentialManager.class);
    when(credentials.hasOnlyDynamicCredentialProviders())
        .thenReturn(providers.isEmpty() || providers.equals("custom-session"));
    return credentialCatalogManager(credentials);
  }

  private CatalogManager credentialCatalogManager(CatalogCredentialManager credentials) {
    CatalogManager manager = mock(CatalogManager.class);
    BaseCatalog<?> catalog = mock(BaseCatalog.class);
    when(catalog.catalogCredentialManager()).thenReturn(credentials);
    when(manager.doWithCatalog(any(), any()))
        .thenAnswer(
            invocation -> {
              ThrowableFunction<BaseCatalog, ?> operation = invocation.getArgument(1);
              return operation.apply(catalog);
            });
    return manager;
  }

  private Response invokeWithAuthorizer(
      GravitinoAuthorizer authorizer, EventBus eventBus, MethodInvocation invocation)
      throws Throwable {
    return invokeWithAuthorizer(authorizer, eventBus, invocation, null);
  }

  private Response invokeWithAuthorizer(
      GravitinoAuthorizer authorizer,
      EventBus eventBus,
      MethodInvocation invocation,
      @Nullable CatalogManager catalogManager)
      throws Throwable {
    try (MockedStatic<PrincipalUtils> principalUtilsMocked = mockStatic(PrincipalUtils.class);
        MockedStatic<GravitinoAuthorizerProvider> authorizerMocked =
            mockStatic(GravitinoAuthorizerProvider.class);
        MockedStatic<AuthorizationUtils> authUtilsMocked = mockStatic(AuthorizationUtils.class);
        MockedStatic<GravitinoEnv> envMocked = mockStatic(GravitinoEnv.class)) {
      principalUtilsMocked
          .when(PrincipalUtils::getCurrentPrincipal)
          .thenReturn(new UserPrincipal("tester"));
      principalUtilsMocked.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");

      authUtilsMocked
          .when(
              () ->
                  AuthorizationUtils.checkCurrentUser(
                      ArgumentMatchers.any(), ArgumentMatchers.any(), ArgumentMatchers.any()))
          .thenAnswer(ignored -> null);

      GravitinoAuthorizerProvider mockedProvider = mock(GravitinoAuthorizerProvider.class);
      authorizerMocked.when(GravitinoAuthorizerProvider::getInstance).thenReturn(mockedProvider);
      when(mockedProvider.getGravitinoAuthorizer()).thenReturn(authorizer);

      GravitinoEnv mockEnv = mock(GravitinoEnv.class);
      envMocked.when(GravitinoEnv::getInstance).thenReturn(mockEnv);
      when(mockEnv.eventBus()).thenReturn(eventBus);
      when(mockEnv.catalogManager()).thenReturn(catalogManager);

      // Use the real resource method so its annotations drive the authorization executor.
      MethodInterceptor interceptor =
          new GravitinoInterceptionService().getMethodInterceptors(invocation.getMethod()).get(0);
      return (Response) interceptor.invoke(invocation);
    }
  }

  private MethodInvocation testExistingConnectionInvocation(CatalogUpdatesRequest request)
      throws Throwable {
    Method method =
        CatalogOperations.class.getMethod(
            "testExistingConnection", String.class, String.class, CatalogUpdatesRequest.class);
    MethodInvocation invocation = mock(MethodInvocation.class);
    when(invocation.getMethod()).thenReturn(method);
    when(invocation.getArguments())
        .thenReturn(new Object[] {"testMetalake", "testCatalog", request});
    when(invocation.proceed()).thenReturn(Utils.ok("ok"));
    return invocation;
  }

  private CatalogUpdatesRequest proposedCatalogChanges() {
    return new CatalogUpdatesRequest(
        ImmutableList.of(new CatalogUpdateRequest.SetCatalogPropertyRequest("key", "value")));
  }

  private GravitinoAuthorizer catalogConnectionAuthorizer(boolean useCatalog, boolean owner) {
    GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    when(authorizer.authorize(
            ArgumentMatchers.any(),
            ArgumentMatchers.eq("testMetalake"),
            ArgumentMatchers.argThat(
                metadataObject ->
                    metadataObject != null
                        && metadataObject.type() == MetadataObject.Type.CATALOG
                        && "testCatalog".equals(metadataObject.name())),
            ArgumentMatchers.eq(Privilege.Name.USE_CATALOG),
            ArgumentMatchers.any()))
        .thenReturn(useCatalog);
    when(authorizer.isOwner(
            ArgumentMatchers.any(),
            ArgumentMatchers.eq("testMetalake"),
            ArgumentMatchers.argThat(
                metadataObject ->
                    metadataObject != null
                        && metadataObject.type() == MetadataObject.Type.CATALOG
                        && "testCatalog".equals(metadataObject.name())),
            ArgumentMatchers.any()))
        .thenReturn(owner);
    return authorizer;
  }

  private static class TesterRequestMocks implements AutoCloseable {
    private final MockedStatic<PrincipalUtils> principals = mockStatic(PrincipalUtils.class);
    private final MockedStatic<GravitinoAuthorizerProvider> providers =
        mockStatic(GravitinoAuthorizerProvider.class);
    private final MockedStatic<AuthorizationUtils> authorizationUtils =
        mockStatic(AuthorizationUtils.class);
    private final MockedStatic<GravitinoEnv> environments = mockStatic(GravitinoEnv.class);
    private final GravitinoAuthorizer authorizer = mock(GravitinoAuthorizer.class);
    private final GravitinoEnv env = mock(GravitinoEnv.class);

    private TesterRequestMocks() {
      principals.when(PrincipalUtils::getCurrentPrincipal).thenReturn(new UserPrincipal("tester"));
      principals.when(PrincipalUtils::getCurrentUserName).thenReturn("tester");
      GravitinoAuthorizerProvider provider = mock(GravitinoAuthorizerProvider.class);
      providers.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
      authorizationUtils
          .when(() -> AuthorizationUtils.checkCurrentUser(any(), any(), any()))
          .thenAnswer(invocation -> null);
      environments.when(GravitinoEnv::getInstance).thenReturn(env);
      when(env.eventBus()).thenReturn(mock(EventBus.class));
    }

    @Override
    public void close() {
      environments.close();
      authorizationUtils.close();
      providers.close();
      principals.close();
    }
  }

  private static class MockGravitinoAuthorizer implements GravitinoAuthorizer {

    @Override
    public void initialize() {}

    @Override
    public boolean authorize(
        Principal principal,
        String metalake,
        MetadataObject metadataObject,
        Privilege.Name privilege,
        AuthorizationRequestContext requestContext) {
      return "tester".equals(principal.getName())
          && "testMetalake".equals(metalake)
          && metadataObject.type() == MetadataObject.Type.METALAKE
          && privilege == Privilege.Name.USE_CATALOG;
    }

    @Override
    public boolean deny(
        Principal principal,
        String metalake,
        MetadataObject metadataObject,
        Privilege.Name privilege,
        AuthorizationRequestContext requestContext) {
      return false;
    }

    @Override
    public boolean isOwner(
        Principal principal,
        String metalake,
        MetadataObject metadataObject,
        AuthorizationRequestContext requestContext) {
      return false;
    }

    @Override
    public boolean isServiceAdmin() {
      return false;
    }

    @Override
    public boolean isSelf(
        Entity.EntityType type,
        NameIdentifier nameIdentifier,
        AuthorizationRequestContext requestContext) {
      return true;
    }

    @Override
    public boolean isMetalakeUser(String metalake, AuthorizationRequestContext requestContext) {
      return true;
    }

    @Override
    public boolean hasSetOwnerPermission(
        String metalake, String type, String fullName, AuthorizationRequestContext requestContext) {
      return true;
    }

    @Override
    public boolean hasMetadataPrivilegePermission(
        String metalake, String type, String fullName, AuthorizationRequestContext requestContext) {
      return true;
    }

    @Override
    public void handleRolePrivilegeChange(Long roleId) {}

    @Override
    public void handleMetadataOwnerChange(
        String metalake, Long oldOwnerId, NameIdentifier nameIdentifier, Entity.EntityType type) {}

    @Override
    public void close() throws IOException {}
  }

  private static class CaptureAppender extends AbstractAppender {
    private final List<LogEvent> events = new CopyOnWriteArrayList<>();

    CaptureAppender(String name) {
      super(name, null, PatternLayout.createDefaultLayout(), true, null);
    }

    @Override
    public void append(LogEvent event) {
      events.add(event.toImmutable());
    }

    List<LogEvent> getEvents() {
      return events;
    }
  }
}
