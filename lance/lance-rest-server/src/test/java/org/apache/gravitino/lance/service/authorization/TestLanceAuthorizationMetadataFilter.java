/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.lance.service.authorization;

import java.util.List;
import java.util.Optional;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.lance.common.ops.LanceMetadataFilter.TableSecretAccess;
import org.apache.gravitino.meta.EntityIdResolver;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestLanceAuthorizationMetadataFilter {

  @Test
  public void testCanUseSecretsChecksCatalogSchemaAndTable() {
    LanceAuthorizationMetadataFilter filter = new LanceAuthorizationMetadataFilter("metalake");
    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofCatalog("metalake", "cat"),
                      Entity.EntityType.CATALOG,
                      AuthorizationExpressionConstants.FILTER_USE_SECRET_AUTHORIZATION_EXPRESSION))
          .thenReturn(true);
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofSchema("metalake", "cat", "sch"),
                      Entity.EntityType.SCHEMA,
                      AuthorizationExpressionConstants.FILTER_USE_SECRET_AUTHORIZATION_EXPRESSION))
          .thenReturn(false);
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofTable("metalake", "cat", "sch", "tbl"),
                      Entity.EntityType.TABLE,
                      AuthorizationExpressionConstants.FILTER_USE_SECRET_AUTHORIZATION_EXPRESSION))
          .thenReturn(true);

      Assertions.assertTrue(filter.canUseSecrets(Entity.EntityType.CATALOG, "cat"));
      Assertions.assertFalse(filter.canUseSecrets(Entity.EntityType.SCHEMA, "cat", "sch"));
      Assertions.assertTrue(filter.canUseSecrets(Entity.EntityType.TABLE, "cat", "sch", "tbl"));
    }
  }

  @Test
  public void testCanIncludeCredentialSecretsChecksCatalogSchemaAndTable() {
    LanceAuthorizationMetadataFilter filter = new LanceAuthorizationMetadataFilter("metalake");
    String expr =
        AuthorizationExpressionConstants.FILTER_INCLUDE_CREDENTIAL_SECRETS_AUTHORIZATION_EXPRESSION;
    try (MockedStatic<MetadataAuthzHelper> helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofCatalog("metalake", "cat"),
                      Entity.EntityType.CATALOG,
                      expr))
          .thenReturn(false);
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofSchema("metalake", "cat", "sch"),
                      Entity.EntityType.SCHEMA,
                      expr))
          .thenReturn(true);
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      NameIdentifierUtil.ofTable("metalake", "cat", "sch", "tbl"),
                      Entity.EntityType.TABLE,
                      expr))
          .thenReturn(true);

      Assertions.assertFalse(filter.canIncludeCredentialSecrets(Entity.EntityType.CATALOG, "cat"));
      Assertions.assertTrue(
          filter.canIncludeCredentialSecrets(Entity.EntityType.SCHEMA, "cat", "sch"));
      Assertions.assertTrue(
          filter.canIncludeCredentialSecrets(Entity.EntityType.TABLE, "cat", "sch", "tbl"));
    }
  }

  @Test
  void testTableSecretChecksUseRegistrationAndParentIds() {
    var identifier = NameIdentifierUtil.ofTable("metalake", "cat", "sch", "tbl");
    var resolver = Mockito.mock(EntityIdResolver.class);
    var provider = Mockito.mock(GravitinoAuthorizerProvider.class);
    var authorizer = Mockito.mock(GravitinoAuthorizer.class);
    Mockito.when(provider.getGravitinoAuthorizer()).thenReturn(authorizer);
    Mockito.when(authorizer.supportsResolvedTargetAuthorization()).thenReturn(true);
    Mockito.when(resolver.getEntityIds(identifier, Entity.EntityType.TABLE))
        .thenReturn(new NamespacedEntityId(40, 10, 20, 30));
    var filter = new LanceAuthorizationMetadataFilter("metalake", resolver);
    var table = MetadataObjects.of(List.of("cat", "sch", "tbl"), MetadataObject.Type.TABLE);
    var schema = MetadataObjects.of("cat", "sch", MetadataObject.Type.SCHEMA);
    var catalog = MetadataObjects.of(null, "cat", MetadataObject.Type.CATALOG);
    var metalake = MetadataObjects.of(null, "metalake", MetadataObject.Type.METALAKE);

    try (var providerStatic = Mockito.mockStatic(GravitinoAuthorizerProvider.class);
        var helper = Mockito.mockStatic(MetadataAuthzHelper.class)) {
      providerStatic.when(GravitinoAuthorizerProvider::getInstance).thenReturn(provider);
      Assertions.assertEquals(
          TableSecretAccess.NONE, filter.tableSecretAccess("cat", "sch", "tbl", 39));
      helper.verifyNoInteractions();
      helper
          .when(
              () ->
                  MetadataAuthzHelper.checkAccess(
                      Mockito.eq(identifier), Mockito.eq(Entity.EntityType.TABLE),
                      Mockito.anyString(), Mockito.any(AuthorizationRequestContext.class)))
          .thenAnswer(
              invocation -> {
                AuthorizationRequestContext context = invocation.getArgument(3);
                var observed = context.targetIdResolver("metalake");
                Assertions.assertNotNull(observed);
                Assertions.assertEquals(Optional.of(40L), observed.apply(table));
                Assertions.assertEquals(Optional.of(30L), observed.apply(schema));
                Assertions.assertEquals(Optional.of(20L), observed.apply(catalog));
                Assertions.assertEquals(Optional.of(10L), observed.apply(metalake));
                return true;
              });
      Assertions.assertEquals(
          TableSecretAccess.ALL, filter.tableSecretAccess("cat", "sch", "tbl", 40));
      helper.verify(
          () ->
              MetadataAuthzHelper.checkAccess(
                  Mockito.eq(identifier), Mockito.eq(Entity.EntityType.TABLE),
                  Mockito.anyString(), Mockito.any(AuthorizationRequestContext.class)),
          Mockito.times(3));
      Mockito.when(authorizer.supportsResolvedTargetAuthorization()).thenReturn(false);
      Assertions.assertEquals(
          TableSecretAccess.NONE, filter.tableSecretAccess("cat", "sch", "tbl", 40));
      helper.verifyNoMoreInteractions();
    }
  }

  @Test
  public void testUnsupportedEntityTypeRejected() {
    LanceAuthorizationMetadataFilter filter = new LanceAuthorizationMetadataFilter("metalake");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> filter.canUseSecrets(Entity.EntityType.FILESET, "cat", "sch", "fs"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> filter.canIncludeCredentialSecrets(Entity.EntityType.METALAKE, "metalake"));
  }
}
