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
package org.apache.gravitino.hook;

import static org.apache.gravitino.semantic.SemanticModelTestUtils.sources;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerDispatcher;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.catalog.CatalogTestUtils;
import org.apache.gravitino.catalog.SemanticModelDispatcher;
import org.apache.gravitino.catalog.SemanticModelNormalizeDispatcher;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestSemanticModelHookDispatcher {

  private static final NameIdentifier IDENT =
      NameIdentifier.of("metalake1", "catalog1", "schema1", "sales_model");

  @Test
  public void testMetricDiscoveryForwardsBothModes() {
    SemanticModelDispatcher delegate = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelHookDispatcher hook = new SemanticModelHookDispatcher(delegate, () -> null);
    NameIdentifier[] names = {
      NameIdentifier.of(
          Namespace.of(
              IDENT.namespace().level(0),
              IDENT.namespace().level(1),
              IDENT.namespace().level(2),
              IDENT.name()),
          "metric")
    };
    SemanticModelMetric[] infos = {Mockito.mock(SemanticModelMetric.class)};
    Mockito.when(delegate.listMetrics(IDENT.namespace())).thenReturn(names);
    Mockito.when(delegate.listMetricInfos(IDENT.namespace())).thenReturn(infos);
    assertSame(names, hook.listMetrics(IDENT.namespace()));
    assertSame(infos, hook.listMetricInfos(IDENT.namespace()));
    Mockito.verify(delegate).listMetrics(IDENT.namespace());
    Mockito.verify(delegate).listMetricInfos(IDENT.namespace());
    Mockito.verifyNoMoreInteractions(delegate);
  }

  @Test
  public void testCreateSemanticModelSetsCreatorAsOwner() throws Exception {
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object originalOwnerDispatcher = FieldUtils.readField(env, "ownerDispatcher", true);
    Object originalCatalogManager = FieldUtils.readField(env, "catalogManager", true);

    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelDefinition definition = Mockito.mock(SemanticModelDefinition.class);
    SemanticModel created = Mockito.mock(SemanticModel.class);
    Mockito.when(created.name()).thenReturn("sales_model");
    Mockito.when(
            dispatcher.createSemanticModel(eq(IDENT), eq("comment"), eq(definition), any(), any()))
        .thenReturn(created);

    OwnerDispatcher ownerDispatcher = Mockito.mock(OwnerDispatcher.class);

    FieldUtils.writeField(env, "ownerDispatcher", ownerDispatcher, true);
    FieldUtils.writeField(env, "catalogManager", mockCatalogManager(Capability.DEFAULT), true);
    try {
      SemanticModelHookDispatcher hook =
          new SemanticModelHookDispatcher(dispatcher, env::ownerDispatcher);
      SemanticModel result =
          hook.createSemanticModel(
              IDENT, "comment", definition, ImmutableMap.of(), sources(definition));

      assertSame(created, result);

      ArgumentCaptor<MetadataObject> captor = ArgumentCaptor.forClass(MetadataObject.class);
      Mockito.verify(ownerDispatcher)
          .setOwner(
              eq("metalake1"),
              captor.capture(),
              eq(AuthConstants.ANONYMOUS_USER),
              eq(Owner.Type.USER));
      assertEquals(MetadataObject.Type.SEMANTIC_MODEL, captor.getValue().type());
      assertEquals("catalog1.schema1.sales_model", captor.getValue().fullName());
    } finally {
      FieldUtils.writeField(env, "ownerDispatcher", originalOwnerDispatcher, true);
      FieldUtils.writeField(env, "catalogManager", originalCatalogManager, true);
    }
  }

  @Test
  public void testImportUsesItsOwnHookAndSetsCreatorAsOwner() {
    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelDefinition definition = Mockito.mock(SemanticModelDefinition.class);
    SemanticModel imported = Mockito.mock(SemanticModel.class);
    ImmutableMap<String, String> properties = ImmutableMap.of("domain", "sales");
    Mockito.when(
            dispatcher.importSemanticModel(
                IDENT, "comment", definition, properties, sources(definition)))
        .thenReturn(imported);
    OwnerDispatcher ownerDispatcher = Mockito.mock(OwnerDispatcher.class);
    SemanticModelHookDispatcher hook =
        new SemanticModelHookDispatcher(dispatcher, () -> ownerDispatcher);

    assertSame(
        imported,
        hook.importSemanticModel(IDENT, "comment", definition, properties, sources(definition)));

    InOrder order = Mockito.inOrder(dispatcher, ownerDispatcher);
    order
        .verify(dispatcher)
        .importSemanticModel(IDENT, "comment", definition, properties, sources(definition));
    ArgumentCaptor<MetadataObject> object = ArgumentCaptor.forClass(MetadataObject.class);
    order
        .verify(ownerDispatcher)
        .setOwner(
            eq("metalake1"),
            object.capture(),
            eq(AuthConstants.ANONYMOUS_USER),
            eq(Owner.Type.USER));
    assertEquals("catalog1.schema1.sales_model", object.getValue().fullName());
    assertEquals(MetadataObject.Type.SEMANTIC_MODEL, object.getValue().type());
    Mockito.verifyNoMoreInteractions(dispatcher, ownerDispatcher);
  }

  @Test
  public void testCreateSemanticModelSetsOwnerWithNormalizedIdentifier() throws Exception {
    // The NormalizeDispatcher case-folds the parent schema against the catalog capability while
    // keeping the Gravitino-owned model name, so the owner must be attached to that same
    // identifier.
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object originalOwnerDispatcher = FieldUtils.readField(env, "ownerDispatcher", true);
    Object originalCatalogManager = FieldUtils.readField(env, "catalogManager", true);

    NameIdentifier ident = NameIdentifier.of("metalake1", "catalog1", "SCHEMA_NORM", "Sales_Model");
    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelDefinition definition = Mockito.mock(SemanticModelDefinition.class);
    SemanticModel created = Mockito.mock(SemanticModel.class);
    Mockito.when(created.name()).thenReturn("Sales_Model");
    Mockito.when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(created);

    OwnerDispatcher ownerDispatcher = Mockito.mock(OwnerDispatcher.class);

    FieldUtils.writeField(env, "ownerDispatcher", ownerDispatcher, true);
    FieldUtils.writeField(
        env, "catalogManager", mockCatalogManager(new CaseInsensitiveCapability()), true);
    try {
      SemanticModelHookDispatcher hook =
          new SemanticModelHookDispatcher(dispatcher, env::ownerDispatcher);
      new SemanticModelNormalizeDispatcher(hook, env.catalogManager())
          .createSemanticModel(
              ident, "comment", definition, ImmutableMap.of(), sources(definition));

      ArgumentCaptor<MetadataObject> captor = ArgumentCaptor.forClass(MetadataObject.class);
      Mockito.verify(ownerDispatcher)
          .setOwner(eq("metalake1"), captor.capture(), any(), eq(Owner.Type.USER));
      assertEquals(
          "catalog1.schema_norm",
          captor.getValue().parent(),
          "The schema component must be lowercased by the catalog capability");
      assertEquals(
          "Sales_Model",
          captor.getValue().name(),
          "The Semantic Model name is Gravitino-owned and must not be case-folded by the catalog");
    } finally {
      FieldUtils.writeField(env, "ownerDispatcher", originalOwnerDispatcher, true);
      FieldUtils.writeField(env, "catalogManager", originalCatalogManager, true);
    }
  }

  @Test
  public void testCreateSemanticModelSucceedsWhenOwnerDispatcherIsDisabled() throws Exception {
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object originalOwnerDispatcher = FieldUtils.readField(env, "ownerDispatcher", true);

    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelDefinition definition = Mockito.mock(SemanticModelDefinition.class);
    SemanticModel created = Mockito.mock(SemanticModel.class);
    Mockito.when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(created);

    FieldUtils.writeField(env, "ownerDispatcher", null, true);
    try {
      SemanticModelHookDispatcher hook =
          new SemanticModelHookDispatcher(dispatcher, env::ownerDispatcher);
      SemanticModel result =
          hook.createSemanticModel(
              IDENT, "comment", definition, ImmutableMap.of(), sources(definition));

      assertSame(created, result);
      Mockito.verify(dispatcher)
          .createSemanticModel(
              IDENT, "comment", definition, ImmutableMap.of(), sources(definition));
    } finally {
      FieldUtils.writeField(env, "ownerDispatcher", originalOwnerDispatcher, true);
    }
  }

  @Test
  public void testCreateSemanticModelThrowsWhenSetOwnerFails() throws Exception {
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object originalOwnerDispatcher = FieldUtils.readField(env, "ownerDispatcher", true);
    Object originalCatalogManager = FieldUtils.readField(env, "catalogManager", true);

    OwnerDispatcher ownerDispatcher = Mockito.mock(OwnerDispatcher.class);
    Mockito.doThrow(new RuntimeException("Set owner failed"))
        .when(ownerDispatcher)
        .setOwner(any(), any(), any(), any());

    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModelDefinition definition = Mockito.mock(SemanticModelDefinition.class);
    SemanticModel created = Mockito.mock(SemanticModel.class);
    Mockito.when(created.name()).thenReturn("sales_model");
    Mockito.when(dispatcher.createSemanticModel(any(), any(), any(), any(), any()))
        .thenReturn(created);

    FieldUtils.writeField(env, "ownerDispatcher", ownerDispatcher, true);
    FieldUtils.writeField(env, "catalogManager", mockCatalogManager(Capability.DEFAULT), true);
    try {
      SemanticModelHookDispatcher hook =
          new SemanticModelHookDispatcher(dispatcher, env::ownerDispatcher);
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  hook.createSemanticModel(
                      IDENT, "comment", definition, ImmutableMap.of(), sources(definition)));
      assertEquals("Set owner failed", thrown.getMessage());
    } finally {
      FieldUtils.writeField(env, "ownerDispatcher", originalOwnerDispatcher, true);
      FieldUtils.writeField(env, "catalogManager", originalCatalogManager, true);
    }
  }

  @Test
  public void testNonCreateOperationsDelegateWithoutOwnerChanges() throws Exception {
    GravitinoEnv env = GravitinoEnv.getInstance();
    Object originalOwnerDispatcher = FieldUtils.readField(env, "ownerDispatcher", true);

    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    SemanticModel loaded = Mockito.mock(SemanticModel.class);
    SemanticModel altered = Mockito.mock(SemanticModel.class);
    Mockito.when(altered.name()).thenReturn("renamed_model");
    NameIdentifier[] listed = new NameIdentifier[] {IDENT};
    SemanticModelChange change = SemanticModelChange.rename("renamed_model");

    Namespace namespace = Namespace.of("metalake1", "catalog1", "schema1");
    Mockito.when(dispatcher.listSemanticModels(namespace)).thenReturn(listed);
    Mockito.when(dispatcher.loadSemanticModel(IDENT)).thenReturn(loaded);
    Mockito.when(
            dispatcher.alterSemanticModel(
                IDENT, null, SemanticModelSourceUpdate.preserve(), change))
        .thenReturn(altered);
    Mockito.when(dispatcher.dropSemanticModel(IDENT)).thenReturn(true);
    Mockito.when(dispatcher.semanticModelExists(IDENT)).thenReturn(true);

    OwnerDispatcher ownerDispatcher = Mockito.mock(OwnerDispatcher.class);
    FieldUtils.writeField(env, "ownerDispatcher", ownerDispatcher, true);
    try {
      SemanticModelHookDispatcher hook =
          new SemanticModelHookDispatcher(dispatcher, env::ownerDispatcher);

      assertSame(listed, hook.listSemanticModels(namespace));
      assertSame(loaded, hook.loadSemanticModel(IDENT));
      assertSame(
          altered, hook.alterSemanticModel(IDENT, SemanticModelSourceUpdate.preserve(), change));
      assertTrue(hook.dropSemanticModel(IDENT));
      assertTrue(hook.semanticModelExists(IDENT));

      Mockito.verifyNoInteractions(ownerDispatcher);
    } finally {
      FieldUtils.writeField(env, "ownerDispatcher", originalOwnerDispatcher, true);
    }
  }

  @Test
  public void testFailedMutationsAndNonRenameChangesDoNotInvalidateCache() {
    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    GravitinoAuthorizer authorizer = Mockito.mock(GravitinoAuthorizer.class);
    GravitinoEnv env = Mockito.mock(GravitinoEnv.class);
    Mockito.when(env.gravitinoAuthorizer()).thenReturn(authorizer);
    SemanticModelChange rename = SemanticModelChange.rename("renamed");
    Mockito.when(
            dispatcher.alterSemanticModel(
                IDENT, null, SemanticModelSourceUpdate.preserve(), rename))
        .thenThrow(new IllegalArgumentException("rejected"));
    try (MockedStatic<GravitinoEnv> mocked = Mockito.mockStatic(GravitinoEnv.class)) {
      mocked.when(GravitinoEnv::getInstance).thenReturn(env);
      SemanticModelHookDispatcher hook = new SemanticModelHookDispatcher(dispatcher, () -> null);
      assertThrows(
          IllegalArgumentException.class,
          () -> hook.alterSemanticModel(IDENT, SemanticModelSourceUpdate.preserve(), rename));
      hook.alterSemanticModel(
          IDENT,
          SemanticModelSourceUpdate.preserve(),
          SemanticModelChange.setProperty("key", "value"));
      Mockito.when(dispatcher.dropSemanticModel(IDENT)).thenReturn(false);
      assertFalse(hook.dropSemanticModel(IDENT));
      Mockito.verifyNoInteractions(authorizer);
    }
  }

  @Test
  public void testMoveInvalidatesSourceAndTargetIdentifiers() {
    SemanticModelDispatcher dispatcher = Mockito.mock(SemanticModelDispatcher.class);
    GravitinoAuthorizer authorizer = Mockito.mock(GravitinoAuthorizer.class);
    GravitinoEnv env = Mockito.mock(GravitinoEnv.class);
    Mockito.when(env.gravitinoAuthorizer()).thenReturn(authorizer);
    SemanticModel moved = Mockito.mock(SemanticModel.class);
    Mockito.when(moved.name()).thenReturn("moved");
    SemanticModelChange move = SemanticModelChange.rename("moved", "target");
    Mockito.when(
            dispatcher.alterSemanticModel(IDENT, null, SemanticModelSourceUpdate.preserve(), move))
        .thenReturn(moved);
    try (MockedStatic<GravitinoEnv> mocked = Mockito.mockStatic(GravitinoEnv.class)) {
      mocked.when(GravitinoEnv::getInstance).thenReturn(env);
      SemanticModelHookDispatcher hook = new SemanticModelHookDispatcher(dispatcher, () -> null);

      assertSame(moved, hook.alterSemanticModel(IDENT, SemanticModelSourceUpdate.preserve(), move));

      Mockito.verify(authorizer)
          .handleEntityNameIdMappingChange(
              IDENT.namespace().level(0), IDENT, Entity.EntityType.SEMANTIC_MODEL);
      Mockito.verify(authorizer)
          .handleEntityNameIdMappingChange(
              IDENT.namespace().level(0),
              NameIdentifier.of(
                  IDENT.namespace().level(0), IDENT.namespace().level(1), "target", "moved"),
              Entity.EntityType.SEMANTIC_MODEL);
    }
  }

  private static CatalogManager mockCatalogManager(Capability capability) throws Exception {
    CatalogManager catalogManager = Mockito.mock(CatalogManager.class);
    BaseCatalog<?> catalog = Mockito.mock(BaseCatalog.class);
    Mockito.when(catalog.capability()).thenReturn(capability);
    CatalogTestUtils.mockDoWithCatalog(catalogManager, catalog);
    return catalogManager;
  }

  private static class CaseInsensitiveCapability implements Capability {
    @Override
    public CapabilityResult caseSensitiveOnName(Scope scope) {
      return CapabilityResult.unsupported("case-insensitive");
    }
  }
}
