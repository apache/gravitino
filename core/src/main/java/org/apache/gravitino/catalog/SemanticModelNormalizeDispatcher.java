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
package org.apache.gravitino.catalog;

import static org.apache.gravitino.catalog.CapabilityHelpers.applyCapabilities;
import static org.apache.gravitino.catalog.CapabilityHelpers.applyCapabilitiesOnName;
import static org.apache.gravitino.catalog.CapabilityHelpers.applyCaseSensitive;
import static org.apache.gravitino.catalog.CapabilityHelpers.resolvePhysicalTableName;
import static org.apache.gravitino.catalog.CapabilityHelpers.withCapability;

import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;

/** Normalizes Semantic Model parents while retaining Gravitino-owned model naming rules. */
public class SemanticModelNormalizeDispatcher implements SemanticModelDispatcher {

  private final SemanticModelDispatcher dispatcher;
  private final CatalogManager catalogManager;

  /**
   * Creates a Semantic Model normalization dispatcher.
   *
   * @param dispatcher The underlying dispatcher.
   * @param catalogManager The catalog manager used to load parent naming capabilities.
   */
  public SemanticModelNormalizeDispatcher(
      SemanticModelDispatcher dispatcher, CatalogManager catalogManager) {
    this.dispatcher = dispatcher;
    this.catalogManager = catalogManager;
  }

  @Override
  public NameIdentifier[] listSemanticModelDatasets(
      NameIdentifier source, Entity.EntityType sourceType) {
    Preconditions.checkArgument(
        sourceType == Entity.EntityType.TABLE || sourceType == Entity.EntityType.VIEW,
        "Source must be a table or View");
    Capability.Scope scope =
        sourceType == Entity.EntityType.TABLE ? Capability.Scope.TABLE : Capability.Scope.VIEW;
    NameIdentifier normalized =
        withCapability(
            source, catalogManager, capability -> applyCaseSensitive(source, scope, capability));
    if (sourceType == Entity.EntityType.TABLE) {
      normalized = resolvePhysicalTableName(normalized, catalogManager);
    }
    return dispatcher.listSemanticModelDatasets(normalized, sourceType);
  }

  @Override
  public NameIdentifier[] listSemanticModels(Namespace namespace) throws NoSuchSchemaException {
    return dispatcher.listSemanticModels(normalizeParentForLookup(namespace));
  }

  @Override
  public NameIdentifier[] listMetrics(Namespace namespace) throws NoSuchSchemaException {
    return dispatcher.listMetrics(normalizeParentForLookup(namespace));
  }

  @Override
  public SemanticModelMetric[] listMetricInfos(Namespace namespace) throws NoSuchSchemaException {
    return dispatcher.listMetricInfos(normalizeParentForLookup(namespace));
  }

  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident) throws NoSuchSemanticModelException {
    return dispatcher.loadSemanticModel(normalizeForLookup(ident));
  }

  @Override
  public boolean semanticModelExists(NameIdentifier ident) {
    return dispatcher.semanticModelExists(normalizeForLookup(ident));
  }

  @Override
  public SemanticModel loadSemanticModelRevision(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      Consumer<SemanticModelRevision> checkVisibility) {
    return dispatcher.loadSemanticModelRevision(
        normalizeForLookup(ident), selector, checkVisibility);
  }

  @Override
  public SemanticModelSourceBindings loadSemanticModelSourceBindings(NameIdentifier ident)
      throws NoSuchSemanticModelException {
    return dispatcher.loadSemanticModelSourceBindings(normalizeForLookup(ident));
  }

  @Override
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident) {
    return dispatcher.listSemanticModelRevisions(normalizeForLookup(ident));
  }

  @Override
  public SemanticModel publishSemanticModelRevision(
      NameIdentifier ident, int revision, String principal) {
    return dispatcher.publishSemanticModelRevision(normalizeForLookup(ident), revision, principal);
  }

  @Override
  public SemanticModel createSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate)
      throws NoSuchSchemaException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException {
    return dispatcher.createSemanticModel(
        normalizeForCreate(ident), comment, definition, properties, sourceUpdate);
  }

  @Override
  public SemanticModel importSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate) {
    return dispatcher.importSemanticModel(
        normalizeForCreate(ident), comment, definition, properties, sourceUpdate);
  }

  @Override
  public SemanticModelExport exportSemanticModel(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      OssieFormat format,
      Consumer<SemanticModelRevision> checkVisibility) {
    return dispatcher.exportSemanticModel(
        normalizeForLookup(ident), selector, format, checkVisibility);
  }

  @Override
  public SemanticModel alterSemanticModel(
      NameIdentifier ident,
      @Nullable Integer expectedRevision,
      SemanticModelSourceUpdate sourceUpdate,
      SemanticModelChange... changes)
      throws NoSuchSemanticModelException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException {
    Preconditions.checkArgument(
        changes != null && changes.length > 0, "At least one change is required");
    NameIdentifier normalizedIdent = normalizeForLookup(ident);
    SemanticModelChange[] normalizedChanges =
        Arrays.stream(changes)
            .map(change -> normalizeChange(normalizedIdent.namespace(), change))
            .toArray(SemanticModelChange[]::new);
    return dispatcher.alterSemanticModel(
        normalizedIdent, expectedRevision, sourceUpdate, normalizedChanges);
  }

  @Override
  public boolean dropSemanticModel(NameIdentifier ident) {
    return dispatcher.dropSemanticModel(normalizeForLookup(ident));
  }

  private Namespace normalizeParentForLookup(Namespace namespace) {
    return withCapability(
        NameIdentifier.of(namespace.levels()),
        catalogManager,
        capability -> applyCaseSensitive(namespace, Capability.Scope.SEMANTIC_MODEL, capability));
  }

  private NameIdentifier normalizeForLookup(NameIdentifier ident) {
    return NameIdentifier.of(normalizeParentForLookup(ident.namespace()), ident.name());
  }

  private NameIdentifier normalizeForCreate(NameIdentifier ident) {
    Namespace namespace =
        withCapability(
            ident,
            catalogManager,
            capability ->
                applyCapabilities(ident.namespace(), Capability.Scope.SEMANTIC_MODEL, capability));
    return NameIdentifier.of(namespace, normalizeSemanticModelName(ident.name()));
  }

  private SemanticModelChange normalizeChange(Namespace namespace, SemanticModelChange change) {
    if (change instanceof SemanticModelChange.RenameSemanticModel) {
      SemanticModelChange.RenameSemanticModel rename =
          (SemanticModelChange.RenameSemanticModel) change;
      String newName = normalizeSemanticModelName(rename.getNewName());
      // A target equal to the current schema is a plain rename after case normalization.
      String newSchemaName =
          rename
              .getNewSchemaName()
              .map(
                  schema ->
                      normalizeParentForLookup(
                              Namespace.of(namespace.level(0), namespace.level(1), schema))
                          .level(2))
              .filter(schema -> !schema.equals(namespace.level(2)))
              .orElse(null);
      return SemanticModelChange.rename(newName, newSchemaName);
    }
    return change;
  }

  private String normalizeSemanticModelName(String name) {
    return applyCapabilitiesOnName(Capability.Scope.SEMANTIC_MODEL, name, Capability.DEFAULT);
  }
}
