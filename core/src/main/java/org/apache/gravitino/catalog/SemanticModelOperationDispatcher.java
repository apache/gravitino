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

import static org.apache.gravitino.catalog.PropertiesMetadataHelpers.validatePropertyForAlter;
import static org.apache.gravitino.catalog.PropertiesMetadataHelpers.validatePropertyForCreate;
import static org.apache.gravitino.semantic.SemanticModel.PROPERTY_OSSIE_VERSION;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationQuery;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.meta.SemanticModelDatasetListing;
import org.apache.gravitino.secret.SecretManager;
import org.apache.gravitino.semantic.OssieDocumentConverter;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelPropertiesMetadata;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/** Dispatches always-managed Semantic Model operations to Gravitino's EntityStore. */
public class SemanticModelOperationDispatcher extends OperationDispatcher
    implements SemanticModelDispatcher {

  private static final SemanticModelPropertiesMetadata PROPERTIES_METADATA =
      new SemanticModelPropertiesMetadata();

  private final CatalogManager catalogManager;
  private final SchemaDispatcher schemaDispatcher;
  private final ManagedSemanticModelOperations managedOperations;

  /**
   * Creates a Semantic Model operation dispatcher.
   *
   * @param catalogManager The catalog manager.
   * @param schemaDispatcher The schema operation dispatcher used for parent validation.
   * @param store The EntityStore used for Semantic Model persistence.
   * @param idGenerator The stable entity ID generator.
   * @param secretManager The secret manager required by the operation dispatcher base class.
   */
  public SemanticModelOperationDispatcher(
      CatalogManager catalogManager,
      SchemaDispatcher schemaDispatcher,
      EntityStore store,
      IdGenerator idGenerator,
      SecretManager secretManager) {
    super(catalogManager, store, idGenerator, secretManager);
    this.catalogManager = catalogManager;
    this.schemaDispatcher = schemaDispatcher;
    this.managedOperations =
        new ManagedSemanticModelOperations(
            store,
            idGenerator,
            (ident, definition) -> SemanticModelValidator.validateDefinition(definition));
  }

  @Override
  public NameIdentifier[] listSemanticModelDatasets(
      NameIdentifier source, Entity.EntityType sourceType) {
    Preconditions.checkArgument(
        sourceType == Entity.EntityType.TABLE || sourceType == Entity.EntityType.VIEW,
        "Source must be a table or View");
    MetadataObjectUtil.checkMetadataObject(
        source.namespace().level(0), NameIdentifierUtil.toMetadataObject(source, sourceType));
    try {
      List<SemanticModelDatasetListing> models =
          store
              .relationOperations()
              .listEntitiesByRelation(
                  RelationQuery.of(
                      SupportsRelationOperations.Type.SEMANTIC_MODEL_SOURCE_REL,
                      source,
                      sourceType,
                      false,
                      null));
      return models.stream()
          .flatMap(
              model ->
                  model.datasets().stream()
                      .map(
                          dataset ->
                              NameIdentifier.of(
                                  Namespace.of(
                                      ArrayUtils.add(model.namespace().levels(), model.name())),
                                  dataset)))
          .distinct()
          .sorted(
              Comparator.comparing(
                      (NameIdentifier ident) -> ident.namespace().levels(), Arrays::compare)
                  .thenComparing(NameIdentifier::name))
          .toArray(NameIdentifier[]::new);
    } catch (NoSuchEntityException e) {
      throw new NoSuchMetadataObjectException(e, "Source %s does not exist", source);
    } catch (IOException e) {
      throw new RuntimeException("Failed to list Semantic Model datasets for source " + source, e);
    }
  }

  @Override
  public NameIdentifier[] listSemanticModels(Namespace namespace) throws NoSuchSchemaException {
    checkRelationalCatalog(namespace);
    NameIdentifier schemaIdent = NameIdentifier.of(namespace.levels());
    schemaDispatcher.loadSchema(schemaIdent);
    return managedOperations.listSemanticModels(namespace);
  }

  @Override
  public NameIdentifier[] listMetrics(Namespace namespace) throws NoSuchSchemaException {
    checkRelationalCatalog(namespace);
    schemaDispatcher.loadSchema(NameIdentifier.of(namespace.levels()));
    return managedOperations.listMetrics(namespace);
  }

  @Override
  public SemanticModelMetric[] listMetricInfos(Namespace namespace) throws NoSuchSchemaException {
    checkRelationalCatalog(namespace);
    schemaDispatcher.loadSchema(NameIdentifier.of(namespace.levels()));
    return managedOperations.listMetricInfos(namespace);
  }

  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident) throws NoSuchSemanticModelException {
    checkModelParent(ident);
    return managedOperations.loadSemanticModel(ident);
  }

  @Override
  public boolean semanticModelExists(NameIdentifier ident) {
    checkRelationalCatalog(ident.namespace());
    return schemaDispatcher.schemaExists(schemaIdentifier(ident))
        && managedOperations.semanticModelExists(ident);
  }

  @Override
  public SemanticModel loadSemanticModelRevision(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      Consumer<SemanticModelRevision> checkVisibility) {
    checkModelParent(ident);
    SemanticModel model = managedOperations.loadSemanticModelRevision(ident, selector);
    checkVisibility.accept(model);
    return model;
  }

  @Override
  public SemanticModelSourceBindings loadSemanticModelSourceBindings(NameIdentifier ident)
      throws NoSuchSemanticModelException {
    checkModelParent(ident);
    return managedOperations.loadSemanticModelSourceBindings(ident);
  }

  @Override
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident) {
    checkModelParent(ident);
    return managedOperations.listSemanticModelRevisions(ident);
  }

  @Override
  public SemanticModel publishSemanticModelRevision(
      NameIdentifier ident, int revision, String principal) {
    checkModelParent(ident);
    return managedOperations.publishSemanticModelRevision(ident, revision, principal);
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
    Preconditions.checkArgument(properties != null, "Properties must not be null");
    validatePropertyForCreate(PROPERTIES_METADATA, properties);
    Map<String, String> effectiveProperties = new HashMap<>(properties);
    effectiveProperties.putIfAbsent(
        PROPERTY_OSSIE_VERSION,
        (String) PROPERTIES_METADATA.getDefaultValue(PROPERTY_OSSIE_VERSION));

    checkRelationalCatalog(ident.namespace());
    NameIdentifier schemaIdent = schemaIdentifier(ident);
    schemaDispatcher.loadSchema(schemaIdent);
    return managedOperations.createSemanticModel(
        ident, comment, definition, effectiveProperties, sourceUpdate);
  }

  @Override
  public SemanticModel importSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate) {
    return createSemanticModel(ident, comment, definition, properties, sourceUpdate);
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModelExport exportSemanticModel(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      OssieFormat format,
      Consumer<SemanticModelRevision> checkVisibility) {
    SemanticModel model;
    if (selector == SemanticModelRevisionSelector.ACTIVE) {
      model = loadSemanticModel(ident);
      checkVisibility.accept(model);
    } else {
      model = loadSemanticModelRevision(ident, selector, checkVisibility);
    }
    return new SemanticModelExport(
        OssieDocumentConverter.exportDocument(model, format), model.revision());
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
    if (changes == null || changes.length == 0) {
      throw new IllegalSemanticModelException("At least one Semantic Model change is required");
    }
    validatePropertyChanges(changes);
    checkRelationalCatalog(ident.namespace());
    NameIdentifier schemaIdent = schemaIdentifier(ident);
    if (!schemaDispatcher.schemaExists(schemaIdent)) {
      throw new NoSuchSemanticModelException("Semantic Model %s does not exist", ident);
    }
    for (SemanticModelChange change : changes) {
      if (change instanceof SemanticModelChange.RenameSemanticModel) {
        Optional<String> targetSchema =
            ((SemanticModelChange.RenameSemanticModel) change).getNewSchemaName();
        if (targetSchema.isPresent()) {
          NameIdentifier targetSchemaIdent =
              NameIdentifier.of(
                  ident.namespace().level(0), ident.namespace().level(1), targetSchema.get());
          if (!schemaDispatcher.schemaExists(targetSchemaIdent)) {
            throw new NoSuchSchemaException("Schema %s does not exist", targetSchemaIdent);
          }
        }
      }
    }
    return managedOperations.alterSemanticModel(ident, sourceUpdate, expectedRevision, changes);
  }

  @Override
  public boolean dropSemanticModel(NameIdentifier ident) {
    checkRelationalCatalog(ident.namespace());
    if (!schemaDispatcher.schemaExists(schemaIdentifier(ident))) {
      return false;
    }
    return managedOperations.dropSemanticModel(ident);
  }

  private void checkModelParent(NameIdentifier ident) {
    checkRelationalCatalog(ident.namespace());
    if (!schemaDispatcher.schemaExists(schemaIdentifier(ident))) {
      throw new NoSuchSemanticModelException("Semantic Model %s does not exist", ident);
    }
  }

  private void checkRelationalCatalog(Namespace namespace) {
    NameIdentifier catalogIdent = NameIdentifier.of(namespace.level(0), namespace.level(1));
    Catalog catalog = catalogManager.loadCatalog(catalogIdent);
    if (catalog.type() != Catalog.Type.RELATIONAL) {
      throw new UnsupportedOperationException(
          String.format(
              "Catalog %s has type %s and does not support Semantic Model operations",
              catalogIdent, catalog.type()));
    }
  }

  private static NameIdentifier schemaIdentifier(NameIdentifier ident) {
    return NameIdentifier.of(ident.namespace().levels());
  }

  private static void validatePropertyChanges(SemanticModelChange[] changes) {
    Map<String, String> upserts = new HashMap<>();
    Map<String, String> deletes = new HashMap<>();
    for (SemanticModelChange change : changes) {
      if (change instanceof SemanticModelChange.SetProperty) {
        SemanticModelChange.SetProperty setProperty = (SemanticModelChange.SetProperty) change;
        upserts.put(setProperty.getProperty(), setProperty.getValue());
      } else if (change instanceof SemanticModelChange.RemoveProperty) {
        SemanticModelChange.RemoveProperty removeProperty =
            (SemanticModelChange.RemoveProperty) change;
        deletes.put(removeProperty.getProperty(), removeProperty.getProperty());
      }
    }
    validatePropertyForAlter(PROPERTIES_METADATA, upserts, deletes);
  }
}
