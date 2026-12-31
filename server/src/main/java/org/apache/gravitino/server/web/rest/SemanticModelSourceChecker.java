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
package org.apache.gravitino.server.web.rest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import javax.inject.Inject;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.catalog.EntityCombinedTable;
import org.apache.gravitino.catalog.EntityCombinedView;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DatasetSourceCheckResult;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceCheckResult;
import org.apache.gravitino.semantic.SourceReferenceStatus;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.storage.relational.service.SemanticModelSourceService;

/**
 * Read-only checker that verifies whether a published Semantic Model's direct datasets still
 * resolve to their originally bound tables or views without modifying definitions or exposing
 * internal entity IDs.
 */
public class SemanticModelSourceChecker {

  private final TableDispatcher tables;
  private final ViewDispatcher views;
  private final Supplier<GravitinoAuthorizer> authorizer;
  private final Function<NameIdentifier, List<SemanticModelSource>> savedBindingsProvider;
  private final BiFunction<MetadataObject.Type, Long, Optional<NameIdentifier>> idResolver;

  /**
   * Creates a source checker wired to the server's dispatchers and relational source bindings.
   *
   * @param tables The table dispatcher.
   * @param views The view dispatcher.
   */
  @Inject
  public SemanticModelSourceChecker(TableDispatcher tables, ViewDispatcher views) {
    this(
        tables,
        views,
        () -> GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer(),
        modelIdent -> SemanticModelSourceService.getInstance().listForPublishedModel(modelIdent),
        (type, id) -> Optional.empty());
  }

  SemanticModelSourceChecker(
      TableDispatcher tables,
      ViewDispatcher views,
      Supplier<GravitinoAuthorizer> authorizer,
      Function<NameIdentifier, List<SemanticModelSource>> savedBindingsProvider,
      BiFunction<MetadataObject.Type, Long, Optional<NameIdentifier>> idResolver) {
    this.tables = tables;
    this.views = views;
    this.authorizer = authorizer;
    this.savedBindingsProvider = savedBindingsProvider;
    this.idResolver = idResolver;
  }

  /**
   * Checks all direct datasets in the given published Semantic Model.
   *
   * @param metalake The metalake name.
   * @param modelIdent The full Semantic Model identifier.
   * @param publishedModel The loaded published Semantic Model.
   * @return The read-only {@link SemanticModelSourceCheckResult}.
   */
  public SemanticModelSourceCheckResult check(
      String metalake, NameIdentifier modelIdent, SemanticModel publishedModel) {
    List<SemanticModelSource> savedBindings = savedBindingsProvider.apply(modelIdent);
    Map<String, SemanticModelSource> bindingByDataset = new HashMap<>();
    if (savedBindings != null) {
      for (SemanticModelSource binding : savedBindings) {
        bindingByDataset.put(binding.getDatasetName(), binding);
      }
    }

    List<DatasetSourceCheckResult> results = new ArrayList<>();
    for (Dataset dataset : publishedModel.definition().datasets()) {
      results.add(checkDataset(metalake, dataset, bindingByDataset.get(dataset.name())));
    }

    int revision = publishedModel.revision();
    return new SemanticModelSourceCheckResult(modelIdent, revision, results);
  }

  private DatasetSourceCheckResult checkDataset(
      String metalake, Dataset dataset, @Nullable SemanticModelSource savedBinding) {
    NameIdentifier declaredSource = dataset.source();
    if (savedBinding == null) {
      return new DatasetSourceCheckResult(
          dataset.name(),
          declaredSource,
          null,
          SourceReferenceStatus.UNKNOWN,
          null,
          "No saved source binding is available for this dataset");
    }

    MetadataObject.Type sourceType =
        MetadataObject.Type.valueOf(savedBinding.getSourceType().name());
    NameIdentifier fullDeclared = toFullIdentifier(metalake, declaredSource);

    if (!canAccessSource(fullDeclared, sourceType)) {
      return new DatasetSourceCheckResult(
          dataset.name(),
          declaredSource,
          sourceType,
          SourceReferenceStatus.UNKNOWN,
          null,
          "Caller lacks permission to verify the declared source");
    }

    Optional<Long> currentIdAtDeclared = resolveEntityId(fullDeclared, sourceType);
    if (currentIdAtDeclared.isPresent()) {
      if (currentIdAtDeclared.get().longValue() == savedBinding.getSourceId()) {
        return new DatasetSourceCheckResult(
            dataset.name(),
            declaredSource,
            sourceType,
            SourceReferenceStatus.MATCHED,
            null,
            "Source reference matches the bound object");
      }
      return new DatasetSourceCheckResult(
          dataset.name(),
          declaredSource,
          sourceType,
          SourceReferenceStatus.REPLACED,
          null,
          "Declared source now resolves to a different object than the original binding");
    }

    Optional<NameIdentifier> renamedTarget =
        idResolver.apply(sourceType, savedBinding.getSourceId());
    if (renamedTarget.isPresent()) {
      NameIdentifier targetIdent = renamedTarget.get();
      if (canAccessSource(targetIdent, sourceType)) {
        return new DatasetSourceCheckResult(
            dataset.name(),
            declaredSource,
            sourceType,
            SourceReferenceStatus.RENAMED,
            stripMetalake(targetIdent),
            "Original source was renamed and is accessible at a new name");
      }
      return new DatasetSourceCheckResult(
          dataset.name(),
          declaredSource,
          sourceType,
          SourceReferenceStatus.UNKNOWN,
          null,
          "Source identity cannot be verified under current caller permissions");
    }

    return new DatasetSourceCheckResult(
        dataset.name(),
        declaredSource,
        sourceType,
        SourceReferenceStatus.MISSING,
        null,
        "Bound source object no longer exists");
  }

  private boolean canAccessSource(NameIdentifier fullIdent, MetadataObject.Type type) {
    String expression =
        type == MetadataObject.Type.VIEW
            ? AuthorizationExpressionConstants.LOAD_VIEW_AUTHORIZATION_EXPRESSION
            : AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION;
    AuthorizationExpressionEvaluator evaluator =
        new AuthorizationExpressionEvaluator(expression, authorizer.get());
    Map<Entity.EntityType, NameIdentifier> context = new HashMap<>();
    context.put(Entity.EntityType.METALAKE, NameIdentifier.of(fullIdent.namespace().level(0)));
    context.put(
        Entity.EntityType.CATALOG,
        NameIdentifier.of(fullIdent.namespace().level(0), fullIdent.namespace().level(1)));
    context.put(
        Entity.EntityType.SCHEMA,
        NameIdentifier.of(
            fullIdent.namespace().level(0),
            fullIdent.namespace().level(1),
            fullIdent.namespace().level(2)));
    context.put(
        type == MetadataObject.Type.VIEW ? Entity.EntityType.VIEW : Entity.EntityType.TABLE,
        fullIdent);
    return evaluator.evaluate(context, new AuthorizationRequestContext());
  }

  private Optional<Long> resolveEntityId(NameIdentifier fullIdent, MetadataObject.Type type) {
    try {
      if (type == MetadataObject.Type.VIEW) {
        View view = views.loadView(fullIdent);
        if (view instanceof EntityCombinedView) {
          return Optional.of(((EntityCombinedView) view).viewEntity().id());
        }
        return Optional.ofNullable(StringIdentifier.fromProperties(view.properties()))
            .map(StringIdentifier::id);
      }
      Table table = tables.loadTable(fullIdent);
      if (table instanceof EntityCombinedTable) {
        EntityCombinedTable combined = (EntityCombinedTable) table;
        if (combined.tableFromGravitino() != null) {
          return Optional.of(combined.tableFromGravitino().id());
        }
      }
      return Optional.ofNullable(StringIdentifier.fromProperties(table.properties()))
          .map(StringIdentifier::id);
    } catch (NoSuchTableException | NoSuchViewException | NoSuchEntityException e) {
      return Optional.empty();
    }
  }

  private static NameIdentifier toFullIdentifier(String metalake, NameIdentifier source) {
    if (source.namespace().length() == 3) {
      return source;
    }
    return NameIdentifier.of(
        metalake, source.namespace().level(0), source.namespace().level(1), source.name());
  }

  private static NameIdentifier stripMetalake(NameIdentifier fullIdent) {
    if (fullIdent.namespace().length() == 3) {
      return NameIdentifier.of(
          fullIdent.namespace().level(1), fullIdent.namespace().level(2), fullIdent.name());
    }
    return fullIdent;
  }
}
