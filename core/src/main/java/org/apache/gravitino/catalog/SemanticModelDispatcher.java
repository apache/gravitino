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

import com.google.common.base.Preconditions;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieDocumentConverter;
import org.apache.gravitino.semantic.OssieDocumentConverter.ParsedSemanticModel;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;

/** Dispatches Semantic Model operations through the server pipeline. */
public interface SemanticModelDispatcher {

  /**
   * Lists datasets directly associated with a table or View.
   *
   * @param source The fully qualified source identifier.
   * @param sourceType TABLE or VIEW.
   * @return Fully qualified dataset identifiers sorted by their components.
   * @throws NoSuchMetadataObjectException If the source does not exist.
   */
  NameIdentifier[] listSemanticModelDatasets(NameIdentifier source, Entity.EntityType sourceType);

  /**
   * Lists the Semantic Models in a schema namespace.
   *
   * @param namespace The schema namespace.
   * @return The identifiers of the Semantic Models in the namespace.
   * @throws NoSuchSchemaException If the schema does not exist.
   */
  NameIdentifier[] listSemanticModels(Namespace namespace) throws NoSuchSchemaException;

  /**
   * Lists metric identifiers across the live Semantic Models in a schema.
   *
   * @param namespace The full schema namespace.
   * @return Metric identifiers, ordered by model identifier and case-sensitive metric name.
   * @throws NoSuchSchemaException If the schema does not exist.
   */
  NameIdentifier[] listMetrics(Namespace namespace) throws NoSuchSchemaException;

  /**
   * Lists complete metrics across the live Semantic Models in a schema.
   *
   * @param namespace The full schema namespace.
   * @return Decoded metrics, ordered by model identifier and case-sensitive metric name.
   * @throws NoSuchSchemaException If the schema does not exist.
   */
  SemanticModelMetric[] listMetricInfos(Namespace namespace) throws NoSuchSchemaException;

  /**
   * Loads a Semantic Model by identifier.
   *
   * @param ident The Semantic Model identifier.
   * @return The loaded Semantic Model.
   * @throws NoSuchSemanticModelException If the Semantic Model does not exist.
   */
  SemanticModel loadSemanticModel(NameIdentifier ident) throws NoSuchSemanticModelException;

  /** Loads a selected revision for an internal caller. */
  default SemanticModel loadSemanticModelRevision(
      NameIdentifier ident, SemanticModelRevisionSelector selector) {
    return loadSemanticModelRevision(ident, selector, ignored -> {});
  }

  /** Loads a selected revision and checks its visibility before returning it. */
  SemanticModel loadSemanticModelRevision(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      Consumer<SemanticModelRevision> checkVisibility);

  /** Lists retained revision metadata for a model. The caller applies visibility rules. */
  SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident);

  /**
   * Publishes the latest revision using the supplied principal.
   *
   * <p>The extension entry point must verify that the authenticated principal can modify the target
   * model before calling this method. Run the publication under that principal's authenticated
   * subject and pass the same name for auditing. Metric term authorization and binding audits use
   * the current subject, so asynchronous callers must propagate it to the publishing thread. A
   * failed binding change rolls back the publication.
   */
  SemanticModel publishSemanticModelRevision(NameIdentifier ident, int revision, String principal);

  /**
   * Returns whether a Semantic Model exists.
   *
   * @param ident The Semantic Model identifier.
   * @return {@code true} if the Semantic Model exists, otherwise {@code false}.
   */
  default boolean semanticModelExists(NameIdentifier ident) {
    try {
      loadSemanticModel(ident);
      return true;
    } catch (NoSuchSemanticModelException e) {
      return false;
    }
  }

  /**
   * Creates a Semantic Model in a schema.
   *
   * @param ident The Semantic Model identifier.
   * @param comment The Semantic Model comment, or {@code null} if it has no comment.
   * @param definition The complete Semantic Model definition.
   * @param properties The Gravitino-specific Semantic Model properties.
   * @param sourceUpdate The validated complete dataset source associations.
   * @return The created Semantic Model.
   * @throws NoSuchSchemaException If the schema does not exist.
   * @throws SemanticModelAlreadyExistsException If the Semantic Model already exists.
   * @throws IllegalSemanticModelException If the Semantic Model definition is invalid.
   */
  SemanticModel createSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate)
      throws NoSuchSchemaException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException;

  /**
   * Imports an Ossie document after validating its sources under the current caller.
   *
   * <p>The document is parsed once, and source validation runs before any model write. Keeping the
   * validator caller-supplied avoids a dependency on server authorization in Core. Callers must
   * validate source existence even when authorization is disabled.
   *
   * @param namespace The destination schema namespace.
   * @param document The document to import.
   * @param sourceValidator The required caller-specific source validator, which must return a
   *     non-null source update.
   * @return The imported Semantic Model.
   * @throws IllegalArgumentException If the source validator returns {@code null}.
   */
  default SemanticModel importOssieDocument(
      Namespace namespace,
      OssieDocument document,
      Function<SemanticModelDefinition, SemanticModelSourceUpdate> sourceValidator) {
    Objects.requireNonNull(sourceValidator, "sourceValidator must not be null");
    ParsedSemanticModel model = OssieDocumentConverter.importDocument(document);
    SemanticModelSourceUpdate sourceUpdate = sourceValidator.apply(model.definition());
    Preconditions.checkArgument(sourceUpdate != null, "sourceValidator must not return null");
    return importSemanticModel(
        NameIdentifier.of(namespace, model.name()),
        model.comment(),
        model.definition(),
        model.properties(),
        sourceUpdate);
  }

  /**
   * Dispatches a parsed import through normalization and import-specific hooks.
   *
   * <p>This internal entry point is used by {@link #importOssieDocument(Namespace, OssieDocument,
   * Function)} after parsing and source validation. Each decorator implements it separately from
   * create; only the operation dispatcher reuses the underlying create implementation. The
   * top-level event dispatcher rejects direct calls to this internal entry point.
   *
   * @param ident The identifier of the model to import.
   * @param comment The model comment, or {@code null} if it has no comment.
   * @param definition The parsed native definition whose sources have been validated.
   * @param properties The Gravitino-specific model properties.
   * @param sourceUpdate The validated complete dataset source associations.
   * @return The imported Semantic Model.
   * @throws UnsupportedOperationException If called directly on the top-level event dispatcher.
   */
  SemanticModel importSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate);

  /**
   * Exports a Semantic Model as a standalone Apache Ossie document.
   *
   * <p>Each decorator implements this operation separately from load; only the operation dispatcher
   * reuses the underlying load implementation before serializing the model.
   *
   * @param ident The Semantic Model identifier.
   * @param format The requested serialization format.
   * @return The serialized Ossie document.
   * @throws NoSuchSemanticModelException If the Semantic Model does not exist.
   * @throws IllegalSemanticModelException If the model cannot be represented as an Ossie document.
   */
  default OssieDocument exportOssieDocument(NameIdentifier ident, OssieFormat format) {
    return exportSemanticModel(ident, SemanticModelRevisionSelector.ACTIVE, format, ignored -> {})
        .document();
  }

  /** Exports the same snapshot checked by the caller's visibility rule. */
  SemanticModelExport exportSemanticModel(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      OssieFormat format,
      Consumer<SemanticModelRevision> checkVisibility);

  /** An exported document and the exact revision used to serialize it. */
  record SemanticModelExport(OssieDocument document, int revision) {}

  /**
   * Applies changes atomically to a Semantic Model.
   *
   * @param ident The Semantic Model identifier.
   * @param sourceUpdate Replace associations for a definition write, or preserve them for metadata
   *     changes.
   * @param changes The changes to apply.
   * @return The altered Semantic Model.
   * @throws NoSuchSemanticModelException If the Semantic Model does not exist.
   * @throws SemanticModelAlreadyExistsException If a rename conflicts with an existing Semantic
   *     Model.
   * @throws IllegalSemanticModelException If a change or the resulting Semantic Model is invalid.
   */
  default SemanticModel alterSemanticModel(
      NameIdentifier ident,
      SemanticModelSourceUpdate sourceUpdate,
      SemanticModelChange... changes) {
    return alterSemanticModel(ident, null, sourceUpdate, changes);
  }

  /** Applies changes to latest, optionally requiring the caller's expected revision. */
  SemanticModel alterSemanticModel(
      NameIdentifier ident,
      @Nullable Integer expectedRevision,
      SemanticModelSourceUpdate sourceUpdate,
      SemanticModelChange... changes);

  /**
   * Drops a Semantic Model.
   *
   * @param ident The Semantic Model identifier.
   * @return {@code true} if the Semantic Model was dropped, or {@code false} if it did not exist.
   */
  boolean dropSemanticModel(NameIdentifier ident);

  /**
   * Loads the published revision of a model together with the source associations recorded for it.
   *
   * @param ident The Semantic Model identifier.
   * @return The published model and its associations.
   * @throws NoSuchSemanticModelException If the model does not exist or has no published revision.
   */
  SemanticModelSourceBindings loadSemanticModelSourceBindings(NameIdentifier ident)
      throws NoSuchSemanticModelException;
}
