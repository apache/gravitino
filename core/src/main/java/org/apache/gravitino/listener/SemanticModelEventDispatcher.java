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

package org.apache.gravitino.listener;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.SemanticModelDispatcher;
import org.apache.gravitino.catalog.SemanticModelNormalizeDispatcher;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.listener.api.event.semantic.AlterSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.AlterSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.AlterSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.CreateSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.CreateSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.CreateSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.DropSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.DropSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.DropSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ExportSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ImportSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelDatasetsBySourceEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelDatasetsBySourceFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelDatasetsBySourcePreEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricInfosEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricInfosFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricInfosPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelMetricPreEvent;
import org.apache.gravitino.listener.api.event.semantic.ListSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.LoadSemanticModelPreEvent;
import org.apache.gravitino.listener.api.event.semantic.PublishSemanticModelRevisionEvent;
import org.apache.gravitino.listener.api.event.semantic.PublishSemanticModelRevisionFailureEvent;
import org.apache.gravitino.listener.api.event.semantic.PublishSemanticModelRevisionPreEvent;
import org.apache.gravitino.listener.api.info.SemanticModelInfo;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.semantic.SemanticModelSourceBindings;
import org.apache.gravitino.semantic.SemanticModelSourceUpdate;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Decorates a {@link SemanticModelDispatcher} to dispatch pre/post/failure Semantic Model events to
 * an {@link EventBus}, mirroring {@link ViewEventDispatcher}.
 */
public class SemanticModelEventDispatcher implements SemanticModelDispatcher {

  private final EventBus eventBus;
  private final SemanticModelDispatcher dispatcher;

  /**
   * Constructs a {@code SemanticModelEventDispatcher}.
   *
   * @param eventBus Event bus for listener plugins.
   * @param dispatcher Underlying dispatcher, for example a {@link
   *     SemanticModelNormalizeDispatcher}.
   */
  public SemanticModelEventDispatcher(EventBus eventBus, SemanticModelDispatcher dispatcher) {
    this.eventBus = eventBus;
    this.dispatcher = dispatcher;
  }

  @Override
  public NameIdentifier[] listSemanticModelDatasets(
      NameIdentifier source, Entity.EntityType sourceType) {
    String user = PrincipalUtils.getCurrentUserName();
    MetadataObject.Type type = MetadataObject.Type.valueOf(sourceType.name());
    eventBus.dispatchEvent(new ListSemanticModelDatasetsBySourcePreEvent(user, source, type));
    try {
      NameIdentifier[] datasets = dispatcher.listSemanticModelDatasets(source, sourceType);
      eventBus.dispatchEvent(
          new ListSemanticModelDatasetsBySourceEvent(user, source, type, datasets.length));
      return datasets;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new ListSemanticModelDatasetsBySourceFailureEvent(user, source, type, e));
      throw e;
    }
  }

  @Override
  public NameIdentifier[] listSemanticModels(Namespace namespace) throws NoSuchSchemaException {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new ListSemanticModelPreEvent(user, namespace));
    try {
      NameIdentifier[] identifiers = dispatcher.listSemanticModels(namespace);
      eventBus.dispatchEvent(
          new ListSemanticModelEvent(
              user, namespace, identifiers != null ? identifiers.length : -1));
      return identifiers;
    } catch (Exception e) {
      eventBus.dispatchEvent(new ListSemanticModelFailureEvent(user, namespace, e));
      throw e;
    }
  }

  @Override
  public NameIdentifier[] listMetrics(Namespace namespace) throws NoSuchSchemaException {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new ListSemanticModelMetricPreEvent(user, namespace));
    try {
      NameIdentifier[] metrics = dispatcher.listMetrics(namespace);
      eventBus.dispatchEvent(
          new ListSemanticModelMetricEvent(user, namespace, metrics != null ? metrics.length : -1));
      return metrics;
    } catch (Exception e) {
      eventBus.dispatchEvent(new ListSemanticModelMetricFailureEvent(user, namespace, e));
      throw e;
    }
  }

  @Override
  public SemanticModelMetric[] listMetricInfos(Namespace namespace) throws NoSuchSchemaException {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new ListSemanticModelMetricInfosPreEvent(user, namespace));
    try {
      SemanticModelMetric[] metrics = dispatcher.listMetricInfos(namespace);
      eventBus.dispatchEvent(
          new ListSemanticModelMetricInfosEvent(
              user, namespace, metrics != null ? metrics.length : -1));
      return metrics;
    } catch (Exception e) {
      eventBus.dispatchEvent(new ListSemanticModelMetricInfosFailureEvent(user, namespace, e));
      throw e;
    }
  }

  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident) throws NoSuchSemanticModelException {
    return loadWithEvents(ident, () -> dispatcher.loadSemanticModel(ident));
  }

  @Override
  public boolean semanticModelExists(NameIdentifier ident) {
    return dispatcher.semanticModelExists(ident);
  }

  @Override
  public SemanticModel loadSemanticModelRevision(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      Consumer<SemanticModelRevision> checkVisibility) {
    return loadWithEvents(
        ident, () -> dispatcher.loadSemanticModelRevision(ident, selector, checkVisibility));
  }

  @Override
  public SemanticModelSourceBindings loadSemanticModelSourceBindings(NameIdentifier ident)
      throws NoSuchSemanticModelException {
    AtomicReference<SemanticModelSourceBindings> bindings = new AtomicReference<>();
    // Reading a model's bindings reads the model, so it is audited as a model load.
    loadWithEvents(
        ident,
        () -> {
          bindings.set(dispatcher.loadSemanticModelSourceBindings(ident));
          return bindings.get().model();
        });
    return bindings.get();
  }

  @Override
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident) {
    return dispatcher.listSemanticModelRevisions(ident);
  }

  @Override
  public SemanticModel publishSemanticModelRevision(
      NameIdentifier ident, int revision, String principal) {
    eventBus.dispatchEvent(new PublishSemanticModelRevisionPreEvent(principal, ident, revision));
    try {
      SemanticModel model = dispatcher.publishSemanticModelRevision(ident, revision, principal);
      eventBus.dispatchEvent(new PublishSemanticModelRevisionEvent(principal, ident, revision));
      return model;
    } catch (Exception e) {
      eventBus.dispatchEvent(
          new PublishSemanticModelRevisionFailureEvent(principal, ident, revision, e));
      throw e;
    }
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
    String user = PrincipalUtils.getCurrentUserName();
    SemanticModelInfo createRequest =
        new SemanticModelInfo(ident.name(), comment, definition, properties, null);
    eventBus.dispatchEvent(new CreateSemanticModelPreEvent(user, ident, createRequest));
    try {
      SemanticModel semanticModel =
          dispatcher.createSemanticModel(ident, comment, definition, properties, sourceUpdate);
      eventBus.dispatchEvent(
          new CreateSemanticModelEvent(user, ident, new SemanticModelInfo(semanticModel)));
      return semanticModel;
    } catch (Exception e) {
      eventBus.dispatchEvent(new CreateSemanticModelFailureEvent(user, ident, e, createRequest));
      throw e;
    }
  }

  @Override
  public SemanticModel importOssieDocument(
      Namespace namespace,
      OssieDocument document,
      Function<SemanticModelDefinition, SemanticModelSourceUpdate> sourceValidator) {
    String user = PrincipalUtils.getCurrentUserName();
    OssieFormat format = document == null ? null : document.format();
    try {
      eventBus.dispatchEvent(new ImportSemanticModelPreEvent(user, namespace, format));
      SemanticModel semanticModel =
          dispatcher.importOssieDocument(namespace, document, sourceValidator);
      eventBus.dispatchEvent(
          new ImportSemanticModelEvent(
              user,
              NameIdentifier.of(namespace, semanticModel.name()),
              format,
              new SemanticModelInfo(semanticModel)));
      return semanticModel;
    } catch (Exception e) {
      eventBus.dispatchEvent(new ImportSemanticModelFailureEvent(user, namespace, format, e));
      throw e;
    }
  }

  @Override
  public SemanticModel importSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties,
      SemanticModelSourceUpdate sourceUpdate) {
    throw new UnsupportedOperationException(
        "Parsed imports are internal; use importOssieDocument with a source validator");
  }

  @Override
  public SemanticModelExport exportSemanticModel(
      NameIdentifier ident,
      SemanticModelRevisionSelector selector,
      OssieFormat format,
      Consumer<SemanticModelRevision> checkVisibility) {
    String user = PrincipalUtils.getCurrentUserName();
    try {
      eventBus.dispatchEvent(new ExportSemanticModelPreEvent(user, ident, format));
      SemanticModelExport export =
          dispatcher.exportSemanticModel(ident, selector, format, checkVisibility);
      eventBus.dispatchEvent(new ExportSemanticModelEvent(user, ident, format, export.revision()));
      return export;
    } catch (Exception e) {
      eventBus.dispatchEvent(new ExportSemanticModelFailureEvent(user, ident, format, e));
      throw e;
    }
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
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new AlterSemanticModelPreEvent(user, ident, changes));
    try {
      SemanticModel semanticModel =
          dispatcher.alterSemanticModel(ident, expectedRevision, sourceUpdate, changes);
      eventBus.dispatchEvent(
          new AlterSemanticModelEvent(user, ident, changes, new SemanticModelInfo(semanticModel)));
      return semanticModel;
    } catch (Exception e) {
      eventBus.dispatchEvent(new AlterSemanticModelFailureEvent(user, ident, e, changes));
      throw e;
    }
  }

  @Override
  public boolean dropSemanticModel(NameIdentifier ident) {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new DropSemanticModelPreEvent(user, ident));
    try {
      boolean existed = dispatcher.dropSemanticModel(ident);
      eventBus.dispatchEvent(new DropSemanticModelEvent(user, ident, existed));
      return existed;
    } catch (Exception e) {
      eventBus.dispatchEvent(new DropSemanticModelFailureEvent(user, ident, e));
      throw e;
    }
  }

  private SemanticModel loadWithEvents(NameIdentifier ident, Supplier<SemanticModel> load) {
    String user = PrincipalUtils.getCurrentUserName();
    eventBus.dispatchEvent(new LoadSemanticModelPreEvent(user, ident));
    try {
      SemanticModel semanticModel = load.get();
      eventBus.dispatchEvent(
          new LoadSemanticModelEvent(user, ident, new SemanticModelInfo(semanticModel)));
      return semanticModel;
    } catch (Exception e) {
      eventBus.dispatchEvent(new LoadSemanticModelFailureEvent(user, ident, e));
      throw e;
    }
  }
}
