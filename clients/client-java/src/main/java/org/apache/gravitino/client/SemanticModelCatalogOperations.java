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
package org.apache.gravitino.client;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.dto.requests.SemanticModelCreateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdateRequest;
import org.apache.gravitino.dto.requests.SemanticModelUpdatesRequest;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.EntityListResponse;
import org.apache.gravitino.dto.responses.MetricInfoListResponse;
import org.apache.gravitino.dto.responses.SemanticModelResponse;
import org.apache.gravitino.dto.responses.SemanticModelRevisionListResponse;
import org.apache.gravitino.dto.semantic.SemanticModelDefinitionDTO;
import org.apache.gravitino.exceptions.IllegalSemanticModelException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchSemanticModelException;
import org.apache.gravitino.exceptions.SemanticModelAlreadyExistsException;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelCatalog;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;
import org.apache.hc.core5.http.HttpHeaders;

/** Implements schema-scoped Semantic Model operations through the Gravitino REST API. */
class SemanticModelCatalogOperations implements SemanticModelCatalog {

  private static final String OSSIE_JSON_MEDIA_TYPE = "application/json";
  private static final String OSSIE_YAML_MEDIA_TYPE = "application/yaml";

  private final RESTClient restClient;
  private final Namespace catalogNamespace;
  private final String catalogName;

  SemanticModelCatalogOperations(
      RESTClient restClient, Namespace catalogNamespace, String catalogName) {
    this.restClient = restClient;
    this.catalogNamespace = catalogNamespace;
    this.catalogName = catalogName;
  }

  /** {@inheritDoc} */
  @Override
  public NameIdentifier[] listSemanticModels(Namespace namespace) throws NoSuchSchemaException {
    checkSemanticModelNamespace(namespace);

    Namespace fullNamespace = getSemanticModelFullNamespace(namespace);
    EntityListResponse response =
        restClient.get(
            formatSemanticModelRequestPath(fullNamespace),
            EntityListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    return Arrays.stream(response.identifiers())
        .map(ident -> NameIdentifier.of(ident.namespace().level(2), ident.name()))
        .toArray(NameIdentifier[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public NameIdentifier[] listMetrics(Namespace namespace) throws NoSuchSchemaException {
    checkSemanticModelNamespace(namespace);
    EntityListResponse response =
        restClient.get(
            formatMetricRequestPath(getSemanticModelFullNamespace(namespace)),
            Collections.singletonMap("details", "false"),
            EntityListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();
    return Arrays.stream(response.identifiers())
        .map(ident -> NameIdentifier.of(relativeMetricNamespace(ident.namespace()), ident.name()))
        .toArray(NameIdentifier[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModelMetric[] listMetricInfos(Namespace namespace) throws NoSuchSchemaException {
    checkSemanticModelNamespace(namespace);
    MetricInfoListResponse response =
        restClient.get(
            formatMetricRequestPath(getSemanticModelFullNamespace(namespace)),
            Collections.singletonMap("details", "true"),
            MetricInfoListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();
    return Arrays.stream(response.getMetrics())
        .map(
            info ->
                new GenericSemanticModelMetric(
                    relativeMetricNamespace(info.namespace()), info.metric()))
        .toArray(SemanticModelMetric[]::new);
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident) throws NoSuchSemanticModelException {
    return load(ident, "");
  }

  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident, int revision) {
    return load(ident, revisionPath(revision));
  }

  @Override
  public SemanticModel loadSemanticModel(NameIdentifier ident, String alias) {
    return load(ident, revisionPath(alias));
  }

  @Override
  public SemanticModelRevision[] listSemanticModelRevisions(NameIdentifier ident) {
    checkSemanticModelNameIdentifier(ident);
    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    SemanticModelRevisionListResponse response =
        restClient.get(
            modelPath(fullNamespace, ident) + "/revisions",
            SemanticModelRevisionListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();
    return response.revisions();
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModel createSemanticModel(
      NameIdentifier ident,
      @Nullable String comment,
      SemanticModelDefinition definition,
      Map<String, String> properties)
      throws NoSuchSchemaException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException {
    checkSemanticModelNameIdentifier(ident);
    Preconditions.checkArgument(definition != null, "Semantic Model definition must not be null");

    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    SemanticModelCreateRequest request =
        new SemanticModelCreateRequest(
            ident.name(),
            comment,
            SemanticModelDefinitionDTO.fromDefinition(definition),
            properties);
    request.validate();

    SemanticModelResponse response =
        restClient.post(
            formatSemanticModelRequestPath(fullNamespace),
            request,
            SemanticModelResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    return new GenericSemanticModel(response.getSemanticModel(), restClient, fullNamespace);
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModel importOssieDocument(Namespace namespace, OssieDocument document)
      throws NoSuchSchemaException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException {
    checkSemanticModelNamespace(namespace);
    Preconditions.checkArgument(document != null, "Ossie document must not be null");

    Namespace fullNamespace = getSemanticModelFullNamespace(namespace);
    SemanticModelResponse response =
        restClient.postRaw(
            formatSemanticModelRequestPath(fullNamespace) + "/ossie",
            document.content(),
            ossieMediaType(document.format()),
            SemanticModelResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    return new GenericSemanticModel(response.getSemanticModel(), restClient, fullNamespace);
  }

  /** {@inheritDoc} */
  @Override
  public OssieDocument exportOssieDocument(NameIdentifier ident, OssieFormat format)
      throws NoSuchSemanticModelException, IllegalSemanticModelException {
    return export(ident, "", format);
  }

  @Override
  public OssieDocument exportOssieDocument(NameIdentifier ident, int revision, OssieFormat format) {
    return export(ident, revisionPath(revision), format);
  }

  @Override
  public OssieDocument exportOssieDocument(NameIdentifier ident, String alias, OssieFormat format) {
    return export(ident, revisionPath(alias), format);
  }

  /** {@inheritDoc} */
  @Override
  public SemanticModel alterSemanticModel(NameIdentifier ident, SemanticModelChange... changes)
      throws NoSuchSemanticModelException,
          SemanticModelAlreadyExistsException,
          IllegalSemanticModelException {
    return alter(ident, null, changes);
  }

  @Override
  public SemanticModel alterSemanticModel(
      NameIdentifier ident, int expectedRevision, SemanticModelChange... changes) {
    return alter(ident, expectedRevision, changes);
  }

  /** {@inheritDoc} */
  @Override
  public boolean dropSemanticModel(NameIdentifier ident) {
    checkSemanticModelNameIdentifier(ident);

    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    DropResponse response =
        restClient.delete(
            modelPath(fullNamespace, ident),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    return response.dropped();
  }

  @VisibleForTesting
  static String formatSemanticModelRequestPath(Namespace namespace) {
    Namespace schemaNamespace = Namespace.of(namespace.level(0), namespace.level(1));
    return new StringBuilder()
        .append(BaseSchemaCatalog.formatSchemaRequestPath(schemaNamespace))
        .append("/")
        .append(RESTUtils.encodeString(namespace.level(2)))
        .append("/semantic-models")
        .toString();
  }

  @VisibleForTesting
  static void checkSemanticModelNamespace(Namespace namespace) {
    Namespace.check(
        namespace != null && namespace.length() == 1,
        "Semantic Model namespace must be non-null and have 1 level, the input namespace is %s",
        namespace);
  }

  @VisibleForTesting
  static void checkSemanticModelNameIdentifier(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "NameIdentifier must not be null");
    NameIdentifier.check(
        ident.name() != null && !ident.name().isEmpty(), "NameIdentifier name must not be empty");
    checkSemanticModelNamespace(ident.namespace());
  }

  private SemanticModel load(NameIdentifier ident, String suffix) {
    checkSemanticModelNameIdentifier(ident);

    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    SemanticModelResponse response =
        restClient.get(
            modelPath(fullNamespace, ident) + suffix,
            SemanticModelResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    return new GenericSemanticModel(response.getSemanticModel(), restClient, fullNamespace);
  }

  private OssieDocument export(NameIdentifier ident, String suffix, OssieFormat format) {
    checkSemanticModelNameIdentifier(ident);
    Preconditions.checkArgument(format != null, "Ossie format must not be null");

    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    String content =
        restClient.getRaw(
            modelPath(fullNamespace, ident) + suffix + "/ossie",
            Collections.singletonMap("format", format.name().toLowerCase(Locale.ROOT)),
            Collections.singletonMap(HttpHeaders.ACCEPT, ossieMediaType(format)),
            ErrorHandlers.semanticModelErrorHandler());

    return format == OssieFormat.JSON ? OssieDocument.json(content) : OssieDocument.yaml(content);
  }

  private SemanticModel alter(
      NameIdentifier ident, @Nullable Integer expectedRevision, SemanticModelChange... changes) {
    checkSemanticModelNameIdentifier(ident);
    Preconditions.checkArgument(changes != null, "Semantic Model changes must not be null");

    List<SemanticModelUpdateRequest> updates =
        Arrays.stream(changes)
            .map(DTOConverters::toSemanticModelUpdateRequest)
            .collect(Collectors.toList());
    SemanticModelUpdatesRequest request =
        new SemanticModelUpdatesRequest(updates, expectedRevision);
    request.validate();

    Namespace fullNamespace = getSemanticModelFullNamespace(ident.namespace());
    SemanticModelResponse response =
        restClient.put(
            modelPath(fullNamespace, ident),
            request,
            SemanticModelResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.semanticModelErrorHandler());
    response.validate();

    // A rename that moves the model returns it under the target schema.
    Namespace resultNamespace =
        Arrays.stream(changes)
            .filter(SemanticModelChange.RenameSemanticModel.class::isInstance)
            .map(change -> ((SemanticModelChange.RenameSemanticModel) change).getNewSchemaName())
            .filter(Optional::isPresent)
            .map(Optional::get)
            .reduce((first, last) -> last)
            .map(schema -> Namespace.of(fullNamespace.level(0), fullNamespace.level(1), schema))
            .orElse(fullNamespace);
    return new GenericSemanticModel(response.getSemanticModel(), restClient, resultNamespace);
  }

  private Namespace getSemanticModelFullNamespace(Namespace semanticModelNamespace) {
    return Namespace.of(catalogNamespace.level(0), catalogName, semanticModelNamespace.level(0));
  }

  private static String modelPath(Namespace namespace, NameIdentifier ident) {
    return formatSemanticModelRequestPath(namespace) + "/" + RESTUtils.encodeString(ident.name());
  }

  private static String revisionPath(int revision) {
    Preconditions.checkArgument(revision > 0, "Revision must be positive");
    return "/revisions/" + revision;
  }

  private static String revisionPath(String alias) {
    Preconditions.checkArgument(
        LATEST_REVISION.equals(alias), "Unsupported revision alias: %s", alias);
    return "/revisions/" + LATEST_REVISION;
  }

  private static String formatMetricRequestPath(Namespace namespace) {
    return BaseSchemaCatalog.formatSchemaRequestPath(
            Namespace.of(namespace.level(0), namespace.level(1)))
        + "/"
        + RESTUtils.encodeString(namespace.level(2))
        + "/semantic-model-metrics";
  }

  private static Namespace relativeMetricNamespace(Namespace namespace) {
    return Namespace.of(namespace.level(2), namespace.level(3));
  }

  static String ossieMediaType(OssieFormat format) {
    return format == OssieFormat.JSON ? OSSIE_JSON_MEDIA_TYPE : OSSIE_YAML_MEDIA_TYPE;
  }
}
