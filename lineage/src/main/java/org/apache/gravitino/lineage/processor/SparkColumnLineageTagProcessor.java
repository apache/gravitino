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
package org.apache.gravitino.lineage.processor;

import io.openlineage.server.OpenLineage;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.classification.ColumnTagFindingService;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link LineageProcessor} that inspects OpenLineage column-level lineage facets from Spark runs
 * and submits reviewable sensitive-tag findings for direct column copies (including renames), while
 * skipping aggregates, ambiguous multi-input expressions, and table-only edges.
 */
public class SparkColumnLineageTagProcessor implements LineageProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(SparkColumnLineageTagProcessor.class);

  /** Tag property key marking a tag as sensitive for lineage-based recommendations. */
  public static final String PROP_SENSITIVE = "sensitive";

  private static final Set<String> DEFAULT_SENSITIVE_TAG_NAMES =
      Set.of("pii", "sensitive", "confidential", "phi", "pci");

  private final Supplier<TagDispatcher> tagDispatcherSupplier;
  private final ColumnTagFindingService findingService;

  /** Creates a processor wired to {@link GravitinoEnv} and {@link ColumnTagFindingService}. */
  public SparkColumnLineageTagProcessor() {
    this(() -> GravitinoEnv.getInstance().tagDispatcher(), ColumnTagFindingService.getInstance());
  }

  SparkColumnLineageTagProcessor(
      Supplier<TagDispatcher> tagDispatcherSupplier, ColumnTagFindingService findingService) {
    this.tagDispatcherSupplier = tagDispatcherSupplier;
    this.findingService = findingService;
  }

  @Override
  public OpenLineage.RunEvent process(OpenLineage.RunEvent runEvent) {
    if (runEvent == null
        || runEvent.getJob() == null
        || runEvent.getRun() == null
        || runEvent.getOutputs() == null) {
      return runEvent;
    }

    String metalake = runEvent.getJob().getNamespace();
    String runId = String.valueOf(runEvent.getRun().getRunId());
    Instant eventTime =
        runEvent.getEventTime() != null ? runEvent.getEventTime().toInstant() : Instant.now();

    TagDispatcher tagDispatcher = tagDispatcherSupplier.get();
    if (tagDispatcher == null) {
      return runEvent;
    }

    for (OpenLineage.OutputDataset output : runEvent.getOutputs()) {
      if (output.getFacets() == null || output.getFacets().getAdditionalProperties() == null) {
        continue;
      }
      OpenLineage.DatasetFacet columnLineageFacet =
          output.getFacets().getAdditionalProperties().get("columnLineage");
      if (columnLineageFacet == null || columnLineageFacet.getAdditionalProperties() == null) {
        continue;
      }

      Object fieldsObj = columnLineageFacet.getAdditionalProperties().get("fields");
      if (!(fieldsObj instanceof Map<?, ?> fieldsMap)) {
        continue;
      }

      NameIdentifier destTable = parseTableIdentifier(output.getName());
      if (destTable == null) {
        continue;
      }

      for (Map.Entry<?, ?> entry : fieldsMap.entrySet()) {
        if (!(entry.getKey() instanceof String destColumn)
            || !(entry.getValue() instanceof Map<?, ?> fieldLineage)) {
          continue;
        }
        processFieldLineage(
            metalake, destTable, destColumn, fieldLineage, runId, eventTime, tagDispatcher);
      }
    }
    return runEvent;
  }

  private void processFieldLineage(
      String metalake,
      NameIdentifier destTable,
      String destColumn,
      Map<?, ?> fieldLineage,
      String runId,
      Instant eventTime,
      TagDispatcher tagDispatcher) {
    Object inputFieldsObj = fieldLineage.get("inputFields");
    if (!(inputFieldsObj instanceof List<?> inputs) || inputs.size() != 1) {
      return;
    }
    Object firstInput = inputs.get(0);
    if (!(firstInput instanceof Map<?, ?> inputMap)) {
      return;
    }
    if (!isDirectIdentityCopy(inputMap)) {
      return;
    }

    Object sourceNameObj = inputMap.get("name");
    Object sourceColObj = inputMap.get("field");
    if (!(sourceNameObj instanceof String sourceName)
        || !(sourceColObj instanceof String sourceColumn)) {
      return;
    }

    NameIdentifier sourceTable = parseTableIdentifier(sourceName);
    if (sourceTable == null) {
      return;
    }

    recommendSensitiveTags(
        metalake,
        sourceTable,
        sourceColumn,
        destTable,
        destColumn,
        runId,
        eventTime,
        tagDispatcher);
  }

  private void recommendSensitiveTags(
      String metalake,
      NameIdentifier sourceTable,
      String sourceColumn,
      NameIdentifier destTable,
      String destColumn,
      String runId,
      Instant eventTime,
      TagDispatcher tagDispatcher) {
    try {
      MetadataObject sourceColObj = toColumnObject(sourceTable, sourceColumn);
      Tag[] sourceTags = tagDispatcher.listTagsInfoForMetadataObject(metalake, sourceColObj);
      if (sourceTags == null || sourceTags.length == 0) {
        return;
      }

      MetadataObject destColObj = toColumnObject(destTable, destColumn);
      String[] existingDestTags = tagDispatcher.listTagsForMetadataObject(metalake, destColObj);
      Set<String> existingSet = existingDestTags == null ? Set.of() : Set.of(existingDestTags);

      for (Tag tag : sourceTags) {
        if (isSensitiveTag(tag) && !existingSet.contains(tag.name())) {
          findingService.submitFinding(
              metalake,
              sourceTable,
              sourceColumn,
              destTable,
              destColumn,
              tag.name(),
              runId,
              eventTime);
        }
      }
    } catch (Exception e) {
      LOG.debug(
          "Skipping column lineage tag suggestion for {}.{} -> {}.{}: {}",
          sourceTable,
          sourceColumn,
          destTable,
          destColumn,
          e.getMessage());
    }
  }

  private static boolean isDirectIdentityCopy(Map<?, ?> inputMap) {
    Object transformationsObj = inputMap.get("transformations");
    if (!(transformationsObj instanceof List<?> transformations) || transformations.isEmpty()) {
      return true;
    }
    if (transformations.size() != 1 || !(transformations.get(0) instanceof Map<?, ?> tx)) {
      return false;
    }
    Object type = tx.get("type");
    Object subtype = tx.get("subtype");
    return "DIRECT".equalsIgnoreCase(String.valueOf(type))
        && "IDENTITY".equalsIgnoreCase(String.valueOf(subtype));
  }

  private static boolean isSensitiveTag(Tag tag) {
    if (tag.properties() != null && Boolean.parseBoolean(tag.properties().get(PROP_SENSITIVE))) {
      return true;
    }
    return DEFAULT_SENSITIVE_TAG_NAMES.contains(tag.name().toLowerCase(Locale.ROOT));
  }

  private static NameIdentifier parseTableIdentifier(String datasetName) {
    if (datasetName == null) {
      return null;
    }
    String[] parts = datasetName.split("\\.");
    if (parts.length != 3) {
      return null;
    }
    return NameIdentifier.of(parts[0], parts[1], parts[2]);
  }

  private static MetadataObject toColumnObject(NameIdentifier table, String column) {
    return MetadataObjects.of(
        List.of(table.namespace().level(0), table.namespace().level(1), table.name(), column),
        MetadataObject.Type.COLUMN);
  }
}
