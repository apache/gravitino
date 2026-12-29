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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.openlineage.server.OpenLineage;
import java.security.Principal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.classification.ColumnTagFinding;
import org.apache.gravitino.classification.ColumnTagFindingService;
import org.apache.gravitino.classification.FindingStatus;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagDispatcher;
import org.junit.jupiter.api.Test;

public class TestSparkColumnLineageTagProcessor {

  @Test
  public void testDirectCopyAndRenameSubmitFindingWhileAggregatesAreSkipped() throws Exception {
    TagDispatcher tagDispatcher = mock(TagDispatcher.class);
    ColumnTagFindingService findingService = new ColumnTagFindingService();
    SparkColumnLineageTagProcessor processor =
        new SparkColumnLineageTagProcessor(() -> tagDispatcher, findingService);

    Tag piiTag = mock(Tag.class);
    when(piiTag.name()).thenReturn("pii");
    when(piiTag.properties())
        .thenReturn(Map.of(SparkColumnLineageTagProcessor.PROP_SENSITIVE, "true"));

    MetadataObject srcEmailCol =
        MetadataObjects.of(List.of("c1", "s1", "customers", "email"), MetadataObject.Type.COLUMN);
    when(tagDispatcher.listTagsInfoForMetadataObject("m1", srcEmailCol))
        .thenReturn(new Tag[] {piiTag});
    when(tagDispatcher.listTagsForMetadataObject(eq("m1"), any())).thenReturn(new String[0]);

    String runId = UUID.randomUUID().toString();
    String json =
        """
        {
          "eventTime": "2026-12-29T02:00:00Z",
          "eventType": "COMPLETE",
          "producer": "https://spark.apache.org",
          "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
          "run": { "runId": "%s" },
          "job": { "namespace": "m1", "name": "spark-etl" },
          "outputs": [
            {
              "namespace": "m1",
              "name": "c1.s2.customers_derived",
              "facets": {
                "columnLineage": {
                  "_producer": "https://spark.apache.org",
                  "_schemaURL": "https://openlineage.io/spec/facets/1-1-0/ColumnLineageDatasetFacet.json",
                  "fields": {
                    "contact_email": {
                      "inputFields": [
                        {
                          "namespace": "m1",
                          "name": "c1.s1.customers",
                          "field": "email",
                          "transformations": [{ "type": "DIRECT", "subtype": "IDENTITY" }]
                        }
                      ]
                    },
                    "email_count": {
                      "inputFields": [
                        {
                          "namespace": "m1",
                          "name": "c1.s1.customers",
                          "field": "email",
                          "transformations": [{ "type": "DIRECT", "subtype": "AGGREGATION" }]
                        }
                      ]
                    }
                  }
                }
              }
            }
          ]
        }
        """
            .formatted(runId);

    OpenLineage.RunEvent event =
        JsonUtils.anyFieldMapper().readValue(json, OpenLineage.RunEvent.class);

    processor.process(event);

    GravitinoAuthorizer allowAll = mock(GravitinoAuthorizer.class);
    when(allowAll.isOwner(any(), any(), any(), any())).thenReturn(true);
    Principal reviewer = () -> "steward";

    List<ColumnTagFinding> findings = findingService.listFindings("m1", null, allowAll, reviewer);
    assertEquals(1, findings.size());
    ColumnTagFinding f = findings.get(0);
    assertEquals(NameIdentifier.of("c1", "s1", "customers"), f.sourceTable());
    assertEquals("email", f.sourceColumn());
    assertEquals(NameIdentifier.of("c1", "s2", "customers_derived"), f.destinationTable());
    assertEquals("contact_email", f.destinationColumn());
    assertEquals("pii", f.suggestedTag());
    assertEquals(FindingStatus.PENDING, f.status());

    // Never applies tag automatically
    verify(tagDispatcher, never()).associateTagsForMetadataObject(any(), any(), any(), any());
  }
}
