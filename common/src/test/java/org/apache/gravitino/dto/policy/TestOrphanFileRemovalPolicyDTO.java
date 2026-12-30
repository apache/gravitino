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
package org.apache.gravitino.dto.policy;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.requests.PolicyCreateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.policy.IcebergOrphanFileRemovalContent;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestOrphanFileRemovalPolicyDTO {
  @Test
  void createRequestDefaultsAndValidation() throws Exception {
    String json =
        "{\"name\":\"cleanup\",\"policyType\":\"system_iceberg_orphan_file_removal\",\"enabled\":true,\"content\":{}}";
    PolicyCreateRequest request =
        JsonUtils.objectMapper().readValue(json, PolicyCreateRequest.class);
    request.validate();
    Assertions.assertEquals(
        PolicyContents.icebergOrphanFileRemoval(),
        DTOConverters.fromDTO(request.getPolicyContent()));
    String invalid = json.replace("\"content\":{}", "\"content\":{\"olderThanDays\":0}");
    PolicyCreateRequest bad =
        JsonUtils.objectMapper().readValue(invalid, PolicyCreateRequest.class);
    Assertions.assertThrows(IllegalArgumentException.class, bad::validate);
  }

  @Test
  void updateContentRoundTrip() throws Exception {
    String json =
        "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_orphan_file_removal\",\"newContent\":{\"olderThanDays\":7,\"dryRun\":true}}";
    PolicyUpdateRequest request =
        JsonUtils.objectMapper().readValue(json, PolicyUpdateRequest.class);
    request.validate();
    PolicyUpdateRequest.UpdatePolicyContentRequest update =
        (PolicyUpdateRequest.UpdatePolicyContentRequest) request;
    Assertions.assertEquals(
        PolicyContents.icebergOrphanFileRemoval(7, null, true),
        DTOConverters.fromDTO(update.getNewContent()));
    Assertions.assertEquals(
        request,
        JsonUtils.objectMapper()
            .readValue(
                JsonUtils.objectMapper().writeValueAsString(request), PolicyUpdateRequest.class));
  }

  @Test
  void responseRoundTripRetainsTypedContent() throws Exception {
    PolicyContent domain =
        PolicyContents.icebergOrphanFileRemoval(7, "s3://bucket/table/data", true);
    PolicyDTO dto =
        PolicyDTO.builder()
            .withName("cleanup")
            .withPolicyType("system_iceberg_orphan_file_removal")
            .withEnabled(true)
            .withContent(DTOConverters.toDTO(domain))
            .withAudit(AuditDTO.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
            .build();
    PolicyDTO restored =
        JsonUtils.objectMapper()
            .readValue(JsonUtils.objectMapper().writeValueAsString(dto), PolicyDTO.class);
    Assertions.assertEquals(dto, restored);
    Assertions.assertEquals(domain, DTOConverters.fromDTO(restored.content()));
  }

  @Test
  void responseRoundTripWithExecutionPeers() throws Exception {
    PolicyContent domain =
        PolicyContents.icebergOrphanFileRemoval(
            7L,
            "s3://bucket/table/data",
            true,
            true,
            "0 0 3 * * ?",
            "UTC",
            null,
            null,
            ImmutableMap.of("spark.executor.cores", "2"),
            ImmutableMap.of("metalake", "ml"));
    PolicyDTO dto =
        PolicyDTO.builder()
            .withName("cleanup")
            .withPolicyType("system_iceberg_orphan_file_removal")
            .withEnabled(true)
            .withContent(DTOConverters.toDTO(domain))
            .withAudit(AuditDTO.builder().withCreator("test").withCreateTime(Instant.EPOCH).build())
            .build();
    String json = JsonUtils.objectMapper().writeValueAsString(dto);
    Assertions.assertTrue(json.contains("\"timeTrigger\""));
    Assertions.assertFalse(json.contains("\"executionSpec\""));
    PolicyDTO restored = JsonUtils.objectMapper().readValue(json, PolicyDTO.class);
    Assertions.assertEquals(dto, restored);
    Assertions.assertEquals(domain, DTOConverters.fromDTO(restored.content()));
  }

  @Test
  void toDtoPreservesPrefixListingOverride() throws Exception {
    PolicyContent forcedTrue =
        PolicyContents.icebergOrphanFileRemoval(
            7L,
            "s3://bucket/table/data",
            true,
            Boolean.TRUE,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    PolicyContentDTO trueDto = DTOConverters.toDTO(forcedTrue);
    Assertions.assertInstanceOf(PolicyContentDTO.IcebergOrphanFileRemovalContentDTO.class, trueDto);
    Assertions.assertEquals(
        Boolean.TRUE,
        ((PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) trueDto).prefixListing());
    Assertions.assertEquals(forcedTrue, DTOConverters.fromDTO(trueDto));
    Assertions.assertTrue(
        JsonUtils.objectMapper().writeValueAsString(trueDto).contains("\"prefixListing\":true"));

    PolicyContent forcedFalse =
        PolicyContents.icebergOrphanFileRemoval(
            7L, null, false, Boolean.FALSE, null, null, null, null, null, null, null);
    PolicyContentDTO falseDto = DTOConverters.toDTO(forcedFalse);
    Assertions.assertEquals(
        Boolean.FALSE,
        ((PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) falseDto).prefixListing());
    Assertions.assertEquals(forcedFalse, DTOConverters.fromDTO(falseDto));

    PolicyContent omitted =
        PolicyContents.icebergOrphanFileRemoval(7L, "s3://bucket/table/data", true);
    PolicyContentDTO omittedDto = DTOConverters.toDTO(omitted);
    Assertions.assertNull(
        ((PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) omittedDto).prefixListing());
    Assertions.assertEquals(omitted, DTOConverters.fromDTO(omittedDto));
  }

  @ParameterizedTest
  @CsvSource({
    "olderThanDays,3.7",
    "olderThanDays,\"3\"",
    "olderThanDays,true",
    "dryRun,1",
    "dryRun,0",
    "dryRun,\"true\"",
    "prefixListing,1",
    "prefixListing,\"true\"",
    "minIntervalMs,1.9",
    "minIntervalMs,\"100\"",
    "commitTrigger,1",
    "commitTrigger,\"false\"",
    "location,123",
    "location,true",
    "timeTrigger,1",
    "timeTrigger,\"true\"",
    "cronTab,true",
    "timeZone,1",
    "jobOptions,1",
    "updaterOptions,true"
  })
  void rejectInvalidValuesInCreateAndUpdate(String field, String value) {
    assertRejected("{\"" + field + "\":" + value + "}");
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"jobOptions\":{\"k\":1}}", "{\"updaterOptions\":{\"metalake\":true}}"})
  void rejectNonStringMapEntryValues(String content) {
    assertRejected(content);
  }

  private static void assertRejected(String content) {
    String create =
        "{\"name\":\"cleanup\",\"policyType\":\"system_iceberg_orphan_file_removal\","
            + "\"enabled\":true,\"content\":"
            + content
            + "}";
    String update =
        "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_orphan_file_removal\","
            + "\"newContent\":"
            + content
            + "}";
    Assertions.assertThrows(
        JsonProcessingException.class,
        () -> JsonUtils.objectMapper().readValue(create, PolicyCreateRequest.class));
    Assertions.assertThrows(
        JsonProcessingException.class,
        () ->
            JsonUtils.objectMapper()
                .readValue(update, PolicyUpdateRequest.UpdatePolicyContentRequest.class));
  }

  @Test
  void rejectNonUriLocationInCreateAndUpdate() throws Exception {
    String content = "{\"olderThanDays\":3,\"location\":\"s3://bucket/tbl/da ta\"}";
    PolicyCreateRequest create =
        JsonUtils.objectMapper()
            .readValue(
                "{\"name\":\"cleanup\",\"policyType\":\"system_iceberg_orphan_file_removal\","
                    + "\"enabled\":true,\"content\":"
                    + content
                    + "}",
                PolicyCreateRequest.class);
    PolicyUpdateRequest update =
        JsonUtils.objectMapper()
            .readValue(
                "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_orphan_file_removal\","
                    + "\"newContent\":"
                    + content
                    + "}",
                PolicyUpdateRequest.class);
    Assertions.assertTrue(
        Assertions.assertThrows(IllegalArgumentException.class, create::validate)
            .getMessage()
            .contains("location"));
    Assertions.assertTrue(
        Assertions.assertThrows(IllegalArgumentException.class, update::validate)
            .getMessage()
            .contains("location"));
  }

  @Test
  void createAndUpdateValidateRetentionUpperBoundary() throws Exception {
    long maximum = IcebergOrphanFileRemovalContent.MAX_OLDER_THAN_DAYS;
    for (long days : new long[] {maximum, maximum + 1, Long.MAX_VALUE}) {
      String content = "{\"olderThanDays\":" + days + "}";
      PolicyCreateRequest create =
          JsonUtils.objectMapper()
              .readValue(
                  "{\"name\":\"cleanup\",\"policyType\":\"system_iceberg_orphan_file_removal\",\"content\":"
                      + content
                      + "}",
                  PolicyCreateRequest.class);
      PolicyUpdateRequest update =
          JsonUtils.objectMapper()
              .readValue(
                  "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_orphan_file_removal\",\"newContent\":"
                      + content
                      + "}",
                  PolicyUpdateRequest.class);
      if (days == maximum) {
        Assertions.assertDoesNotThrow(create::validate);
        Assertions.assertDoesNotThrow(update::validate);
      } else {
        Assertions.assertTrue(
            Assertions.assertThrows(IllegalArgumentException.class, create::validate)
                .getMessage()
                .contains("olderThanDays"));
        Assertions.assertTrue(
            Assertions.assertThrows(IllegalArgumentException.class, update::validate)
                .getMessage()
                .contains("olderThanDays"));
      }
    }
  }
}
