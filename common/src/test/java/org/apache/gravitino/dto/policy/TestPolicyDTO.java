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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.time.Instant;
import java.util.Optional;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.requests.PolicyCreateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.PolicyExecutionSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicyDTO {

  @Test
  public void testPolicySerDe() throws JsonProcessingException {
    AuditDTO audit = AuditDTO.builder().withCreator("user1").withCreateTime(Instant.now()).build();
    PolicyContentDTO.CustomContentDTO customContent =
        PolicyContentDTO.CustomContentDTO.builder()
            .withCustomRules(ImmutableMap.of("key1", "value1"))
            .withSupportedObjectTypes(
                ImmutableSet.of(MetadataObject.Type.CATALOG, MetadataObject.Type.TABLE))
            .withProperties(ImmutableMap.of("prop1", "value1"))
            .build();

    PolicyDTO policyDTO =
        PolicyDTO.builder()
            .withName("policy_test")
            .withComment("policy comment")
            .withPolicyType("my_compaction")
            .withEnabled(true)
            .withContent(customContent)
            .withAudit(audit)
            .build();

    String serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO);
    PolicyDTO deserPolicyDTO = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(policyDTO, deserPolicyDTO);

    Assertions.assertEquals("policy_test", deserPolicyDTO.name());
    Assertions.assertEquals("policy comment", deserPolicyDTO.comment());
    Assertions.assertEquals("my_compaction", deserPolicyDTO.policyType());
    Assertions.assertTrue(deserPolicyDTO.enabled());
    Assertions.assertEquals(customContent, deserPolicyDTO.content());
    Assertions.assertEquals(audit, deserPolicyDTO.auditInfo());

    // Test policy with inherited
    PolicyDTO policyDTO2 =
        PolicyDTO.builder()
            .withName("policy_test")
            .withComment("policy comment")
            .withPolicyType("my_compaction")
            .withContent(customContent)
            .withAudit(audit)
            .withInherited(Optional.empty())
            .build();

    serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO2);
    PolicyDTO deserPolicyDTO2 = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(policyDTO2, deserPolicyDTO2);
    Assertions.assertEquals(Optional.empty(), deserPolicyDTO2.inherited());

    PolicyDTO policyDTO3 =
        PolicyDTO.builder()
            .withName("policy_test")
            .withComment("policy comment")
            .withPolicyType("my_compaction")
            .withContent(customContent)
            .withAudit(audit)
            .withInherited(Optional.of(false))
            .build();

    serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO3);
    PolicyDTO deserPolicyDTO3 = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(Optional.of(false), deserPolicyDTO3.inherited());

    PolicyDTO policyDTO4 =
        PolicyDTO.builder()
            .withName("policy_test")
            .withComment("policy comment")
            .withPolicyType("my_compaction")
            .withContent(customContent)
            .withAudit(audit)
            .withInherited(Optional.of(true))
            .build();

    serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO4);
    PolicyDTO deserPolicyDTO4 = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(Optional.of(true), deserPolicyDTO4.inherited());
  }

  @Test
  public void testIcebergCompactionPolicySerDe() throws JsonProcessingException {
    AuditDTO audit = AuditDTO.builder().withCreator("user1").withCreateTime(Instant.now()).build();
    PolicyContentDTO.IcebergCompactionContentDTO typedContent =
        PolicyContentDTO.IcebergCompactionContentDTO.builder()
            .withTargetFileSizeBytes(1048576L)
            .withTolerance(0.15D)
            .withMinDeleteFileNumber(1L)
            .withDataFileMseWeight(2L)
            .withDeleteFileNumberWeight(150L)
            .withMaxPartitionNum(99L)
            .withRewriteStrategy("sort")
            .withSortOrder("zorder(c1,c2)")
            .withRewriteOptions(
                ImmutableMap.of("target-file-size-bytes", "1048576", "min-input-files", "2"))
            .build();

    PolicyDTO policyDTO =
        PolicyDTO.builder()
            .withName("iceberg-compaction")
            .withComment("typed policy")
            .withPolicyType("system_iceberg_compaction")
            .withEnabled(true)
            .withContent(typedContent)
            .withAudit(audit)
            .build();

    String serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO);
    PolicyDTO deserPolicyDTO = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);

    Assertions.assertEquals(policyDTO, deserPolicyDTO);
    Assertions.assertInstanceOf(
        PolicyContentDTO.IcebergCompactionContentDTO.class, deserPolicyDTO.content());
  }

  @Test
  public void testIcebergCompactionPolicyDefaultValues() throws JsonProcessingException {
    String json =
        "{"
            + "\"name\":\"iceberg-compaction-default\","
            + "\"comment\":\"typed policy\","
            + "\"policyType\":\"system_iceberg_compaction\","
            + "\"enabled\":true,"
            + "\"content\":{}"
            + "}";

    PolicyDTO policyDTO = JsonUtils.objectMapper().readValue(json, PolicyDTO.class);
    PolicyContentDTO.IcebergCompactionContentDTO contentDTO =
        (PolicyContentDTO.IcebergCompactionContentDTO) policyDTO.content();

    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
        contentDTO.targetFileSizeBytes());
    Assertions.assertEquals(IcebergDataCompactionContent.DEFAULT_TOLERANCE, contentDTO.tolerance());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
        contentDTO.minDeleteFileNumber());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT, contentDTO.dataFileMseWeight());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
        contentDTO.deleteFileNumberWeight());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM, contentDTO.maxPartitionNum());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        contentDTO.rewriteOptions().get(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES,
        contentDTO
            .rewriteOptions()
            .get(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION));
    Assertions.assertEquals(
        Long.toString(IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES),
        contentDTO.rewriteOptions().get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY, contentDTO.rewriteStrategy());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_SORT_ORDER, contentDTO.sortOrder());
    Assertions.assertDoesNotThrow(contentDTO::validate);
  }

  @Test
  public void testAccessControlPolicySerDe() throws JsonProcessingException {
    AuditDTO audit = AuditDTO.builder().withCreator("user1").withCreateTime(Instant.now()).build();
    PolicyContentDTO.AccessControlContentDTO typedContent =
        PolicyContentDTO.AccessControlContentDTO.builder()
            .withPrivileges(
                ImmutableList.of(Privilege.Name.SELECT_TABLE, Privilege.Name.PROBE_TABLE_LIKE))
            .withApplicableRoles(ImmutableList.of("analyst", "auditor"))
            .build();

    PolicyDTO policyDTO =
        PolicyDTO.builder()
            .withName("pii-read")
            .withComment("typed policy")
            .withPolicyType("system_access_control")
            .withEnabled(true)
            .withContent(typedContent)
            .withAudit(audit)
            .build();

    String serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO);
    PolicyDTO deserPolicyDTO = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);

    Assertions.assertEquals(policyDTO, deserPolicyDTO);
    Assertions.assertInstanceOf(
        PolicyContentDTO.AccessControlContentDTO.class, deserPolicyDTO.content());

    PolicyContentDTO.AccessControlContentDTO deserContent =
        (PolicyContentDTO.AccessControlContentDTO) deserPolicyDTO.content();
    Assertions.assertEquals(
        ImmutableList.of(Privilege.Name.SELECT_TABLE, Privilege.Name.PROBE_TABLE_LIKE),
        deserContent.privileges());
    Assertions.assertEquals(ImmutableList.of("analyst", "auditor"), deserContent.applicableRoles());
  }

  @Test
  public void testAccessControlPolicyDeserializesPrivilegeNames() throws JsonProcessingException {
    // Privileges travel as enum names on the wire; a change to that encoding would break every
    // existing policy stored against this type.
    String json =
        "{"
            + "\"name\":\"pii-read\","
            + "\"comment\":\"typed policy\","
            + "\"policyType\":\"system_access_control\","
            + "\"enabled\":true,"
            + "\"content\":{"
            + "\"privileges\":[\"SELECT_TABLE\"],"
            + "\"applicableRoles\":[\"analyst\"]"
            + "}"
            + "}";

    PolicyDTO policyDTO = JsonUtils.objectMapper().readValue(json, PolicyDTO.class);
    PolicyContentDTO.AccessControlContentDTO contentDTO =
        (PolicyContentDTO.AccessControlContentDTO) policyDTO.content();

    Assertions.assertEquals(ImmutableList.of(Privilege.Name.SELECT_TABLE), contentDTO.privileges());
    Assertions.assertEquals(ImmutableList.of("analyst"), contentDTO.applicableRoles());
    Assertions.assertDoesNotThrow(contentDTO::validate);
  }

  @Test
  public void testIcebergCompactionMaintenancePeerFieldsSerDe() throws JsonProcessingException {
    AuditDTO audit = AuditDTO.builder().withCreator("user1").withCreateTime(Instant.now()).build();
    PolicyContentDTO.IcebergCompactionContentDTO typedContent =
        PolicyContentDTO.IcebergCompactionContentDTO.builder()
            .withExecutionSpec(
                PolicyExecutionSpec.of(
                    null,
                    null,
                    true,
                    3_600_000L,
                    ImmutableMap.of("spark.executor.memory", "4g"),
                    ImmutableMap.of("metalake", "ml")))
            .build();

    PolicyDTO policyDTO =
        PolicyDTO.builder()
            .withName("iceberg-compaction-tms")
            .withComment("tms peers")
            .withPolicyType("system_iceberg_compaction")
            .withEnabled(true)
            .withContent(typedContent)
            .withAudit(audit)
            .build();

    String serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO);
    Assertions.assertTrue(serJson.contains("\"commitTrigger\""));
    Assertions.assertTrue(serJson.contains("\"minIntervalMs\""));
    Assertions.assertFalse(serJson.contains("\"timeTrigger\""));
    Assertions.assertFalse(serJson.contains("\"executionSpec\""));
    PolicyDTO deserPolicyDTO = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(policyDTO, deserPolicyDTO);

    PolicyContentDTO.IcebergCompactionContentDTO content =
        (PolicyContentDTO.IcebergCompactionContentDTO) deserPolicyDTO.content();
    Assertions.assertNull(content.timeTrigger());
    Assertions.assertEquals(Boolean.TRUE, content.commitTrigger());
    Assertions.assertEquals(3_600_000L, content.minIntervalMs());
    Assertions.assertEquals("4g", content.jobOptions().get("spark.executor.memory"));
    Assertions.assertEquals("ml", content.updaterOptions().get("metalake"));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  public void testIcebergCompactionScheduledPeerFieldsSerDe() throws JsonProcessingException {
    AuditDTO audit = AuditDTO.builder().withCreator("user1").withCreateTime(Instant.now()).build();
    PolicyContentDTO.IcebergCompactionContentDTO typedContent =
        PolicyContentDTO.IcebergCompactionContentDTO.builder()
            .withExecutionSpec(PolicyExecutionSpec.of("0 0 2 * * ?", "UTC", null, null, null, null))
            .build();

    PolicyDTO policyDTO =
        PolicyDTO.builder()
            .withName("iceberg-compaction-schedule")
            .withComment("scheduled peers")
            .withPolicyType("system_iceberg_compaction")
            .withEnabled(true)
            .withContent(typedContent)
            .withAudit(audit)
            .build();

    String serJson = JsonUtils.objectMapper().writeValueAsString(policyDTO);
    Assertions.assertTrue(serJson.contains("\"timeTrigger\":\"0 0 2 * * ?\""));
    Assertions.assertTrue(serJson.contains("\"timeZone\":\"UTC\""));
    Assertions.assertFalse(serJson.contains("\"commitTrigger\""));
    Assertions.assertFalse(serJson.contains("\"executionSpec\""));
    PolicyDTO deserPolicyDTO = JsonUtils.objectMapper().readValue(serJson, PolicyDTO.class);
    Assertions.assertEquals(policyDTO, deserPolicyDTO);

    PolicyContentDTO.IcebergCompactionContentDTO content =
        (PolicyContentDTO.IcebergCompactionContentDTO) deserPolicyDTO.content();
    Assertions.assertEquals("0 0 2 * * ?", content.timeTrigger());
    Assertions.assertEquals("UTC", content.timeZone());
    Assertions.assertNull(content.commitTrigger());
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  public void testExecutionPeerOptionMapsAreUnmodifiableCopies() {
    PolicyContentDTO.IcebergCompactionContentDTO content =
        PolicyContentDTO.IcebergCompactionContentDTO.builder()
            .withExecutionSpec(
                PolicyExecutionSpec.of(
                    null,
                    null,
                    null,
                    null,
                    ImmutableMap.of("spark.executor.memory", "4g"),
                    ImmutableMap.of("metalake", "ml")))
            .build();

    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> content.jobOptions().put("spark.executor.memory", "8g"));
    Assertions.assertThrows(
        UnsupportedOperationException.class,
        () -> content.updaterOptions().put("metalake", "other"));
    Assertions.assertEquals("4g", content.jobOptions().get("spark.executor.memory"));
    Assertions.assertEquals("ml", content.updaterOptions().get("metalake"));
  }

  @Test
  public void testMaintenancePeerValidateOnDto() {
    PolicyContentDTO.IcebergOrphanFileRemovalContentDTO orphanOnCommit =
        PolicyContentDTO.IcebergOrphanFileRemovalContentDTO.builder()
            .withExecutionSpec(PolicyExecutionSpec.of(null, null, true, null, null, null))
            .build();
    IllegalArgumentException orphanEx =
        Assertions.assertThrows(IllegalArgumentException.class, orphanOnCommit::validate);
    Assertions.assertTrue(orphanEx.getMessage().contains("commitTrigger"));

    // Cron syntax is not validated on the policy API; scheduler registration parses it.
    PolicyContentDTO.IcebergCompactionContentDTO opaqueCron =
        PolicyContentDTO.IcebergCompactionContentDTO.builder()
            .withExecutionSpec(PolicyExecutionSpec.of("a a a a a a", "UTC", null, null, null, null))
            .build();
    Assertions.assertDoesNotThrow(opaqueCron::validate);
  }

  @Test
  public void testRejectsExclusiveTriggerPeersOnCreateAndUpdate() throws JsonProcessingException {
    String bothTriggers =
        "{\"name\":\"p\",\"policyType\":\"system_iceberg_compaction\",\"enabled\":true,"
            + "\"content\":{\"timeTrigger\":\"0 0 2 * * ?\",\"timeZone\":\"UTC\",\"commitTrigger\":true}}";
    PolicyCreateRequest createBoth =
        JsonUtils.objectMapper().readValue(bothTriggers, PolicyCreateRequest.class);
    IllegalArgumentException createBothEx =
        Assertions.assertThrows(IllegalArgumentException.class, createBoth::validate);
    Assertions.assertTrue(createBothEx.getMessage().contains("mutually exclusive"));

    String minWithoutCommit =
        "{\"name\":\"p\",\"policyType\":\"system_iceberg_compaction\",\"enabled\":true,"
            + "\"content\":{\"timeTrigger\":\"0 0 2 * * ?\",\"timeZone\":\"UTC\",\"minIntervalMs\":1000}}";
    PolicyCreateRequest createMin =
        JsonUtils.objectMapper().readValue(minWithoutCommit, PolicyCreateRequest.class);
    IllegalArgumentException createMinEx =
        Assertions.assertThrows(IllegalArgumentException.class, createMin::validate);
    Assertions.assertTrue(createMinEx.getMessage().contains("minIntervalMs"));

    String updateBoth =
        "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_compaction\","
            + "\"newContent\":{\"timeTrigger\":\"0 0 2 * * ?\",\"timeZone\":\"UTC\",\"commitTrigger\":true}}";
    PolicyUpdateRequest update =
        JsonUtils.objectMapper().readValue(updateBoth, PolicyUpdateRequest.class);
    IllegalArgumentException updateEx =
        Assertions.assertThrows(IllegalArgumentException.class, update::validate);
    Assertions.assertTrue(updateEx.getMessage().contains("mutually exclusive"));

    String updateMinWithoutCommit =
        "{\"@type\":\"updateContent\",\"policyType\":\"system_iceberg_compaction\","
            + "\"newContent\":{\"timeTrigger\":\"0 0 2 * * ?\",\"timeZone\":\"UTC\",\"minIntervalMs\":1000}}";
    PolicyUpdateRequest updateMin =
        JsonUtils.objectMapper().readValue(updateMinWithoutCommit, PolicyUpdateRequest.class);
    IllegalArgumentException updateMinEx =
        Assertions.assertThrows(IllegalArgumentException.class, updateMin::validate);
    Assertions.assertTrue(updateMinEx.getMessage().contains("minIntervalMs"));
  }
}
