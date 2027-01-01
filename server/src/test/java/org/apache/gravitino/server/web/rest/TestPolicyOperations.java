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

import static org.apache.gravitino.Configs.CACHE_ENABLED;
import static org.apache.gravitino.Configs.ENABLE_AUTHORIZATION;
import static org.apache.gravitino.dto.util.DTOConverters.toDTO;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Application;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.dto.policy.PolicyContentDTO;
import org.apache.gravitino.dto.policy.PolicyDTO;
import org.apache.gravitino.dto.requests.PolicyCreateRequest;
import org.apache.gravitino.dto.requests.PolicySetRequest;
import org.apache.gravitino.dto.requests.PolicyUpdateRequest;
import org.apache.gravitino.dto.requests.PolicyUpdatesRequest;
import org.apache.gravitino.dto.responses.BaseResponse;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.ErrorConstants;
import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.PolicyListResponse;
import org.apache.gravitino.dto.responses.PolicyResponse;
import org.apache.gravitino.dto.responses.TagForPolicyAssociationListResponse;
import org.apache.gravitino.dto.util.DTOConverters;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.PolicyAlreadyExistsException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.policy.AllValuesSelector;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.Policy;
import org.apache.gravitino.policy.PolicyChange;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.policy.PolicyDispatcher;
import org.apache.gravitino.policy.PolicyManager;
import org.apache.gravitino.rest.RESTUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.glassfish.jersey.client.HttpUrlConnectorProvider;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;
import org.glassfish.jersey.test.TestProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class TestPolicyOperations extends BaseOperationsTest {

  private static class MockServletRequestFactory extends ServletRequestFactoryBase {

    @Override
    public HttpServletRequest get() {
      HttpServletRequest request = mock(HttpServletRequest.class);
      when(request.getRemoteUser()).thenReturn(null);
      return request;
    }
  }

  private final PolicyManager policyManager = mock(PolicyManager.class);

  private final String metalake = "test_metalake";

  private final AuditInfo testAuditInfo1 =
      AuditInfo.builder().withCreator("user1").withCreateTime(Instant.now()).build();

  @BeforeAll
  public static void setup() throws IllegalAccessException {
    Config config = mock(Config.class);
    Mockito.doReturn(false).when(config).get(CACHE_ENABLED);
    Mockito.doReturn(false).when(config).get(ENABLE_AUTHORIZATION);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);
  }

  @Override
  protected Application configure() {
    try {
      forceSet(
          TestProperties.CONTAINER_PORT, String.valueOf(RESTUtils.findAvailablePort(2000, 3000)));
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    ResourceConfig resourceConfig = new ResourceConfig();
    resourceConfig.register(PolicyOperations.class);
    resourceConfig.register(
        new AbstractBinder() {
          @Override
          protected void configure() {
            bind(policyManager).to(PolicyDispatcher.class).ranked(2);
            bindFactory(MockServletRequestFactory.class).to(HttpServletRequest.class);
          }
        });

    return resourceConfig;
  }

  @Test
  public void testListPolicies() {
    String[] policies = new String[] {"policy1", "policy2"};
    when(policyManager.listPolicies(metalake)).thenReturn(policies);

    Response response =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, response.getMediaType());

    NameListResponse nameListResponse = response.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse.getCode());
    Assertions.assertArrayEquals(policies, nameListResponse.getNames());

    when(policyManager.listPolicies(metalake)).thenReturn(null);
    Response resp1 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp1.getStatus());

    NameListResponse nameListResponse1 = resp1.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse1.getCode());
    Assertions.assertEquals(0, nameListResponse1.getNames().length);

    when(policyManager.listPolicies(metalake)).thenReturn(new String[0]);
    Response resp2 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp2.getStatus());

    NameListResponse nameListResponse2 = resp2.readEntity(NameListResponse.class);
    Assertions.assertEquals(0, nameListResponse2.getCode());
    Assertions.assertEquals(0, nameListResponse2.getNames().length);

    // Test throw NoSuchMetalakeException
    doThrow(new NoSuchMetalakeException("mock error")).when(policyManager).listPolicies(metalake);
    Response resp3 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), resp3.getStatus());

    ErrorResponse errorResp = resp3.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, errorResp.getCode());
    Assertions.assertEquals(NoSuchMetalakeException.class.getSimpleName(), errorResp.getType());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error")).when(policyManager).listPolicies(metalake);
    Response resp4 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp4.getStatus());

    ErrorResponse errorResp1 = resp4.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp1.getType());
  }

  @Test
  public void testRemovedPolicyObjectsEndpoint() {
    Response response =
        target(policyPath(metalake))
            .path("policy1")
            .path("objects")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .get();
    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), response.getStatus());
  }

  @Test
  public void testTagAssociationsForPolicy() {
    String policyName = "policy1";
    String tagName = "tag1";
    TagEntity tag = mock(TagEntity.class);
    when(tag.name()).thenReturn(tagName);
    when(tag.properties()).thenReturn(ImmutableMap.of());
    when(tag.assignment()).thenReturn(Optional.empty());
    when(tag.auditInfo()).thenReturn(testAuditInfo1);
    RelationalEntity<TagEntity> association =
        new RelationalEntity<>(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            NameIdentifier.of(metalake, policyName),
            org.apache.gravitino.Entity.EntityType.POLICY,
            tag);
    TagEntity hidden = mock(TagEntity.class);
    when(hidden.name()).thenReturn("gravitino_hidden_123");
    RelationalEntity<TagEntity> hiddenAssociation =
        new RelationalEntity<>(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            NameIdentifier.of(metalake, policyName),
            org.apache.gravitino.Entity.EntityType.POLICY,
            hidden);
    when(policyManager.listTagAssociationsForPolicy(metalake, policyName))
        .thenReturn(new RelationalEntity<?>[] {association, hiddenAssociation});

    Response response =
        target(policyPath(metalake) + "/" + policyName + "/tags")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), response.getStatus());
    Assertions.assertArrayEquals(
        new String[] {tagName}, response.readEntity(NameListResponse.class).getNames());

    Response detailsResponse =
        target(policyPath(metalake) + "/" + policyName + "/tags")
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), detailsResponse.getStatus());
    TagForPolicyAssociationListResponse details =
        detailsResponse.readEntity(TagForPolicyAssociationListResponse.class);
    details.validate();
    Assertions.assertEquals(1, details.getAssociations().length);
    Assertions.assertSame(
        AllValuesSelector.get(), details.getAssociations()[0].getSelector().toSelector());
  }

  @Test
  public void testListPolicyInfos() {
    ImmutableMap<String, Object> contentFields = ImmutableMap.of("target_file_size_bytes", 1000);
    PolicyContent content =
        PolicyContents.custom(contentFields, ImmutableSet.of(MetadataObject.Type.TABLE), null);
    PolicyEntity policy1 =
        PolicyEntity.builder()
            .withId(1L)
            .withName("policy1")
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withEnabled(false)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();

    PolicyEntity policy2 =
        PolicyEntity.builder()
            .withId(1L)
            .withName("policy2")
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withEnabled(false)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();

    PolicyEntity[] policies = new PolicyEntity[] {policy1, policy2};
    when(policyManager.listPolicyInfos(metalake)).thenReturn(policies);

    Response resp =
        target(policyPath(metalake))
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    PolicyListResponse policyListResp = resp.readEntity(PolicyListResponse.class);
    Assertions.assertEquals(0, policyListResp.getCode());
    Assertions.assertEquals(policies.length, policyListResp.getPolicies().length);

    Assertions.assertEquals(policy1.name(), policyListResp.getPolicies()[0].name());
    Assertions.assertEquals(policy1.comment(), policyListResp.getPolicies()[0].comment());
    Assertions.assertEquals(Optional.empty(), policyListResp.getPolicies()[0].inherited());

    Assertions.assertEquals(policy2.name(), policyListResp.getPolicies()[1].name());
    Assertions.assertEquals(policy2.comment(), policyListResp.getPolicies()[1].comment());
    Assertions.assertEquals(Optional.empty(), policyListResp.getPolicies()[1].inherited());

    // Test return empty array
    when(policyManager.listPolicyInfos(metalake)).thenReturn(new PolicyEntity[0]);
    Response resp2 =
        target(policyPath(metalake))
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp2.getStatus());

    PolicyListResponse policyListResp2 = resp2.readEntity(PolicyListResponse.class);
    Assertions.assertEquals(0, policyListResp2.getCode());
    Assertions.assertEquals(0, policyListResp2.getPolicies().length);
  }

  @Test
  public void testLegacyPolicyContentPreservedOnReadListAndRename() {
    PolicyContent legacyCompactionContent =
        PolicyContents.icebergDataCompaction(
            1000L,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            ImmutableMap.of("delete-ratio-threshold", "0"));
    PolicyContent legacyExpirationContent =
        PolicyContents.icebergSnapshotExpiration(1L, 3000000000L, false);
    PolicyContent validContent = PolicyContents.icebergDataCompaction();

    PolicyEntity legacyCompactionPolicy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("legacy_compaction")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(legacyCompactionContent)
            .withAuditInfo(testAuditInfo1)
            .buildSkippingContentValidation();
    PolicyEntity legacyExpirationPolicy =
        PolicyEntity.builder()
            .withId(2L)
            .withName("legacy_expiration")
            .withPolicyType(Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION)
            .withEnabled(true)
            .withContent(legacyExpirationContent)
            .withAuditInfo(testAuditInfo1)
            .buildSkippingContentValidation();
    PolicyEntity validPolicy =
        PolicyEntity.builder()
            .withId(3L)
            .withName("valid_compaction")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(validContent)
            .withAuditInfo(testAuditInfo1)
            .build();
    PolicyEntity renamedLegacyPolicy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("renamed_legacy_compaction")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(legacyCompactionContent)
            .withAuditInfo(testAuditInfo1)
            .buildSkippingContentValidation();

    when(policyManager.getPolicy(metalake, "legacy_compaction")).thenReturn(legacyCompactionPolicy);
    when(policyManager.listPolicyInfos(metalake))
        .thenReturn(
            new PolicyEntity[] {legacyCompactionPolicy, legacyExpirationPolicy, validPolicy});
    when(policyManager.alterPolicy(
            metalake,
            "legacy_compaction",
            new PolicyChange[] {PolicyChange.rename("renamed_legacy_compaction")}))
        .thenReturn(renamedLegacyPolicy);

    // GET legacy policy succeeds without re-validating stored content.
    try (Response getResp =
        target(policyPath(metalake))
            .path("legacy_compaction")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get()) {
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResp.getStatus());
      PolicyResponse policyResp = getResp.readEntity(PolicyResponse.class);
      Assertions.assertDoesNotThrow(policyResp::validate);
      Assertions.assertEquals("legacy_compaction", policyResp.getPolicy().name());
    }

    // Detailed list succeeds alongside a valid policy and PolicyListResponse.validate() passes.
    try (Response listResp =
        target(policyPath(metalake))
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get()) {
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), listResp.getStatus());
      PolicyListResponse policyListResp = listResp.readEntity(PolicyListResponse.class);
      Assertions.assertDoesNotThrow(policyListResp::validate);
      Assertions.assertEquals(3, policyListResp.getPolicies().length);
      Assertions.assertEquals("legacy_compaction", policyListResp.getPolicies()[0].name());
      Assertions.assertEquals("legacy_expiration", policyListResp.getPolicies()[1].name());
      Assertions.assertEquals("valid_compaction", policyListResp.getPolicies()[2].name());
    }

    // Renaming a legacy policy returns 200 instead of failing response construction.
    PolicyUpdatesRequest renameRequest =
        new PolicyUpdatesRequest(
            Collections.singletonList(
                new PolicyUpdateRequest.RenamePolicyRequest("renamed_legacy_compaction")));
    try (Response renameResp =
        target(policyPath(metalake))
            .path("legacy_compaction")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(renameRequest, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Response.Status.OK.getStatusCode(), renameResp.getStatus());
      PolicyResponse renamedResp = renameResp.readEntity(PolicyResponse.class);
      Assertions.assertDoesNotThrow(renamedResp::validate);
      Assertions.assertEquals("renamed_legacy_compaction", renamedResp.getPolicy().name());
    }
  }

  @Test
  public void testCreatePolicyWithNullRequest() {
    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(new byte[0], MediaType.APPLICATION_JSON_TYPE));

    assertNullRequestBodyRejected(resp);
  }

  @Test
  public void testCreatePolicy() {
    ImmutableMap<String, Object> contentFields = ImmutableMap.of("target_file_size_bytes", 1000);
    PolicyContent content =
        PolicyContents.custom(contentFields, ImmutableSet.of(MetadataObject.Type.TABLE), null);
    PolicyEntity policy1 =
        PolicyEntity.builder()
            .withId(1L)
            .withName("policy1")
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withEnabled(false)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(
            metalake, "policy1", Policy.BuiltInType.CUSTOM, null, false, content))
        .thenReturn(policy1);

    PolicyCreateRequest request =
        new PolicyCreateRequest("policy1", "custom", null, false, toDTO(content));
    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    PolicyResponse policyResp = resp.readEntity(PolicyResponse.class);
    Assertions.assertEquals(0, policyResp.getCode());

    Policy respPolicy = policyResp.getPolicy();
    Assertions.assertEquals(policy1.name(), respPolicy.name());
    Assertions.assertEquals(policy1.comment(), respPolicy.comment());
    Assertions.assertEquals("custom", respPolicy.policyType());
    Assertions.assertEquals(Optional.empty(), respPolicy.inherited());

    // Test throw PolicyAlreadyExistsException
    doThrow(new PolicyAlreadyExistsException("mock error"))
        .when(policyManager)
        .createPolicy(any(), any(), any(), any(), anyBoolean(), any());
    Response resp1 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.CONFLICT.getStatusCode(), resp1.getStatus());

    ErrorResponse errorResp = resp1.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.ALREADY_EXISTS_CODE, errorResp.getCode());
    Assertions.assertEquals(
        PolicyAlreadyExistsException.class.getSimpleName(), errorResp.getType());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error"))
        .when(policyManager)
        .createPolicy(any(), any(), any(), any(), anyBoolean(), any());

    Response resp2 =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp2.getStatus());

    ErrorResponse errorResp1 = resp2.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp1.getType());
  }

  @ParameterizedTest
  @CsvSource({"specId,1.5", "manifestCountThreshold,500.5", "useCaching,0", "useCaching,1"})
  public void testCreateManifestPolicyRejectsInvalidFieldTypes(String field, String value) {
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("rewrite")
            .withPolicyType(Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS)
            .withEnabled(true)
            .withContent(PolicyContents.icebergRewriteManifests())
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(any(), any(), any(), any(), anyBoolean(), any()))
        .thenReturn(policy);
    String json =
        "{\"name\":\"rewrite\",\"policyType\":\"system_iceberg_rewrite_manifests\","
            + "\"enabled\":true,\"content\":{\""
            + field
            + "\":"
            + value
            + "}}";
    try (Response response =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(json, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
    }
    Mockito.verifyNoInteractions(policyManager);
  }

  @Test
  public void testCreatePolicyWithIcebergCompactionType() {
    PolicyContent content =
        PolicyContents.icebergDataCompaction(
            1048576L,
            IcebergDataCompactionContent.DEFAULT_TOLERANCE,
            1L,
            ImmutableMap.of("target-file-size-bytes", "1048576", "min-input-files", "2"));
    PolicyEntity policy1 =
        PolicyEntity.builder()
            .withId(1L)
            .withName("iceberg-compaction")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(
            metalake,
            "iceberg-compaction",
            Policy.BuiltInType.ICEBERG_COMPACTION,
            null,
            true,
            content))
        .thenReturn(policy1);

    PolicyCreateRequest request =
        new PolicyCreateRequest(
            "iceberg-compaction", "system_iceberg_compaction", null, true, toDTO(content));
    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    PolicyResponse policyResp = resp.readEntity(PolicyResponse.class);
    Assertions.assertEquals(0, policyResp.getCode());
    Assertions.assertEquals("system_iceberg_compaction", policyResp.getPolicy().policyType());
  }

  @Test
  public void testCreateAndGetPolicyMasksSensitiveJobOptions() {
    PolicyContent content = compactionContentWithSecret();
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("iceberg-compaction-secret")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(
            metalake,
            "iceberg-compaction-secret",
            Policy.BuiltInType.ICEBERG_COMPACTION,
            null,
            true,
            content))
        .thenReturn(policy);
    when(policyManager.getPolicy(metalake, "iceberg-compaction-secret")).thenReturn(policy);
    when(policyManager.listPolicyInfos(metalake)).thenReturn(new PolicyEntity[] {policy});

    PolicyCreateRequest request =
        new PolicyCreateRequest(
            "iceberg-compaction-secret", "system_iceberg_compaction", null, true, toDTO(content));
    Response createResp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), createResp.getStatus());
    assertMaskedSecret(createResp.readEntity(PolicyResponse.class).getPolicy());

    Response getResp =
        target(policyPath(metalake))
            .path("iceberg-compaction-secret")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResp.getStatus());
    assertMaskedSecret(getResp.readEntity(PolicyResponse.class).getPolicy());

    Response listResp =
        target(policyPath(metalake))
            .queryParam("details", true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), listResp.getStatus());
    assertMaskedSecret(listResp.readEntity(PolicyListResponse.class).getPolicies()[0]);
  }

  @Test
  public void testCreateAndUpdateRejectMaskedJobOptionPlaceholder() {
    IllegalArgumentException maskedPlaceholder =
        new IllegalArgumentException(
            "Property 's3.secret-access-key' cannot be set to the masked placeholder value '"
                + HiddenPropertyMaskUtils.MASKED_VALUE
                + "'");
    when(policyManager.createPolicy(any(), any(), any(), any(), anyBoolean(), any()))
        .thenThrow(maskedPlaceholder);
    when(policyManager.alterPolicy(any(), any(), any())).thenThrow(maskedPlaceholder);

    PolicyContent createContent =
        compactionContentWithOptions(
            ImmutableMap.of(
                "s3.secret-access-key",
                HiddenPropertyMaskUtils.MASKED_VALUE,
                "spark.executor.memory",
                "1g"));
    PolicyCreateRequest createRequest =
        new PolicyCreateRequest(
            "iceberg-compaction-masked",
            "system_iceberg_compaction",
            null,
            true,
            toDTO(createContent));
    Response createResp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(createRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), createResp.getStatus());
    ErrorResponse createError = createResp.readEntity(ErrorResponse.class);
    Assertions.assertTrue(createError.getMessage().contains("s3.secret-access-key"));
    Assertions.assertTrue(createError.getMessage().contains(HiddenPropertyMaskUtils.MASKED_VALUE));
    Mockito.verify(policyManager).createPolicy(any(), any(), any(), any(), anyBoolean(), any());

    PolicyContent updateContent =
        compactionContentWithOptions(
            ImmutableMap.of(
                "s3.secret-access-key",
                HiddenPropertyMaskUtils.MASKED_VALUE,
                "spark.executor.memory",
                "2g"));
    PolicyUpdatesRequest updateRequest =
        new PolicyUpdatesRequest(
            Lists.newArrayList(
                new PolicyUpdateRequest.UpdatePolicyContentRequest(
                    "system_iceberg_compaction", toDTO(updateContent))));
    Response updateResp =
        target(policyPath(metalake))
            .path("iceberg-compaction-masked")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(updateRequest, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), updateResp.getStatus());
    ErrorResponse updateError = updateResp.readEntity(ErrorResponse.class);
    Assertions.assertTrue(updateError.getMessage().contains("s3.secret-access-key"));
    Assertions.assertTrue(updateError.getMessage().contains(HiddenPropertyMaskUtils.MASKED_VALUE));
    Mockito.verify(policyManager).alterPolicy(any(), any(), any());
  }

  @Test
  public void testCreatePolicyWithIcebergCompactionTypeDefaults() {
    PolicyContent content = PolicyContents.icebergDataCompaction();
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("iceberg-compaction-default")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(
            metalake,
            "iceberg-compaction-default",
            Policy.BuiltInType.ICEBERG_COMPACTION,
            null,
            true,
            content))
        .thenReturn(policy);

    PolicyContentDTO.IcebergCompactionContentDTO minimalContent =
        PolicyContentDTO.IcebergCompactionContentDTO.builder().build();
    PolicyCreateRequest request =
        new PolicyCreateRequest(
            "iceberg-compaction-default", "system_iceberg_compaction", null, true, minimalContent);

    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    PolicyResponse policyResp = resp.readEntity(PolicyResponse.class);
    Assertions.assertEquals(0, policyResp.getCode());
    Assertions.assertEquals("system_iceberg_compaction", policyResp.getPolicy().policyType());
  }

  @Test
  public void testCreatePolicyWithIcebergCompactionEnumTypeRejected() {
    PolicyContent content = PolicyContents.icebergDataCompaction();
    PolicyCreateRequest request =
        new PolicyCreateRequest(
            "iceberg-compaction", "ICEBERG_COMPACTION", null, true, toDTO(content));

    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), resp.getStatus());
  }

  @Test
  public void testCreatePolicyUnknownTypeNamedInError() {
    assertCreatePolicyTypeNamedInError(
        "{\"name\":\"p_bogus\",\"comment\":\"\",\"policyType\":\"system_iceberg_bogus\","
            + "\"enabled\":true,\"content\":{}}",
        "Unknown built-in policy type: system_iceberg_bogus");
    assertCreatePolicyTypeNamedInError(
        "{\"name\":\"p_bogus\",\"comment\":\"\",\"policyType\":\"system_iceberg_bogus\","
            + "\"enabled\":true,\"content\":{\"maxPartitionNum\":5}}",
        "Unknown built-in policy type: system_iceberg_bogus");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"{}", "{\"customRules\":{},\"supportedObjectTypes\":[\"TABLE\"]}", "null"})
  public void testCreatePolicyMissingTypeNamedInError(String content) {
    assertCreatePolicyTypeNamedInError(
        "{\"name\":\"p\",\"content\":" + content + "}",
        "\\\"policyType\\\" is required and cannot be empty");
  }

  @ParameterizedTest
  @ValueSource(strings = {"SYSTEM_ICEBERG_COMPACTION", "System_Iceberg_Compaction"})
  public void testCreatePolicyAcceptsMisCasedKnownType(String policyType) {
    PolicyContent content = PolicyContents.icebergDataCompaction();
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("p_upper")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.createPolicy(any(), any(), any(), any(), anyBoolean(), any()))
        .thenAnswer(
            invocation -> {
              Assertions.assertEquals(
                  Policy.BuiltInType.ICEBERG_COMPACTION, invocation.getArgument(2));
              return policy;
            });

    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(
                Entity.entity(
                    "{\"name\":\"p_upper\",\"comment\":\"\",\"policyType\":\""
                        + policyType
                        + "\",\"enabled\":true,\"content\":{\"maxPartitionNum\":5}}",
                    MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(), resp.getStatus(), resp.readEntity(String.class));
  }

  private void assertCreatePolicyTypeNamedInError(String body, String expectedMessage) {
    Response resp =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(body, MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), resp.getStatus());
    String msg = resp.readEntity(String.class);
    Assertions.assertTrue(msg.contains(expectedMessage), msg);
    Assertions.assertFalse(msg.contains("supportedObjectTypes"), msg);
    Assertions.assertFalse(msg.contains("Malformed json request"), msg);
  }

  @Test
  public void testCreatePolicyRejectsDottedName() {
    PolicyContent content =
        PolicyContents.custom(
            ImmutableMap.of("k", "v"), ImmutableSet.of(MetadataObject.Type.TABLE), null);
    PolicyCreateRequest request =
        new PolicyCreateRequest("a.b", "custom", null, false, toDTO(content));

    try (Response response =
        target(policyPath(metalake))
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .post(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      ErrorResponse error = response.readEntity(ErrorResponse.class);
      Assertions.assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
      Assertions.assertTrue(error.getMessage().contains("a.b"));
    }
    Mockito.verify(policyManager, Mockito.never())
        .createPolicy(any(), any(), any(), any(), anyBoolean(), any());
  }

  @Test
  public void testRenamePolicyRejectsDottedName() {
    PolicyUpdatesRequest request =
        new PolicyUpdatesRequest(
            Collections.singletonList(new PolicyUpdateRequest.RenamePolicyRequest("a.b")));

    try (Response response =
        target(policyPath(metalake) + "/policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), response.getStatus());
      ErrorResponse error = response.readEntity(ErrorResponse.class);
      Assertions.assertEquals(ErrorConstants.ILLEGAL_ARGUMENTS_CODE, error.getCode());
      Assertions.assertTrue(error.getMessage().contains("a.b"));
    }
    Mockito.verify(policyManager, Mockito.never()).alterPolicy(any(), any(), any());
  }

  @Test
  public void testGetPolicy() {
    ImmutableMap<String, Object> contentFields = ImmutableMap.of("target_file_size_bytes", 1000);
    PolicyContent content =
        PolicyContents.custom(contentFields, ImmutableSet.of(MetadataObject.Type.TABLE), null);
    PolicyEntity policy1 =
        PolicyEntity.builder()
            .withId(1L)
            .withName("policy1")
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withEnabled(false)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.getPolicy(metalake, "policy1")).thenReturn(policy1);

    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    PolicyResponse policyResp = resp.readEntity(PolicyResponse.class);
    Assertions.assertEquals(0, policyResp.getCode());

    Policy respPolicy = policyResp.getPolicy();
    Assertions.assertEquals(policy1.name(), respPolicy.name());
    Assertions.assertEquals(policy1.comment(), respPolicy.comment());
    Assertions.assertEquals(Optional.empty(), respPolicy.inherited());

    // Test throw NoSuchPolicyException
    doThrow(new NoSuchPolicyException("mock error"))
        .when(policyManager)
        .getPolicy(metalake, "policy1");

    Response resp2 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), resp2.getStatus());

    ErrorResponse errorResp = resp2.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, errorResp.getCode());
    Assertions.assertEquals(NoSuchPolicyException.class.getSimpleName(), errorResp.getType());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error")).when(policyManager).getPolicy(metalake, "policy1");

    Response resp3 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp3.getStatus());

    ErrorResponse errorResp1 = resp3.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp1.getType());
  }

  @Test
  public void testAlterPolicyWithNullRequest() {
    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(new byte[0], MediaType.APPLICATION_JSON_TYPE));

    assertNullRequestBodyRejected(resp);
  }

  @Test
  void testRenamePolicyToExistingName() {
    PolicyAlreadyExistsException exception =
        new PolicyAlreadyExistsException("Policy existing already exists");
    doThrow(exception).when(policyManager).alterPolicy(any(), any(), any(PolicyChange.class));
    PolicyUpdatesRequest request =
        new PolicyUpdatesRequest(
            Collections.singletonList(new PolicyUpdateRequest.RenamePolicyRequest("existing")));
    try (Response response =
        target(policyPath(metalake) + "/policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE))) {
      Assertions.assertEquals(Response.Status.CONFLICT.getStatusCode(), response.getStatus());
      ErrorResponse error = response.readEntity(ErrorResponse.class);
      Assertions.assertEquals(ErrorConstants.ALREADY_EXISTS_CODE, error.getCode());
      Assertions.assertEquals(PolicyAlreadyExistsException.class.getSimpleName(), error.getType());
      Assertions.assertTrue(error.getMessage().contains(exception.getMessage()));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"SYSTEM_ICEBERG_COMPACTION", "System_Iceberg_Compaction"})
  public void testAlterPolicyContentAcceptsMisCasedKnownType(String policyType) {
    PolicyContent content = PolicyContents.icebergDataCompaction();
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("p_upper")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.alterPolicy(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              PolicyChange.UpdateContent change = invocation.getArgument(2);
              Assertions.assertEquals(
                  Policy.BuiltInType.ICEBERG_COMPACTION.policyType(), change.getPolicyType());
              return policy;
            });

    Response resp =
        target(policyPath(metalake))
            .path("p_upper")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(
                Entity.entity(
                    "{\"updates\":[{\"@type\":\"updateContent\","
                        + "\"policyType\":\""
                        + policyType
                        + "\",\"newContent\":{\"maxPartitionNum\":5}}]}",
                    MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(
        Response.Status.OK.getStatusCode(), resp.getStatus(), resp.readEntity(String.class));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"{}", "{\"customRules\":{},\"supportedObjectTypes\":[\"TABLE\"]}", "null"})
  public void testAlterPolicyContentMissingTypeNamedInError(String content) {
    Response resp =
        target(policyPath(metalake))
            .path("p_missing")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(
                Entity.entity(
                    "{\"updates\":[{\"@type\":\"updateContent\",\"newContent\":" + content + "}]}",
                    MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), resp.getStatus());
    String msg = resp.readEntity(String.class);
    Assertions.assertTrue(msg.contains("\\\"policyType\\\" must not be null"), msg);
  }

  @Test
  public void testAlterPolicyContentUnknownTypeNamedInError() {
    Response resp =
        target(policyPath(metalake))
            .path("p_bogus")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(
                Entity.entity(
                    "{\"updates\":[{\"@type\":\"updateContent\","
                        + "\"policyType\":\"system_iceberg_bogus\","
                        + "\"newContent\":{\"maxPartitionNum\":5}}]}",
                    MediaType.APPLICATION_JSON_TYPE));
    Assertions.assertEquals(Response.Status.BAD_REQUEST.getStatusCode(), resp.getStatus());
    String msg = resp.readEntity(String.class);
    Assertions.assertTrue(msg.contains("Unknown built-in policy type: system_iceberg_bogus"), msg);
  }

  @Test
  public void testAlterPolicy() {
    ImmutableMap<String, Object> contentFields = ImmutableMap.of("target_file_size_bytes", 1000);
    PolicyContent content =
        PolicyContents.custom(contentFields, ImmutableSet.of(MetadataObject.Type.TABLE), null);
    PolicyEntity newPolicy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("new_policy1")
            .withPolicyType(Policy.BuiltInType.CUSTOM)
            .withComment("new policy1 comment")
            .withEnabled(false)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();

    PolicyChange[] changes =
        new PolicyChange[] {
          PolicyChange.rename("new_policy1"),
          PolicyChange.updateComment("new policy1 comment"),
          PolicyChange.updateContent("custom", content)
        };

    when(policyManager.alterPolicy(metalake, "policy1", changes)).thenReturn(newPolicy);

    PolicyUpdateRequest[] requests =
        new PolicyUpdateRequest[] {
          new PolicyUpdateRequest.RenamePolicyRequest("new_policy1"),
          new PolicyUpdateRequest.UpdatePolicyCommentRequest("new policy1 comment"),
          new PolicyUpdateRequest.UpdatePolicyContentRequest("custom", toDTO(content))
        };
    PolicyUpdatesRequest request = new PolicyUpdatesRequest(Lists.newArrayList(requests));
    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    PolicyResponse policyResp = resp.readEntity(PolicyResponse.class);
    Assertions.assertEquals(0, policyResp.getCode());

    Policy respPolicy = policyResp.getPolicy();
    Assertions.assertEquals(newPolicy.name(), respPolicy.name());
    Assertions.assertEquals(newPolicy.comment(), respPolicy.comment());
    Assertions.assertEquals(Optional.empty(), respPolicy.inherited());

    // Test throw NoSuchPolicyException
    doThrow(new NoSuchPolicyException("mock error"))
        .when(policyManager)
        .alterPolicy(any(), any(), any());

    Response resp1 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.NOT_FOUND.getStatusCode(), resp1.getStatus());

    ErrorResponse errorResp = resp1.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.NOT_FOUND_CODE, errorResp.getCode());
    Assertions.assertEquals(NoSuchPolicyException.class.getSimpleName(), errorResp.getType());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error"))
        .when(policyManager)
        .alterPolicy(any(), any(), any());

    Response resp2 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .put(Entity.entity(request, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp2.getStatus());

    ErrorResponse errorResp1 = resp2.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp1.getType());
  }

  @Test
  public void testSetPolicy() {
    PolicySetRequest req = new PolicySetRequest(true);
    doNothing().when(policyManager).enablePolicy(any(), any());

    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .property(HttpUrlConnectorProvider.SET_METHOD_WORKAROUND, true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .method("PATCH", Entity.entity(req, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    BaseResponse baseResponse = resp.readEntity(BaseResponse.class);
    Assertions.assertEquals(0, baseResponse.getCode());

    req = new PolicySetRequest(false);
    doNothing().when(policyManager).disablePolicy(any(), any());

    Response resp1 =
        target(policyPath(metalake))
            .path("policy1")
            .property(HttpUrlConnectorProvider.SET_METHOD_WORKAROUND, true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .method("PATCH", Entity.entity(req, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp1.getStatus());
    BaseResponse baseResponse1 = resp1.readEntity(BaseResponse.class);
    Assertions.assertEquals(0, baseResponse1.getCode());
  }

  // Test to check exception on failure in set policy is dynamic based on enable/disable
  @Test
  public void testSetPolicyDisableFailure() {
    PolicySetRequest req = new PolicySetRequest(false);
    doThrow(new RuntimeException("mock disable exception"))
        .when(policyManager)
        .disablePolicy(any(), any());
    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .property(HttpUrlConnectorProvider.SET_METHOD_WORKAROUND, true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .method("PATCH", Entity.entity(req, MediaType.APPLICATION_JSON_TYPE));

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp.getStatus());

    ErrorResponse errorResp = resp.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp.getType());
  }

  @Test
  public void testSetPolicyWithNullRequest() {
    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .property(HttpUrlConnectorProvider.SET_METHOD_WORKAROUND, true)
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .method("PATCH", Entity.entity("null", MediaType.APPLICATION_JSON_TYPE));

    assertNullRequestBodyRejected(resp);
  }

  @Test
  public void testDeletePolicy() {
    when(policyManager.deletePolicy(metalake, "policy1")).thenReturn(true);

    Response resp =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .delete();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp.getStatus());
    Assertions.assertEquals(MediaType.APPLICATION_JSON_TYPE, resp.getMediaType());

    DropResponse dropResp = resp.readEntity(DropResponse.class);
    Assertions.assertEquals(0, dropResp.getCode());
    Assertions.assertTrue(dropResp.dropped());

    when(policyManager.deletePolicy(metalake, "policy1")).thenReturn(false);
    Response resp1 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .delete();

    Assertions.assertEquals(Response.Status.OK.getStatusCode(), resp1.getStatus());

    DropResponse dropResp1 = resp1.readEntity(DropResponse.class);
    Assertions.assertEquals(0, dropResp1.getCode());
    Assertions.assertFalse(dropResp1.dropped());

    // Test throw RuntimeException
    doThrow(new RuntimeException("mock error")).when(policyManager).deletePolicy(any(), any());

    Response resp2 =
        target(policyPath(metalake))
            .path("policy1")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .delete();

    Assertions.assertEquals(
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(), resp2.getStatus());

    ErrorResponse errorResp1 = resp2.readEntity(ErrorResponse.class);
    Assertions.assertEquals(ErrorConstants.INTERNAL_ERROR_CODE, errorResp1.getCode());
    Assertions.assertEquals(RuntimeException.class.getSimpleName(), errorResp1.getType());
  }

  private String policyPath(String metalake) {
    return "/metalakes/" + metalake + "/policies";
  }

  private static PolicyContent compactionContentWithSecret() {
    return compactionContentWithOptions(
        ImmutableMap.of(
            "s3.secret-access-key", "super-secret",
            "spark.executor.memory", "1g"));
  }

  private static PolicyContent compactionContentWithOptions(Map<String, String> jobOptions) {
    IcebergDataCompactionContent defaults =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    return PolicyContents.icebergDataCompaction(
        defaults.targetFileSizeBytes(),
        defaults.tolerance(),
        defaults.minDeleteFileNumber(),
        defaults.dataFileMseWeight(),
        defaults.deleteFileNumberWeight(),
        defaults.maxPartitionNum(),
        defaults.rewriteStrategy(),
        defaults.sortOrder(),
        defaults.rewriteOptions(),
        null,
        null,
        null,
        null,
        jobOptions,
        null);
  }

  private static void assertMaskedSecret(PolicyDTO policy) {
    PolicyContentDTO.IcebergCompactionContentDTO content =
        (PolicyContentDTO.IcebergCompactionContentDTO) policy.content();
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, content.jobOptions().get("s3.secret-access-key"));
    Assertions.assertEquals("1g", content.jobOptions().get("spark.executor.memory"));
    Assertions.assertFalse(content.jobOptions().containsValue("super-secret"));
  }

  @Test
  public void testMaskedPolicyContentKeepsAllOtherFields() {
    Map<String, String> secret = ImmutableMap.of("s3.secret-access-key", "super-secret");
    String cron = "0 0 2 * * ?";
    String zone = "Asia/Shanghai";
    Map<Policy.BuiltInType, PolicyContent> contents =
        ImmutableMap.of(
            Policy.BuiltInType.ICEBERG_COMPACTION,
            PolicyContents.icebergDataCompaction(
                268435456L,
                0.2D,
                2L,
                3L,
                4L,
                5L,
                "sort",
                "id",
                null,
                cron,
                zone,
                false,
                null,
                secret,
                null),
            Policy.BuiltInType.ICEBERG_ORPHAN_FILE_REMOVAL,
            PolicyContents.icebergOrphanFileRemoval(
                4L, "s3://bucket/t", true, true, cron, zone, false, null, secret, null),
            Policy.BuiltInType.ICEBERG_SNAPSHOT_EXPIRATION,
            PolicyContents.icebergSnapshotExpiration(
                7L, 3L, true, cron, zone, false, null, secret, null),
            Policy.BuiltInType.ICEBERG_REWRITE_MANIFESTS,
            PolicyContents.icebergRewriteManifests(
                20L, 1, true, cron, zone, false, null, secret, null));

    contents.forEach(
        (type, content) -> {
          PolicyEntity policy =
              PolicyEntity.builder()
                  .withId(1L)
                  .withName("masked")
                  .withNamespace(NamespaceUtil.ofPolicy("metalake1"))
                  .withPolicyType(type)
                  .withEnabled(true)
                  .withContent(content)
                  .withAuditInfo(
                      AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build())
                  .build();
          ObjectNode expected = JsonUtils.objectMapper().valueToTree(DTOConverters.toDTO(content));
          ((ObjectNode) expected.get("jobOptions"))
              .put("s3.secret-access-key", HiddenPropertyMaskUtils.MASKED_VALUE);
          Assertions.assertEquals(
              expected,
              JsonUtils.objectMapper()
                  .valueToTree(PolicyOperations.toDTO(policy, Optional.empty()).content()));
        });
  }

  @Test
  public void testGetPolicyKeepsDeclaredNonSecretOptionKeysPlaintext() {
    PolicyContent content =
        compactionContentWithOptions(
            ImmutableMap.of(
                "s3.path-style-access",
                "true",
                "header.X-Iceberg-Access-Delegation",
                "vended-credentials",
                "s3.secret-access-key",
                "super-secret"));
    PolicyEntity policy =
        PolicyEntity.builder()
            .withId(1L)
            .withName("iceberg-compaction-options")
            .withPolicyType(Policy.BuiltInType.ICEBERG_COMPACTION)
            .withEnabled(true)
            .withContent(content)
            .withAuditInfo(testAuditInfo1)
            .build();
    when(policyManager.getPolicy(metalake, "iceberg-compaction-options")).thenReturn(policy);

    Response getResp =
        target(policyPath(metalake))
            .path("iceberg-compaction-options")
            .request(MediaType.APPLICATION_JSON_TYPE)
            .accept("application/vnd.gravitino.v1+json")
            .get();
    Assertions.assertEquals(Response.Status.OK.getStatusCode(), getResp.getStatus());
    PolicyContentDTO.IcebergCompactionContentDTO dto =
        (PolicyContentDTO.IcebergCompactionContentDTO)
            getResp.readEntity(PolicyResponse.class).getPolicy().content();
    Assertions.assertEquals("true", dto.jobOptions().get("s3.path-style-access"));
    Assertions.assertEquals(
        "vended-credentials", dto.jobOptions().get("header.X-Iceberg-Access-Delegation"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, dto.jobOptions().get("s3.secret-access-key"));
  }
}
