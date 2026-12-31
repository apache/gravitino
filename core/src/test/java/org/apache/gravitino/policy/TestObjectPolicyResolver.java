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
package org.apache.gravitino.policy;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.tag.EffectiveTagResolver;
import org.apache.gravitino.tag.EffectiveTagResolver.ResolvedTag;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestObjectPolicyResolver {

  private static final String METALAKE = "metalake";
  private static final MetadataObject OBJECT =
      MetadataObjects.of(Arrays.asList("catalog", "schema", "table"), MetadataObject.Type.TABLE);
  private static final MetadataObject CATALOG =
      MetadataObjects.of(Collections.singletonList("catalog"), MetadataObject.Type.CATALOG);

  private EntityStore entityStore;
  private SupportsRelationOperations relationOperations;
  private EffectiveTagResolver effectiveTagResolver;
  private ObjectPolicyResolver resolver;

  @BeforeEach
  public void setUp() {
    entityStore = mock(EntityStore.class);
    relationOperations = mock(SupportsRelationOperations.class);
    effectiveTagResolver = mock(EffectiveTagResolver.class);
    when(entityStore.relationOperations()).thenReturn(relationOperations);
    resolver = new ObjectPolicyResolver(entityStore, effectiveTagResolver);
  }

  /** Verifies OR, case-sensitive, valueless and inherited matching without duplicate policies. */
  @Test
  public void testResolveNamedValuesSelector() throws Exception {
    PolicyEntity selected = policy(10L, "selected", true);
    for (String[] values :
        new String[][] {{"finance"}, {"misc", "risk"}, {"finance", "risk"}, {"Finance"}, {}}) {
      TagAssignment assignment =
          values.length == 0 ? TagAssignment.noValue() : TagAssignment.ofValues(values);
      TagEntity tagged = tag(1L, "domain", assignment).copyWithInherited(true);
      when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
          .thenReturn(new ResolvedTag[] {new ResolvedTag(tagged, CATALOG)});
      when(relationOperations.batchListEntitiesByRelation(
              SupportsRelationOperations.Type.POLICY_TAG_REL,
              List.of(tagged.nameIdentifier()),
              Entity.EntityType.TAG))
          .thenReturn(List.of(relation(tagged, selected, TagValuesSelector.of("finance", "risk"))));
      ObjectPolicyResolver.Match[] matches = resolver.resolveMatches(METALAKE, OBJECT);
      boolean expected =
          Arrays.stream(values).anyMatch(value -> value.equals("finance") || value.equals("risk"));
      Assertions.assertEquals(expected ? 1 : 0, matches.length);
      if (expected) {
        Assertions.assertEquals("selected", matches[0].policy().name());
        Assertions.assertTrue(matches[0].policy().inherited().orElseThrow());
        Assertions.assertEquals(List.of(CATALOG), matches[0].sources());
      }
    }
  }

  @Test
  public void testResolveByPresenceAndValueSelector() throws Exception {
    TagEntity domain =
        tag(1L, "domain", TagAssignment.ofValues("finance")).copyWithInherited(false);
    TagEntity classified = tag(2L, "classified", TagAssignment.noValue()).copyWithInherited(true);
    PolicyEntity selected = policy(10L, "selected", true);
    PolicyEntity disabled = policy(11L, "disabled", false);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(
            new ResolvedTag[] {
              new ResolvedTag(domain, OBJECT), new ResolvedTag(classified, CATALOG)
            });
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            Arrays.asList(
                NameIdentifierUtil.ofTag(METALAKE, "domain"),
                NameIdentifierUtil.ofTag(METALAKE, "classified")),
            Entity.EntityType.TAG))
        .thenReturn(
            Arrays.asList(
                relation(domain, selected, TagValueSelector.of("finance")),
                relation(classified, selected, AllValuesSelector.get()),
                relation(classified, disabled, AllValuesSelector.get())));

    PolicyEntity[] policies = resolver.resolve(METALAKE, OBJECT);

    Assertions.assertArrayEquals(new PolicyEntity[] {selected}, policies);
    Assertions.assertFalse(policies[0].inherited().orElseThrow());

    ObjectPolicyResolver.Match[] matches = resolver.resolveMatches(METALAKE, OBJECT);
    Assertions.assertEquals(1, matches.length);
    Assertions.assertEquals(List.of(OBJECT, CATALOG), matches[0].sources());
  }

  /** Resolves policy bindings saved before strict value validation without normalizing values. */
  @Test
  public void testResolveLegacyStoredSelector() throws Exception {
    TagEntity tag = tag(1L, "domain", TagAssignment.ofValues("finance "));
    PolicyEntity selected = policy(10L, "selected", true);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(tag, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(tag.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(
            List.of(
                new RelationalEntity<>(
                    SupportsRelationOperations.Type.POLICY_TAG_REL,
                    tag.nameIdentifier(),
                    Entity.EntityType.TAG,
                    selected,
                    "{\"type\":\"TAG_VALUE\",\"value\":\"finance \"}")));
    Assertions.assertArrayEquals(new PolicyEntity[] {selected}, resolver.resolve(METALAKE, OBJECT));
  }

  @Test
  void testRequestResolutionCachesOnlyMatchedAccessPolicies() throws Exception {
    AuthorizationRequestContext context = new AuthorizationRequestContext();
    TagEntity domain = tag(1L, "domain", TagAssignment.ofValues("finance"));
    PolicyEntity access =
        PolicyEntity.builder()
            .withId(11L)
            .withName("read_finance")
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ACCESS_CONTROL)
            .withEnabled(true)
            .withContent(
                PolicyContents.accessControl(
                    List.of(Privilege.Name.SELECT_TABLE), List.of("analyst")))
            .withAuditInfo(audit())
            .build();
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT, context))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(domain, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(domain.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(
            List.of(
                relation(domain, policy(10L, "custom", true), AllValuesSelector.get()),
                relation(domain, access, TagValueSelector.of("finance"))));

    List<PolicyEntity> policies = resolver.resolve(METALAKE, OBJECT, context);
    Assertions.assertEquals(List.of(access), policies);
    Assertions.assertSame(policies, resolver.resolve(METALAKE, OBJECT, context));
    verify(effectiveTagResolver).resolveWithSources(METALAKE, OBJECT, context);
  }

  @Test
  public void testResolveMissingSelectorAsAllValues() throws Exception {
    TagEntity domain = tag(1L, "domain", TagAssignment.ofValues("finance")).copyWithInherited(true);
    PolicyEntity policy = policy(10L, "policy", true);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(domain, CATALOG)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            Collections.singletonList(NameIdentifierUtil.ofTag(METALAKE, "domain")),
            Entity.EntityType.TAG))
        .thenReturn(
            Collections.singletonList(
                new RelationalEntity<>(
                    SupportsRelationOperations.Type.POLICY_TAG_REL,
                    domain.nameIdentifier(),
                    Entity.EntityType.TAG,
                    policy,
                    null)));

    PolicyEntity[] policies = resolver.resolve(METALAKE, OBJECT);
    Assertions.assertArrayEquals(new PolicyEntity[] {policy}, policies);
    Assertions.assertTrue(policies[0].inherited().orElseThrow());
    Assertions.assertEquals(
        List.of(CATALOG), resolver.resolveMatches(METALAKE, OBJECT)[0].sources());
  }

  @Test
  public void testSameTagNameFromAnotherMetalakeDoesNotMatch() throws Exception {
    TagEntity domain = tag(1L, "domain", TagAssignment.noValue());
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(domain, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(domain.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(
            List.of(
                new RelationalEntity<>(
                    SupportsRelationOperations.Type.POLICY_TAG_REL,
                    NameIdentifierUtil.ofTag("other", "domain"),
                    Entity.EntityType.TAG,
                    policy(10L, "policy", true),
                    null)));
    Assertions.assertEquals(0, resolver.resolve(METALAKE, OBJECT).length);
  }

  @Test
  public void testDropNonMatchingSelector() throws Exception {
    TagEntity domain = tag(1L, "domain", TagAssignment.ofValues("engineering"));
    PolicyEntity policy = policy(10L, "policy", true);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(domain, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            Collections.singletonList(NameIdentifierUtil.ofTag(METALAKE, "domain")),
            Entity.EntityType.TAG))
        .thenReturn(
            Collections.singletonList(relation(domain, policy, TagValueSelector.of("finance"))));

    Assertions.assertEquals(0, resolver.resolve(METALAKE, OBJECT).length);
    Assertions.assertEquals(0, resolver.resolveMatches(METALAKE, OBJECT).length);
  }

  @Test
  public void testSelectPolicyWhenAnySelectorMatches() throws Exception {
    TagEntity domain = tag(1L, "domain", TagAssignment.ofValues("finance"));
    TagEntity classified = tag(2L, "classified", TagAssignment.ofValues("public"));
    PolicyEntity policy = policy(10L, "policy", true);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(
            new ResolvedTag[] {
              new ResolvedTag(domain, OBJECT), new ResolvedTag(classified, OBJECT)
            });
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            Arrays.asList(
                NameIdentifierUtil.ofTag(METALAKE, "domain"),
                NameIdentifierUtil.ofTag(METALAKE, "classified")),
            Entity.EntityType.TAG))
        .thenReturn(
            Arrays.asList(
                relation(domain, policy, TagValueSelector.of("finance")),
                relation(classified, policy, TagValueSelector.of("pii"))));

    Assertions.assertArrayEquals(new PolicyEntity[] {policy}, resolver.resolve(METALAKE, OBJECT));
  }

  @Test
  public void testChildTagValueOverrideDropsAncestorTagValuePolicy() throws Exception {
    // Effective tags after override: table data_domain=risk (catalog finance is shadowed).
    TagEntity domain =
        tag(1L, "data_domain", TagAssignment.ofValues("risk")).copyWithInherited(false);
    PolicyEntity financePolicy = policy(30L, "finance-policy", true);
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(domain, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            Collections.singletonList(NameIdentifierUtil.ofTag(METALAKE, "data_domain")),
            Entity.EntityType.TAG))
        .thenReturn(
            Collections.singletonList(
                relation(domain, financePolicy, TagValueSelector.of("finance"))));

    Assertions.assertEquals(0, resolver.resolve(METALAKE, OBJECT).length);
    Assertions.assertEquals(0, resolver.resolveMatches(METALAKE, OBJECT).length);
  }

  @Test
  public void testBatchSharesPolicyReadAndPreservesSelectors() throws Exception {
    MetadataObject column =
        MetadataObjects.of(
            Arrays.asList("catalog", "schema", "table", "column"), MetadataObject.Type.COLUMN);
    TagEntity tableTag = tag(1L, "domain", TagAssignment.ofValues("finance"));
    TagEntity columnTag = tag(1L, "domain", TagAssignment.ofValues("engineering"));
    PolicyEntity policy = policy(10L, "selected", true);
    Map<MetadataObject, ResolvedTag[]> tags = new LinkedHashMap<>();
    tags.put(
        OBJECT, new ResolvedTag[] {new ResolvedTag(tableTag.copyWithInherited(false), OBJECT)});
    tags.put(
        column, new ResolvedTag[] {new ResolvedTag(columnTag.copyWithInherited(true), CATALOG)});
    when(effectiveTagResolver.resolveWithSources(METALAKE, List.of(OBJECT, column)))
        .thenReturn(tags);
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(NameIdentifierUtil.ofTag(METALAKE, "domain")),
            Entity.EntityType.TAG))
        .thenReturn(List.of(relation(tableTag, policy, TagValueSelector.of("finance"))));

    Map<MetadataObject, PolicyEntity[]> result =
        resolver.resolve(METALAKE, List.of(OBJECT, column));

    Assertions.assertEquals(1, result.get(OBJECT).length);
    Assertions.assertFalse(result.get(OBJECT)[0].inherited().orElseThrow());
    Assertions.assertEquals(0, result.get(column).length);
    verify(relationOperations, times(1))
        .batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(NameIdentifierUtil.ofTag(METALAKE, "domain")),
            Entity.EntityType.TAG);
  }

  /** Verifies distinct column tags do not cause every column to scan all policy relations. */
  @Test
  public void testBatchVisitsOnlyRelationsForEffectiveTags() throws Exception {
    List<MetadataObject> objects = new ArrayList<>();
    Map<MetadataObject, ResolvedTag[]> tags = new LinkedHashMap<>();
    List<NameIdentifier> tagIdentifiers = new ArrayList<>();
    List<RelationalEntity<?>> relations = new ArrayList<>();
    List<PolicyEntity> expectedPolicies = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      MetadataObject column =
          MetadataObjects.of(
              List.of("catalog", "schema", "table", "column_" + i), MetadataObject.Type.COLUMN);
      TagEntity tag = tag(i, "tag_" + i, TagAssignment.noValue()).copyWithInherited(false);
      PolicyEntity policy = policy(1000L + i, "policy_" + i, true);
      objects.add(column);
      tags.put(column, new ResolvedTag[] {new ResolvedTag(tag, column)});
      tagIdentifiers.add(tag.nameIdentifier());
      relations.add(spy(relation(tag, policy, AllValuesSelector.get())));
      expectedPolicies.add(policy);
    }
    MetadataObject untagged =
        MetadataObjects.of(
            List.of("catalog", "schema", "table", "untagged"), MetadataObject.Type.COLUMN);
    objects.add(untagged);
    tags.put(untagged, new ResolvedTag[0]);
    when(effectiveTagResolver.resolveWithSources(METALAKE, objects)).thenReturn(tags);
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL, tagIdentifiers, Entity.EntityType.TAG))
        .thenReturn(relations);

    Map<MetadataObject, PolicyEntity[]> result = resolver.resolve(METALAKE, objects);

    Assertions.assertEquals(objects.size(), result.size());
    for (int i = 0; i < expectedPolicies.size(); i++) {
      Assertions.assertArrayEquals(
          new PolicyEntity[] {expectedPolicies.get(i)}, result.get(objects.get(i)));
      // One visit to build the index and one visit for the column that owns this tag.
      verify(relations.get(i), times(2)).source();
    }
    Assertions.assertEquals(0, result.get(untagged).length);
    verify(relationOperations, times(1))
        .batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL, tagIdentifiers, Entity.EntityType.TAG);
  }

  /**
   * Verifies indexed matching retains relation order, deduplication and direct-match precedence.
   */
  @Test
  public void testBatchIndexPreservesPolicyOrderAndInheritance() throws Exception {
    TagEntity direct = tag(1L, "direct", TagAssignment.ofValues("finance"));
    TagEntity inherited = tag(2L, "inherited", TagAssignment.noValue()).copyWithInherited(true);
    TagEntity unrelated = tag(3L, "unrelated", TagAssignment.noValue());
    PolicyEntity first = policy(10L, "first", true);
    PolicyEntity second = policy(11L, "second", true);
    PolicyEntity disabled = policy(12L, "disabled", false);
    Map<MetadataObject, ResolvedTag[]> tags = new LinkedHashMap<>();
    tags.put(
        OBJECT,
        new ResolvedTag[] {new ResolvedTag(direct, OBJECT), new ResolvedTag(inherited, CATALOG)});
    tags.put(CATALOG, new ResolvedTag[] {new ResolvedTag(unrelated, CATALOG)});
    when(effectiveTagResolver.resolveWithSources(METALAKE, List.of(OBJECT, CATALOG)))
        .thenReturn(tags);
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(
                direct.nameIdentifier(), inherited.nameIdentifier(), unrelated.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(
            List.of(
                relation(inherited, first, AllValuesSelector.get()),
                relation(unrelated, second, AllValuesSelector.get()),
                relation(direct, second, TagValueSelector.of("finance")),
                relation(direct, first, TagValueSelector.of("finance")),
                relation(direct, disabled, AllValuesSelector.get())));

    Map<MetadataObject, PolicyEntity[]> result =
        resolver.resolve(METALAKE, List.of(OBJECT, CATALOG));

    Assertions.assertArrayEquals(new PolicyEntity[] {first, second}, result.get(OBJECT));
    Assertions.assertFalse(result.get(OBJECT)[0].inherited().orElseThrow());
    Assertions.assertFalse(result.get(OBJECT)[1].inherited().orElseThrow());
    Assertions.assertArrayEquals(new PolicyEntity[] {second}, result.get(CATALOG));
  }

  /** Verifies multi-tag expression matching and bound-tag-only source/inheritance semantics. */
  @Test
  public void testExpressionSelectorCrossTagAndBoundTagSource() throws Exception {
    MetadataObject schema =
        MetadataObjects.of(Arrays.asList("catalog", "schema"), MetadataObject.Type.SCHEMA);
    // Bound tag classification is inherited from schema; domain is directly assigned on the table.
    TagEntity classification =
        tag(1L, "classification", TagAssignment.ofValues("pii")).copyWithInherited(true);
    TagEntity domain =
        tag(2L, "domain", TagAssignment.ofValues("finance")).copyWithInherited(false);
    PolicyEntity maskPolicy = policy(20L, "mask_finance_pii", true);
    ExpressionSelector selector =
        ExpressionSelector.of(
            "has_tag_value('classification', 'pii') AND "
                + "(has_tag_value('domain', 'finance') OR has_tag_value('domain', 'medical'))");

    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(
            new ResolvedTag[] {
              new ResolvedTag(classification, schema), new ResolvedTag(domain, OBJECT)
            });
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(classification.nameIdentifier(), domain.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(List.of(relation(classification, maskPolicy, selector)));

    ObjectPolicyResolver.ResolutionResult result = resolver.resolveResult(METALAKE, OBJECT);
    Assertions.assertFalse(result.hasErrors());
    Assertions.assertEquals(1, result.matches().length);
    // Only the bound tag determines source and inherited flag, not the directly assigned domain
    // tag.
    Assertions.assertTrue(result.matches()[0].policy().inherited().orElseThrow());
    Assertions.assertEquals(List.of(schema), result.matches()[0].sources());
    // All referenced tags were already among the object's effective tags, so no batchGet was
    // needed.
    verify(entityStore, never())
        .batchGet(anyList(), eq(Entity.EntityType.TAG), eq(TagEntity.class));
  }

  /**
   * Verifies an existing but unassigned referenced tag returns false without error, while a missing
   * tag definition records an association error even when a branch would short-circuit.
   */
  @Test
  public void testExpressionSelectorUnassignedTagVsMissingTagDefinition() throws Exception {
    TagEntity classification =
        tag(1L, "classification", TagAssignment.ofValues("pii")).copyWithInherited(false);
    TagEntity existingUnassigned = tag(2L, "domain", TagAssignment.noValue());
    PolicyEntity existingTagPolicy = policy(20L, "existing_tag_policy", true);
    PolicyEntity missingTagPolicy = policy(21L, "missing_tag_policy", true);

    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(classification, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(classification.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(
            List.of(
                relation(
                    classification,
                    existingTagPolicy,
                    ExpressionSelector.of(
                        "has_tag_value('classification', 'pii') AND has_tag_value('domain', 'finance')")),
                relation(
                    classification,
                    missingTagPolicy,
                    ExpressionSelector.of(
                        "has_tag_value('classification', 'pii') OR has_tag('deleted_tag')"))));
    when(entityStore.batchGet(
            List.of(
                NameIdentifierUtil.ofTag(METALAKE, "domain"),
                NameIdentifierUtil.ofTag(METALAKE, "deleted_tag")),
            Entity.EntityType.TAG,
            TagEntity.class))
        .thenReturn(List.of(existingUnassigned));

    ObjectPolicyResolver.ResolutionResult result = resolver.resolveResult(METALAKE, OBJECT);
    Assertions.assertEquals(0, result.matches().length);
    Assertions.assertEquals(1, result.errors().size());
    Assertions.assertEquals(missingTagPolicy, result.errors().get(0).policy());
    Assertions.assertEquals(
        classification.nameIdentifier(), result.errors().get(0).tagIdentifier());
    Assertions.assertTrue(result.errors().get(0).message().contains("deleted_tag"));
    verify(entityStore, times(1))
        .batchGet(
            List.of(
                NameIdentifierUtil.ofTag(METALAKE, "domain"),
                NameIdentifierUtil.ofTag(METALAKE, "deleted_tag")),
            Entity.EntityType.TAG,
            TagEntity.class);
  }

  /**
   * Verifies selector parse errors are isolated per association, grant nothing for access control,
   * and do not disrupt unrelated policies on the same bound tag.
   */
  @Test
  public void testPerAssociationErrorIsolationAndAccessControlNoGrant() throws Exception {
    AuthorizationRequestContext context = new AuthorizationRequestContext();
    TagEntity classification =
        tag(1L, "classification", TagAssignment.ofValues("pii")).copyWithInherited(false);
    PolicyEntity brokenAccess =
        PolicyEntity.builder()
            .withId(10L)
            .withName("broken_access")
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ACCESS_CONTROL)
            .withEnabled(true)
            .withContent(
                PolicyContents.accessControl(
                    List.of(Privilege.Name.SELECT_TABLE), List.of("analyst")))
            .withAuditInfo(audit())
            .build();
    PolicyEntity validAccess =
        PolicyEntity.builder()
            .withId(11L)
            .withName("valid_access")
            .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
            .withPolicyType(Policy.BuiltInType.ACCESS_CONTROL)
            .withEnabled(true)
            .withContent(
                PolicyContents.accessControl(
                    List.of(Privilege.Name.SELECT_TABLE), List.of("analyst")))
            .withAuditInfo(audit())
            .build();
    PolicyEntity disabledBroken = policy(12L, "disabled_broken", false);

    List<RelationalEntity<?>> relations =
        List.of(
            new RelationalEntity<>(
                SupportsRelationOperations.Type.POLICY_TAG_REL,
                classification.nameIdentifier(),
                Entity.EntityType.TAG,
                brokenAccess,
                "{\"type\":\"EXPRESSION\",\"expression\":\"NOT has_tag('exempt')\"}"),
            relation(
                classification,
                validAccess,
                ExpressionSelector.of("has_tag_value('classification', 'pii')")),
            new RelationalEntity<>(
                SupportsRelationOperations.Type.POLICY_TAG_REL,
                classification.nameIdentifier(),
                Entity.EntityType.TAG,
                disabledBroken,
                "{malformed json"));

    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(classification, OBJECT)});
    when(effectiveTagResolver.resolveWithSources(METALAKE, OBJECT, context))
        .thenReturn(new ResolvedTag[] {new ResolvedTag(classification, OBJECT)});
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(classification.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(relations);

    ObjectPolicyResolver.ResolutionResult result = resolver.resolveResult(METALAKE, OBJECT);
    Assertions.assertEquals(1, result.matches().length);
    Assertions.assertEquals(validAccess, result.matches()[0].policy());
    // Disabled broken policy does not report an error; only the enabled broken policy does.
    Assertions.assertEquals(1, result.errors().size());
    Assertions.assertEquals(brokenAccess, result.errors().get(0).policy());

    // Access control drops the broken association (no grant) while still returning validAccess.
    List<PolicyEntity> accessPolicies = resolver.resolve(METALAKE, OBJECT, context);
    Assertions.assertEquals(List.of(validAccess), accessPolicies);
  }

  /** Verifies column tags apply on columns and do not leak onto their parent table. */
  @Test
  public void testColumnVsTableEffectiveTagVisibility() throws Exception {
    MetadataObject column =
        MetadataObjects.of(
            Arrays.asList("catalog", "schema", "table", "email"), MetadataObject.Type.COLUMN);
    TagEntity domain = tag(1L, "domain", TagAssignment.ofValues("finance"));
    TagEntity pii = tag(2L, "pii", TagAssignment.noValue());
    PolicyEntity policy = policy(30L, "finance_pii", true);
    ExpressionSelector selector =
        ExpressionSelector.of("has_tag_value('domain', 'finance') AND has_tag('pii')");

    Map<MetadataObject, ResolvedTag[]> tagsByObject = new LinkedHashMap<>();
    // Table sees only its own domain tag, not the column's pii tag.
    tagsByObject.put(
        OBJECT, new ResolvedTag[] {new ResolvedTag(domain.copyWithInherited(false), OBJECT)});
    // Column sees its own pii tag plus the inherited domain tag from the table.
    tagsByObject.put(
        column,
        new ResolvedTag[] {
          new ResolvedTag(domain.copyWithInherited(true), OBJECT),
          new ResolvedTag(pii.copyWithInherited(false), column)
        });
    when(effectiveTagResolver.resolveWithSources(METALAKE, List.of(OBJECT, column)))
        .thenReturn(tagsByObject);
    when(relationOperations.batchListEntitiesByRelation(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            List.of(domain.nameIdentifier(), pii.nameIdentifier()),
            Entity.EntityType.TAG))
        .thenReturn(List.of(relation(domain, policy, selector)));

    Map<MetadataObject, ObjectPolicyResolver.ResolutionResult> results =
        resolver.resolveResults(METALAKE, List.of(OBJECT, column));
    Assertions.assertFalse(results.get(OBJECT).hasErrors());
    Assertions.assertEquals(0, results.get(OBJECT).matches().length);
    Assertions.assertFalse(results.get(column).hasErrors());
    Assertions.assertEquals(1, results.get(column).matches().length);
    Assertions.assertEquals(policy, results.get(column).matches()[0].policy());
    Assertions.assertTrue(results.get(column).matches()[0].policy().inherited().orElseThrow());
    Assertions.assertEquals(List.of(OBJECT), results.get(column).matches()[0].sources());
  }

  private static RelationalEntity<PolicyEntity> relation(
      TagEntity tag, PolicyEntity policy, PolicyAssociationSelector selector) {
    return new RelationalEntity<>(
        SupportsRelationOperations.Type.POLICY_TAG_REL,
        tag.nameIdentifier(),
        Entity.EntityType.TAG,
        policy,
        PolicyAssociationSelectorSerde.serialize(selector));
  }

  private static TagEntity tag(long id, String name, TagAssignment assignment) {
    return TagEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(NamespaceUtil.ofTag(METALAKE))
        .withProperties(Collections.emptyMap())
        .withAuditInfo(audit())
        .build()
        .copyWithAssignment(assignment);
  }

  private static PolicyEntity policy(long id, String name, boolean enabled) {
    return PolicyEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(NamespaceUtil.ofPolicy(METALAKE))
        .withPolicyType(Policy.BuiltInType.CUSTOM)
        .withEnabled(enabled)
        .withContent(
            PolicyContents.custom(
                ImmutableMap.of("rule", "value"), ImmutableSet.of(MetadataObject.Type.TABLE), null))
        .withAuditInfo(audit())
        .build();
  }

  private static AuditInfo audit() {
    return AuditInfo.builder().withCreator("tester").withCreateTime(Instant.now()).build();
  }
}
