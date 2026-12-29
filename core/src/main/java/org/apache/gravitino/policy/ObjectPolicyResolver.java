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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.policy.selector.PolicySelectorExpression;
import org.apache.gravitino.tag.EffectiveTagResolver;
import org.apache.gravitino.tag.EffectiveTagResolver.ResolvedTag;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves policies for a metadata object from its effective tag assignments.
 *
 * <p>The resolver evaluates relation selectors, filters disabled policies, isolates parse or
 * evaluation errors per affected association, and deduplicates repeated matches by policy entity ID
 * while preserving contributing metadata-object sources from bound tags.
 */
public class ObjectPolicyResolver {

  private static final Logger LOG = LoggerFactory.getLogger(ObjectPolicyResolver.class);

  private final EntityStore entityStore;
  private final EffectiveTagResolver effectiveTagResolver;

  /**
   * Creates an object policy resolver.
   *
   * @param entityStore The entity store used to read policy-to-tag relations.
   */
  public ObjectPolicyResolver(EntityStore entityStore) {
    this(entityStore, new EffectiveTagResolver(entityStore));
  }

  ObjectPolicyResolver(EntityStore entityStore, EffectiveTagResolver effectiveTagResolver) {
    this.entityStore = entityStore;
    this.effectiveTagResolver = effectiveTagResolver;
  }

  /**
   * Resolves enabled policies for a metadata object.
   *
   * <p>Selector parse or evaluation errors are logged and skipped so unrelated policies are not
   * disrupted. Consumers that must fail closed on specific policy types should use {@link
   * #resolveResult(String, MetadataObject)}.
   *
   * @param metalake The metalake name.
   * @param metadataObject The metadata object.
   * @return Enabled policies selected by the object's effective tags.
   */
  public PolicyEntity[] resolve(String metalake, MetadataObject metadataObject) {
    ResolutionResult result = resolveResult(metalake, metadataObject);
    logAssociationErrors(metalake, metadataObject, result.errors());
    return result.policies();
  }

  /**
   * Resolves enabled policies together with the metadata-object sources that caused each match.
   *
   * <p>{@link #resolve(String, MetadataObject)} stays the PolicyManager list shape; callers that
   * need contributing sources should use this method.
   *
   * @param metalake The metalake name.
   * @param metadataObject The metadata object.
   * @return Matched enabled policies with contributing sources.
   */
  public Match[] resolveMatches(String metalake, MetadataObject metadataObject) {
    ResolutionResult result = resolveResult(metalake, metadataObject);
    logAssociationErrors(metalake, metadataObject, result.errors());
    return result.matches();
  }

  /**
   * Resolves enabled policies and per-association selector errors for a metadata object.
   *
   * @param metalake The metalake name.
   * @param metadataObject The metadata object.
   * @return Matched enabled policies with bound-tag sources and any per-association errors.
   */
  public ResolutionResult resolveResult(String metalake, MetadataObject metadataObject) {
    ResolvedTag[] effectiveTags = effectiveTagResolver.resolveWithSources(metalake, metadataObject);
    return resolveResult(metalake, metadataObject, effectiveTags);
  }

  /**
   * Resolves effective policies for multiple objects using shared tag and policy reads.
   *
   * @param metalake the metalake name
   * @param metadataObjects the objects to resolve
   * @return policies keyed by requested object
   */
  public Map<MetadataObject, PolicyEntity[]> resolve(
      String metalake, List<MetadataObject> metadataObjects) {
    Map<MetadataObject, ResolutionResult> results = resolveResults(metalake, metadataObjects);
    Map<MetadataObject, PolicyEntity[]> policiesByObject = new LinkedHashMap<>();
    results.forEach(
        (object, result) -> {
          logAssociationErrors(metalake, object, result.errors());
          policiesByObject.put(object, result.policies());
        });
    return policiesByObject;
  }

  /**
   * Resolves effective policies and per-association selector errors for multiple objects using
   * shared tag, relation, and expression compilation work.
   *
   * @param metalake the metalake name
   * @param metadataObjects the objects to resolve
   * @return resolution results keyed by requested object
   */
  public Map<MetadataObject, ResolutionResult> resolveResults(
      String metalake, List<MetadataObject> metadataObjects) {
    if (metadataObjects.isEmpty()) {
      return new LinkedHashMap<>();
    }
    Map<MetadataObject, ResolvedTag[]> tagsByObject =
        effectiveTagResolver.resolveWithSources(metalake, metadataObjects);
    Map<String, NameIdentifier> tagIdentifiers = new LinkedHashMap<>();
    tagsByObject
        .values()
        .forEach(
            tags -> {
              for (ResolvedTag resolvedTag : tags) {
                TagEntity tag = resolvedTag.tag();
                tagIdentifiers.putIfAbsent(
                    tag.name(), NameIdentifierUtil.ofTag(metalake, tag.name()));
              }
            });
    List<RelationalEntity<?>> relations =
        tagIdentifiers.isEmpty()
            ? Collections.emptyList()
            : loadRelations(new ArrayList<>(tagIdentifiers.values()), metadataObjects);
    BatchSelectorContext batchContext =
        prepareBatchContext(metalake, tagIdentifiers.keySet(), relations);
    Map<String, List<Integer>> relationPositionsByTag = new LinkedHashMap<>();
    for (int i = 0; i < relations.size(); i++) {
      relationPositionsByTag
          .computeIfAbsent(relations.get(i).source().name(), ignored -> new ArrayList<>())
          .add(i);
    }
    Map<MetadataObject, ResolutionResult> result = new LinkedHashMap<>();
    tagsByObject.forEach(
        (object, tags) -> {
          // Retain relation order while visiting only relations for this object's effective tags.
          List<RelationalEntity<?>> objectRelations =
              Arrays.stream(tags)
                  .map(resolvedTag -> resolvedTag.tag().name())
                  .distinct()
                  .flatMap(
                      name ->
                          relationPositionsByTag
                              .getOrDefault(name, Collections.emptyList())
                              .stream())
                  .sorted()
                  .map(relations::get)
                  .collect(Collectors.toList());
          result.put(object, selectMatches(tags, objectRelations, batchContext));
        });
    return result;
  }

  /**
   * Resolves the enabled access policies matched by a canonical target's effective tags.
   *
   * <p>An association whose selector fails to parse or evaluate grants nothing and does not disrupt
   * unrelated access policies.
   *
   * @param metalake the containing metalake
   * @param target the original object whose access is being checked
   * @param context the context shared by checks and list workers of this request
   * @return immutable matched access policies in policy ID order
   * @throws RuntimeException if resolution fails
   */
  public List<PolicyEntity> resolve(
      String metalake, MetadataObject target, AuthorizationRequestContext context) {
    Objects.requireNonNull(metalake, "metalake must not be null");
    Objects.requireNonNull(target, "target must not be null");
    Objects.requireNonNull(context, "context must not be null");
    return context.computeTagPoliciesIfAbsent(
        metalake,
        target,
        () -> {
          ResolvedTag[] effectiveTags =
              effectiveTagResolver.resolveWithSources(metalake, target, context);
          ResolutionResult result = resolveResult(metalake, target, effectiveTags);
          logAssociationErrors(metalake, target, result.errors());
          return Arrays.stream(result.matches())
              .map(Match::policy)
              .filter(policy -> policy.policyType() == Policy.BuiltInType.ACCESS_CONTROL)
              .sorted(Comparator.comparingLong(PolicyEntity::id))
              .collect(Collectors.toList());
        });
  }

  private ResolutionResult resolveResult(
      String metalake, MetadataObject metadataObject, ResolvedTag[] effectiveTags) {
    if (effectiveTags.length == 0) {
      return ResolutionResult.EMPTY;
    }

    Set<String> effectiveTagNames = new LinkedHashSet<>();
    List<NameIdentifier> tagIdentifiers = new ArrayList<>();
    for (ResolvedTag resolvedTag : effectiveTags) {
      String tagName = resolvedTag.tag().name();
      if (effectiveTagNames.add(tagName)) {
        tagIdentifiers.add(NameIdentifierUtil.ofTag(metalake, tagName));
      }
    }
    List<RelationalEntity<?>> relations = loadRelations(tagIdentifiers, metadataObject);
    BatchSelectorContext batchContext = prepareBatchContext(metalake, effectiveTagNames, relations);
    return selectMatches(effectiveTags, relations, batchContext);
  }

  private List<RelationalEntity<?>> loadRelations(
      List<NameIdentifier> tagIdentifiers, Object request) {
    List<RelationalEntity<?>> relations;
    try {
      relations =
          entityStore
              .relationOperations()
              .batchListEntitiesByRelation(
                  SupportsRelationOperations.Type.POLICY_TAG_REL,
                  tagIdentifiers,
                  Entity.EntityType.TAG);
    } catch (IOException e) {
      LOG.error("Failed to resolve policies for metadata objects {}", request, e);
      throw new RuntimeException(e);
    }
    return relations;
  }

  /**
   * Compiles each distinct selector once per batch and checks existence of any tag referenced by an
   * expression that is not already present among the batch's effective tags.
   */
  private BatchSelectorContext prepareBatchContext(
      String metalake, Set<String> knownExistingTagNames, List<RelationalEntity<?>> relations) {
    if (relations.isEmpty()) {
      return BatchSelectorContext.EMPTY;
    }
    Map<String, CompiledSelector> compiledByJson = new HashMap<>();
    Set<String> tagsToVerify = new LinkedHashSet<>();
    for (RelationalEntity<?> relation : relations) {
      PolicyEntity policy = (PolicyEntity) relation.targetEntity();
      if (!policy.enabled()) {
        continue;
      }
      String rawSelector = relation.relationValue().orElse(null);
      if (rawSelector == null) {
        continue;
      }
      CompiledSelector compiled =
          compiledByJson.computeIfAbsent(rawSelector, ObjectPolicyResolver::compileSelector);
      if (compiled.expression != null) {
        for (String refTagName : compiled.expression.referencedTags()) {
          if (!knownExistingTagNames.contains(refTagName)) {
            tagsToVerify.add(refTagName);
          }
        }
      }
    }

    Set<String> existingTagNames = new LinkedHashSet<>(knownExistingTagNames);
    if (!tagsToVerify.isEmpty()) {
      List<NameIdentifier> identsToVerify =
          tagsToVerify.stream()
              .map(name -> NameIdentifierUtil.ofTag(metalake, name))
              .collect(Collectors.toList());
      List<TagEntity> foundTags =
          entityStore.batchGet(identsToVerify, Entity.EntityType.TAG, TagEntity.class);
      if (foundTags != null) {
        for (TagEntity tag : foundTags) {
          if (tag != null) {
            existingTagNames.add(tag.name());
          }
        }
      }
    }
    return new BatchSelectorContext(compiledByJson, existingTagNames);
  }

  private static CompiledSelector compileSelector(String selectorJson) {
    try {
      PolicyAssociationSelector selector = PolicyAssociationSelectorSerde.deserialize(selectorJson);
      if (selector instanceof ExpressionSelector) {
        PolicySelectorExpression expression =
            PolicySelectorExpression.parse(((ExpressionSelector) selector).expression());
        return CompiledSelector.ofExpression(selector, expression);
      }
      if (selector instanceof AllValuesSelector
          || selector instanceof TagValueSelector
          || selector instanceof TagValuesSelector) {
        return CompiledSelector.ofSimple(selector);
      }
      return CompiledSelector.ofError(
          new IllegalArgumentException(
              "Unsupported policy association selector type: " + selector.type()));
    } catch (RuntimeException e) {
      return CompiledSelector.ofError(e);
    }
  }

  private static ResolutionResult selectMatches(
      ResolvedTag[] effectiveTags,
      List<RelationalEntity<?>> relations,
      BatchSelectorContext batchContext) {
    Map<NameIdentifier, ResolvedTag> tagsByIdentifier = new LinkedHashMap<>();
    Map<String, Set<String>> effectiveTagValues = new LinkedHashMap<>();
    for (ResolvedTag resolvedTag : effectiveTags) {
      TagEntity tag = resolvedTag.tag();
      if (tagsByIdentifier.putIfAbsent(tag.nameIdentifier(), resolvedTag) == null) {
        TagAssignment assignment = tag.assignment().orElseGet(TagAssignment::noValue);
        String[] values = assignment.values();
        Set<String> valueSet =
            values.length == 0
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new LinkedHashSet<>(Arrays.asList(values)));
        effectiveTagValues.put(tag.name(), valueSet);
      }
    }

    Map<Long, MatchState> matchStates = new LinkedHashMap<>();
    List<AssociationError> errors = new ArrayList<>();
    for (RelationalEntity<?> relation : relations) {
      NameIdentifier relationSource = relation.source();
      ResolvedTag resolvedTag = tagsByIdentifier.get(relationSource);
      if (resolvedTag == null) {
        continue;
      }
      PolicyEntity policy = (PolicyEntity) relation.targetEntity();
      if (!policy.enabled()) {
        continue;
      }
      TagEntity tag = resolvedTag.tag();
      String rawSelector = relation.relationValue().orElse(null);
      boolean matches;
      if (rawSelector == null) {
        matches = true;
      } else {
        CompiledSelector compiled =
            batchContext.compiledByJson.getOrDefault(rawSelector, compileSelector(rawSelector));
        if (compiled.error != null) {
          errors.add(new AssociationError(policy, relationSource, rawSelector, compiled.error));
          continue;
        }
        if (compiled.expression != null) {
          String missingTag = findMissingTag(compiled.expression, batchContext.existingTagNames);
          if (missingTag != null) {
            errors.add(
                new AssociationError(
                    policy,
                    relationSource,
                    rawSelector,
                    new IllegalStateException(
                        String.format(
                            "Tag '%s' referenced by selector expression does not exist",
                            missingTag))));
            continue;
          }
          try {
            matches = compiled.expression.evaluate(effectiveTagValues);
          } catch (RuntimeException e) {
            errors.add(new AssociationError(policy, relationSource, rawSelector, e));
            continue;
          }
        } else {
          Set<String> boundValues =
              effectiveTagValues.getOrDefault(tag.name(), Collections.emptySet());
          matches = matchesSimple(compiled.selector, boundValues);
        }
      }

      MatchState state =
          matchStates.computeIfAbsent(policy.id(), ignored -> new MatchState(policy));
      // Only the bound tag determines the source and inheritance status for this association.
      state.record(matches, tag.inherited().orElse(false), resolvedTag.source());
    }

    Match[] matches =
        matchStates.values().stream()
            .filter(MatchState::matched)
            .map(MatchState::toMatch)
            .toArray(Match[]::new);
    return new ResolutionResult(matches, errors);
  }

  @Nullable
  private static String findMissingTag(
      PolicySelectorExpression expression, Set<String> existingTagNames) {
    for (String refTagName : expression.referencedTags()) {
      if (!existingTagNames.contains(refTagName)) {
        return refTagName;
      }
    }
    return null;
  }

  private static boolean matchesSimple(
      PolicyAssociationSelector selector, Set<String> boundValues) {
    if (selector instanceof AllValuesSelector) {
      return true;
    }
    if (selector instanceof TagValueSelector) {
      return boundValues.contains(((TagValueSelector) selector).value());
    }
    if (selector instanceof TagValuesSelector) {
      TagValuesSelector tagValuesSelector = (TagValuesSelector) selector;
      for (String value : boundValues) {
        if (tagValuesSelector.contains(value)) {
          return true;
        }
      }
      return false;
    }
    throw new IllegalArgumentException(
        "Unsupported policy association selector type: " + selector.type());
  }

  private static void logAssociationErrors(
      String metalake, MetadataObject metadataObject, List<AssociationError> errors) {
    for (AssociationError error : errors) {
      LOG.warn(
          "Failed to evaluate policy-to-tag selector for policy '{}' bound to tag '{}' on object"
              + " '{}' in metalake '{}': {}",
          error.policy().name(),
          error.tagIdentifier().name(),
          metadataObject,
          metalake,
          error.message(),
          error.error());
    }
  }

  /**
   * An enabled policy matched for a metadata object, together with the metadata-object sources that
   * contributed matching effective tags.
   */
  public static final class Match {

    private final PolicyEntity policy;
    private final List<MetadataObject> sources;

    /**
     * Creates a policy match.
     *
     * @param policy The matched enabled policy (inherited flag already applied).
     * @param sources The contributing metadata objects.
     */
    public Match(PolicyEntity policy, List<MetadataObject> sources) {
      this.policy = Objects.requireNonNull(policy, "policy");
      this.sources =
          Collections.unmodifiableList(new ArrayList<>(Objects.requireNonNull(sources, "sources")));
    }

    /**
     * Returns the matched policy.
     *
     * @return The matched policy.
     */
    public PolicyEntity policy() {
      return policy;
    }

    /**
     * Returns metadata objects whose effective bound-tag assignments caused this policy to match.
     *
     * <p>The list order follows policy-tag relation enumeration. Callers should test membership.
     *
     * @return The contributing metadata objects.
     */
    public List<MetadataObject> sources() {
      return sources;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Match)) {
        return false;
      }
      Match that = (Match) o;
      return Objects.equals(policy, that.policy) && Objects.equals(sources, that.sources);
    }

    @Override
    public int hashCode() {
      return Objects.hash(policy, sources);
    }

    @Override
    public String toString() {
      return "Match{policy=" + policy + ", sources=" + sources + '}';
    }
  }

  /** A selector parse or evaluation failure isolated to a single policy-to-tag association. */
  public static final class AssociationError {

    private final PolicyEntity policy;
    private final NameIdentifier tagIdentifier;
    @Nullable private final String selector;
    private final RuntimeException error;

    /**
     * Creates an association error.
     *
     * @param policy The policy affected by the selector error.
     * @param tagIdentifier The bound tag identifier of the association.
     * @param selector The raw stored selector JSON, if present.
     * @param error The underlying parse or evaluation error.
     */
    public AssociationError(
        PolicyEntity policy,
        NameIdentifier tagIdentifier,
        @Nullable String selector,
        RuntimeException error) {
      this.policy = Objects.requireNonNull(policy, "policy");
      this.tagIdentifier = Objects.requireNonNull(tagIdentifier, "tagIdentifier");
      this.selector = selector;
      this.error = Objects.requireNonNull(error, "error");
    }

    /**
     * Returns the affected policy.
     *
     * @return The policy.
     */
    public PolicyEntity policy() {
      return policy;
    }

    /**
     * Returns the bound tag identifier for the affected association.
     *
     * @return The bound tag identifier.
     */
    public NameIdentifier tagIdentifier() {
      return tagIdentifier;
    }

    /**
     * Returns the raw selector JSON for the affected association, if present.
     *
     * @return The raw selector JSON, or null.
     */
    @Nullable
    public String selector() {
      return selector;
    }

    /**
     * Returns the underlying parse or evaluation error.
     *
     * @return The error.
     */
    public RuntimeException error() {
      return error;
    }

    /**
     * Returns the error message.
     *
     * @return The error message.
     */
    public String message() {
      return error.getMessage();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof AssociationError)) {
        return false;
      }
      AssociationError that = (AssociationError) o;
      return Objects.equals(policy, that.policy)
          && Objects.equals(tagIdentifier, that.tagIdentifier)
          && Objects.equals(selector, that.selector)
          && Objects.equals(error.getMessage(), that.error.getMessage());
    }

    @Override
    public int hashCode() {
      return Objects.hash(policy, tagIdentifier, selector, error.getMessage());
    }

    @Override
    public String toString() {
      return "AssociationError{policy="
          + policy.name()
          + ", tag="
          + tagIdentifier.name()
          + ", message="
          + error.getMessage()
          + '}';
    }
  }

  /**
   * Resolution outcome containing both valid policy matches and per-association selector errors.
   */
  public static final class ResolutionResult {

    /** Shared empty resolution result. */
    public static final ResolutionResult EMPTY =
        new ResolutionResult(new Match[0], Collections.emptyList());

    private final Match[] matches;
    private final List<AssociationError> errors;

    /**
     * Creates a resolution result.
     *
     * @param matches Matched enabled policies with bound-tag sources.
     * @param errors Per-association selector parse or evaluation errors.
     */
    public ResolutionResult(Match[] matches, List<AssociationError> errors) {
      Objects.requireNonNull(matches, "matches");
      Objects.requireNonNull(errors, "errors");
      this.matches = Arrays.copyOf(matches, matches.length);
      this.errors = Collections.unmodifiableList(new ArrayList<>(errors));
    }

    /**
     * Wraps plain resolved policies without error metadata.
     *
     * @param policies Resolved policies.
     * @return A resolution result with empty sources and no errors.
     */
    public static ResolutionResult ofPolicies(PolicyEntity[] policies) {
      if (policies == null || policies.length == 0) {
        return EMPTY;
      }
      Match[] matches =
          Arrays.stream(policies)
              .map(policy -> new Match(policy, Collections.emptyList()))
              .toArray(Match[]::new);
      return new ResolutionResult(matches, Collections.emptyList());
    }

    /**
     * Returns matched policies with contributing sources.
     *
     * @return Defensive copy of matches.
     */
    public Match[] matches() {
      return Arrays.copyOf(matches, matches.length);
    }

    /**
     * Returns matched policies without source metadata.
     *
     * @return Matched enabled policies.
     */
    public PolicyEntity[] policies() {
      return Arrays.stream(matches).map(Match::policy).toArray(PolicyEntity[]::new);
    }

    /**
     * Returns per-association selector errors encountered during resolution.
     *
     * @return Unmodifiable list of errors.
     */
    public List<AssociationError> errors() {
      return errors;
    }

    /**
     * Returns whether any association failed to parse or evaluate.
     *
     * @return True if at least one association error occurred.
     */
    public boolean hasErrors() {
      return !errors.isEmpty();
    }
  }

  private static final class BatchSelectorContext {
    private static final BatchSelectorContext EMPTY =
        new BatchSelectorContext(Collections.emptyMap(), Collections.emptySet());

    private final Map<String, CompiledSelector> compiledByJson;
    private final Set<String> existingTagNames;

    private BatchSelectorContext(
        Map<String, CompiledSelector> compiledByJson, Set<String> existingTagNames) {
      this.compiledByJson = compiledByJson;
      this.existingTagNames = existingTagNames;
    }
  }

  private static final class CompiledSelector {
    @Nullable private final PolicyAssociationSelector selector;
    @Nullable private final PolicySelectorExpression expression;
    @Nullable private final RuntimeException error;

    private CompiledSelector(
        @Nullable PolicyAssociationSelector selector,
        @Nullable PolicySelectorExpression expression,
        @Nullable RuntimeException error) {
      this.selector = selector;
      this.expression = expression;
      this.error = error;
    }

    private static CompiledSelector ofSimple(PolicyAssociationSelector selector) {
      return new CompiledSelector(selector, null, null);
    }

    private static CompiledSelector ofExpression(
        PolicyAssociationSelector selector, PolicySelectorExpression expression) {
      return new CompiledSelector(selector, expression, null);
    }

    private static CompiledSelector ofError(RuntimeException error) {
      return new CompiledSelector(null, null, error);
    }
  }

  private static final class MatchState {

    private final PolicyEntity policy;
    private final Set<MetadataObject> sources = new LinkedHashSet<>();
    private boolean directMatch;

    private MatchState(PolicyEntity policy) {
      this.policy = policy;
    }

    private void record(boolean matches, boolean inherited, MetadataObject source) {
      if (!matches) {
        return;
      }
      sources.add(source);
      directMatch |= !inherited;
    }

    private boolean matched() {
      return !sources.isEmpty();
    }

    private Match toMatch() {
      return new Match(policy.copyWithInherited(!directMatch), new ArrayList<>(sources));
    }
  }
}
