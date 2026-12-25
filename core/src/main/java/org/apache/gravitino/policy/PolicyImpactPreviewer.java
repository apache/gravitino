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

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchPolicyException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.PolicyAlreadyAssociatedException;
import org.apache.gravitino.exceptions.TagAlreadyAssociatedException;
import org.apache.gravitino.json.PolicyAssociationSelectorSerde;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.policy.sql.InputReference;
import org.apache.gravitino.policy.sql.Literal;
import org.apache.gravitino.policy.sql.RestrictedSqlExpressionParserFacade;
import org.apache.gravitino.policy.sql.SqlDefinition;
import org.apache.gravitino.policy.sql.SqlExpression;
import org.apache.gravitino.policy.sql.SqlType;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.tag.EffectiveTagResolver;
import org.apache.gravitino.tag.RelationReader;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagAssignment;
import org.apache.gravitino.tag.TagAssignmentMode;
import org.apache.gravitino.tag.TagManager;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;

/**
 * Compares the row filters and column masks that apply to tables now with those that would apply
 * after a {@link ProposedChange}. Nothing is written: the change is layered over relation reads,
 * and the ordinary resolvers run on top of it.
 *
 * <p>The comparison is independent of the reading user. Two different expressions on one target are
 * reported as a conflict even if they would be equal for a particular user.
 */
public class PolicyImpactPreviewer {

  private final EntityStore entityStore;

  /**
   * Creates a previewer.
   *
   * @param entityStore the entity store, which is only read
   */
  public PolicyImpactPreviewer(EntityStore entityStore) {
    this.entityStore = entityStore;
  }

  /**
   * Previews a change against tables.
   *
   * @param metalake the metalake name
   * @param change the proposed change
   * @param tables the top-level columns of each table to preview, keyed by table identifier
   * @return the tables and columns with a row filter or column mask now or after the change
   */
  public List<TargetImpact> preview(
      String metalake, ProposedChange change, Map<NameIdentifier, Column[]> tables) {
    RelationReader stored =
        (type, identifiers, identifierType) ->
            entityStore
                .relationOperations()
                .batchListEntitiesByRelation(type, identifiers, identifierType);
    EffectiveTagResolver tagResolver = new EffectiveTagResolver(entityStore);
    RelationReader proposed = overlay(metalake, change, tagResolver, stored);

    List<Target> targets = new ArrayList<>();
    tables.forEach(
        (table, columns) -> {
          targets.add(
              new Target(
                  table,
                  null,
                  NameIdentifierUtil.toMetadataObject(table, Entity.EntityType.TABLE),
                  columns));
          for (Column column : columns) {
            NameIdentifier identifier =
                NameIdentifierUtil.ofColumn(
                    metalake,
                    table.namespace().level(1),
                    table.namespace().level(2),
                    table.name(),
                    column.name());
            targets.add(
                new Target(
                    table,
                    column,
                    NameIdentifierUtil.toMetadataObject(identifier, Entity.EntityType.COLUMN),
                    columns));
          }
        });
    List<MetadataObject> objects =
        targets.stream().map(target -> target.object).collect(Collectors.toList());

    Map<MetadataObject, PolicyEntity[]> before =
        new ObjectPolicyResolver(tagResolver, stored).resolve(metalake, objects);
    Map<MetadataObject, PolicyEntity[]> after =
        new ObjectPolicyResolver(new EffectiveTagResolver(entityStore, proposed), proposed)
            .resolve(metalake, objects);

    List<TargetImpact> impacts = new ArrayList<>();
    for (Target target : targets) {
      List<PolicyEntity> current = restrictions(before.get(target.object), target);
      List<PolicyEntity> future = restrictions(after.get(target.object), target);
      if (!current.isEmpty() || !future.isEmpty()) {
        impacts.add(
            new TargetImpact(
                target.table,
                target.column == null ? null : target.column.name(),
                current,
                future,
                problems(future, target)));
      }
    }
    return impacts;
  }

  private RelationReader overlay(
      String metalake,
      ProposedChange change,
      EffectiveTagResolver tagResolver,
      RelationReader stored) {
    switch (change.type()) {
      case ADD_POLICY_TO_TAG:
      case REMOVE_POLICY_FROM_TAG:
        return associationOverlay(metalake, change, stored);
      case ENABLE_POLICY:
      case DISABLE_POLICY:
        return stateOverlay(metalake, change, stored);
      case ASSIGN_TAG:
      case REMOVE_TAG:
        return assignmentOverlay(metalake, change, tagResolver, stored);
      default:
        throw new IllegalArgumentException("Unsupported change type: " + change.type());
    }
  }

  private RelationReader associationOverlay(
      String metalake, ProposedChange change, RelationReader stored) {
    NameIdentifier tag = NameIdentifierUtil.ofTag(metalake, change.tag());
    TagEntity tagEntity = loadTag(metalake, change.tag());
    PolicyEntity policy = loadRestrictionPolicy(metalake, change.policy());
    boolean add = change.type() == ProposedChange.Type.ADD_POLICY_TO_TAG;
    if (add) {
      for (String value : selectedValues(change.selector())) {
        TagValue.validateValue(value);
        tagEntity.validateAllowedValue(TagValue.of(change.tag(), value));
      }
      boolean associated =
          read(stored, Collections.singletonList(tag)).stream()
              .anyMatch(relation -> isPolicy(relation, policy));
      if (associated) {
        throw new PolicyAlreadyAssociatedException(
            "Policy %s is already associated with tag %s under metalake %s",
            change.policy(), change.tag(), metalake);
      }
    }

    return (type, identifiers, identifierType) -> {
      List<RelationalEntity<?>> relations = stored.read(type, identifiers, identifierType);
      if (type != SupportsRelationOperations.Type.POLICY_TAG_REL || !identifiers.contains(tag)) {
        return relations;
      }
      List<RelationalEntity<?>> result = new ArrayList<>(relations);
      if (add) {
        result.add(
            new RelationalEntity<>(
                type,
                tag,
                Entity.EntityType.TAG,
                policy,
                PolicyAssociationSelectorSerde.serialize(change.selector())));
      } else {
        result.removeIf(relation -> relation.source().equals(tag) && isPolicy(relation, policy));
      }
      return result;
    };
  }

  private RelationReader stateOverlay(
      String metalake, ProposedChange change, RelationReader stored) {
    PolicyEntity policy = loadRestrictionPolicy(metalake, change.policy());
    boolean enabled = change.type() == ProposedChange.Type.ENABLE_POLICY;
    return (type, identifiers, identifierType) -> {
      List<RelationalEntity<?>> relations = stored.read(type, identifiers, identifierType);
      if (type != SupportsRelationOperations.Type.POLICY_TAG_REL) {
        return relations;
      }
      return relations.stream()
          .map(
              relation ->
                  isPolicy(relation, policy)
                      ? new RelationalEntity<>(
                          type,
                          relation.source(),
                          relation.sourceType(),
                          ((PolicyEntity) relation.targetEntity()).copyWithEnabled(enabled),
                          relation.relationValue().orElse(null))
                      : relation)
          .collect(Collectors.toList());
    };
  }

  private RelationReader assignmentOverlay(
      String metalake,
      ProposedChange change,
      EffectiveTagResolver tagResolver,
      RelationReader stored) {
    MetadataObject requested = change.object();
    if (!TagManager.SUPPORTED_METADATA_OBJECT_TYPES_FOR_TAGS.contains(requested.type())) {
      throw new IllegalArgumentException(
          "Cannot associate tags for unsupported metadata object type " + requested.type());
    }
    MetadataObjectUtil.checkMetadataObject(metalake, requested);
    MetadataObject object = tagResolver.normalizeForLookup(metalake, requested);
    NameIdentifier identifier = MetadataObjectUtil.toEntityIdent(metalake, object);
    Entity.EntityType entityType = MetadataObjectUtil.toEntityType(object);
    TagEntity tag = loadTag(metalake, change.tag());

    List<RelationalEntity<?>> direct;
    try {
      direct =
          stored.read(
              SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
              Collections.singletonList(identifier),
              entityType);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    TagAssignment current =
        direct.stream()
            .filter(relation -> relation.targetEntity().name().equals(tag.name()))
            .findFirst()
            .map(
                relation ->
                    ((TagEntity) relation.targetEntity())
                        .assignment()
                        .orElseGet(TagAssignment::noValue))
            .orElse(null);
    TagAssignment next = nextAssignment(tag, change, current);

    return (type, identifiers, identifierType) -> {
      List<RelationalEntity<?>> relations = stored.read(type, identifiers, identifierType);
      if (type != SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL
          || identifierType != entityType
          || !identifiers.contains(identifier)) {
        return relations;
      }
      List<RelationalEntity<?>> result = new ArrayList<>(relations);
      result.removeIf(
          relation ->
              relation.source().equals(identifier)
                  && relation.targetEntity().name().equals(tag.name()));
      if (next != null) {
        result.add(
            new RelationalEntity<>(type, identifier, entityType, tag.copyWithAssignment(next)));
      }
      return result;
    };
  }

  private static String[] selectedValues(PolicyAssociationSelector selector) {
    if (selector instanceof TagValueSelector) {
      return new String[] {((TagValueSelector) selector).value()};
    }
    if (selector instanceof TagValuesSelector) {
      return ((TagValuesSelector) selector).values();
    }
    return new String[0];
  }

  /** Mirrors what the tag assignment APIs would leave on the object, or null for no assignment. */
  @Nullable
  private static TagAssignment nextAssignment(
      TagEntity tag, ProposedChange change, @Nullable TagAssignment current) {
    String value = change.value();
    Set<String> values =
        current == null
            ? new LinkedHashSet<>()
            : new LinkedHashSet<>(Arrays.asList(current.values()));
    if (change.type() == ProposedChange.Type.REMOVE_TAG) {
      if (value == null || current == null) {
        return null;
      }
      if (values.remove(value) && values.isEmpty()) {
        return null;
      }
    } else if (value == null) {
      // Over an assignment with values this changes nothing.
      if (values.isEmpty()) {
        tag.validateAllowedValue(TagValue.noValue(tag.name()));
        if (current != null) {
          throw new TagAlreadyAssociatedException(
              "Tag %s is already associated to the metadata object", tag.name());
        }
      }
    } else {
      TagValue.validateValue(value);
      tag.validateAllowedValue(TagValue.of(tag.name(), value));
      if (!values.contains(value)) {
        if (!TagAssignmentMode.isMultiValue(tag.properties())) {
          values.clear();
        }
        values.add(value);
        Preconditions.checkArgument(
            values.size() <= Tag.MAX_ASSIGNMENT_VALUES,
            "Tag %s accepts at most %s assignment values per object",
            tag.name(),
            Tag.MAX_ASSIGNMENT_VALUES);
      }
    }
    return values.isEmpty()
        ? TagAssignment.noValue()
        : TagAssignment.ofValues(values.toArray(new String[0]));
  }

  private TagEntity loadTag(String metalake, String name) {
    try {
      return entityStore.get(
          NameIdentifierUtil.ofTag(metalake, name), Entity.EntityType.TAG, TagEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchTagException(
          e, "Tag with name %s under metalake %s does not exist", name, metalake);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private PolicyEntity loadRestrictionPolicy(String metalake, String name) {
    PolicyEntity policy;
    try {
      policy =
          entityStore.get(
              NameIdentifierUtil.ofPolicy(metalake, name),
              Entity.EntityType.POLICY,
              PolicyEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchPolicyException(
          e, "Policy with name %s under metalake %s does not exist", name, metalake);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    if (!isRestriction(policy)) {
      throw new IllegalArgumentException(
          "Only row filter and column mask policies can be previewed, but " + name + " is not one");
    }
    return policy;
  }

  private static List<RelationalEntity<?>> read(RelationReader reader, List<NameIdentifier> tags) {
    try {
      return reader.read(
          SupportsRelationOperations.Type.POLICY_TAG_REL, tags, Entity.EntityType.TAG);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private static boolean isPolicy(RelationalEntity<?> relation, PolicyEntity policy) {
    return relation.targetEntity() instanceof PolicyEntity
        && ((PolicyEntity) relation.targetEntity()).id().equals(policy.id());
  }

  private static boolean isRestriction(PolicyEntity policy) {
    return policy.policyType() == Policy.BuiltInType.ROW_FILTER
        || policy.policyType() == Policy.BuiltInType.COLUMN_MASK;
  }

  /** Row filters act on tables and column masks on columns. */
  private static List<PolicyEntity> restrictions(PolicyEntity[] policies, Target target) {
    Policy.BuiltInType type =
        target.column == null ? Policy.BuiltInType.ROW_FILTER : Policy.BuiltInType.COLUMN_MASK;
    return Arrays.stream(policies)
        .filter(policy -> policy.policyType() == type)
        .collect(Collectors.toList());
  }

  private static List<Problem> problems(List<PolicyEntity> policies, Target target) {
    List<Problem> problems = new ArrayList<>();
    Set<Object> distinct = new HashSet<>();
    List<PolicyEntity> restricting = new ArrayList<>();
    for (PolicyEntity policy : policies) {
      SqlDefinition definition;
      try {
        definition =
            target.column == null
                ? RestrictedSqlExpressionParserFacade.parseRowFilter(expression(policy))
                : RestrictedSqlExpressionParserFacade.parseColumnMask(expression(policy));
      } catch (IllegalArgumentException e) {
        problems.add(problem(ProblemType.INVALID_EXPRESSION, policy, null));
        continue;
      }
      bind(policy, definition, target, problems);
      // A filter that keeps every row and a mask that returns its input restrict nothing.
      if (!restrictsNothing(definition)) {
        restricting.add(policy);
        distinct.add(
            Arrays.asList(definition.parameters(), definition.resultType(), definition.body()));
      }
    }
    if (distinct.size() > 1) {
      problems.add(new Problem(ProblemType.CONFLICT, restricting, null));
    }
    return problems;
  }

  private static boolean restrictsNothing(SqlDefinition definition) {
    SqlExpression body = definition.body();
    if (definition.isColumnMask()) {
      return body instanceof InputReference;
    }
    return body instanceof Literal && "TRUE".equalsIgnoreCase(((Literal) body).value());
  }

  private static String expression(PolicyEntity policy) {
    return policy.policyType() == Policy.BuiltInType.ROW_FILTER
        ? ((RowFilterContent) policy.content()).expression()
        : ((ColumnMaskContent) policy.content()).expression();
  }

  private static Problem problem(
      ProblemType type, PolicyEntity policy, @Nullable String parameter) {
    return new Problem(type, Collections.singletonList(policy), parameter);
  }

  private static void bind(
      PolicyEntity policy, SqlDefinition definition, Target target, List<Problem> problems) {
    int found = problems.size();
    definition
        .parameters()
        .forEach(
            (name, declared) -> {
              Column column =
                  target.column != null
                      ? target.column
                      : findColumn(target.columns, name, definition.isQuotedParameter(name));
              if (column == null) {
                problems.add(problem(ProblemType.MISSING_COLUMN, policy, name));
              } else if (!matches(declared, column.dataType())) {
                problems.add(problem(ProblemType.TYPE_MISMATCH, policy, name));
              }
            });
    if (target.column == null || problems.size() > found) {
      return;
    }
    if (!matches(definition.resultType(), target.column.dataType())) {
      problems.add(problem(ProblemType.TYPE_MISMATCH, policy, null));
    } else if (!target.column.nullable() && definition.mayReturnNull(target.column.nullable())) {
      problems.add(problem(ProblemType.NULL_ON_REQUIRED_COLUMN, policy, null));
    }
  }

  /** Returns the only column a SQL parameter can bind to, or null. */
  @Nullable
  private static Column findColumn(Column[] columns, String name, boolean quoted) {
    List<Column> found =
        Arrays.stream(columns)
            .filter(
                column ->
                    quoted
                        ? column.name().equals(name)
                        : column.name().toUpperCase(Locale.ROOT).equals(name))
            .collect(Collectors.toList());
    return found.size() == 1 ? found.get(0) : null;
  }

  private static boolean matches(SqlType declared, Type actual) {
    switch (declared.name()) {
      case "BOOLEAN":
        return actual.equals(Types.BooleanType.get());
      case "INTEGER":
        return actual.equals(Types.IntegerType.get());
      case "LONG":
        return actual.equals(Types.LongType.get());
      case "FLOAT":
        return actual.equals(Types.FloatType.get());
      case "DOUBLE":
        return actual.equals(Types.DoubleType.get());
      case "STRING":
        return actual.equals(Types.StringType.get());
      case "BINARY":
        return actual.equals(Types.BinaryType.get());
      case "DATE":
        return actual.equals(Types.DateType.get());
      case "DECIMAL":
        return actual.equals(Types.DecimalType.of(declared.precision(), declared.scale()));
      case "TIME":
        return actual instanceof Types.TimeType;
      case "TIMESTAMP":
        return actual instanceof Types.TimestampType
            && ((Types.TimestampType) actual).hasTimeZone() == declared.withTimeZone();
      default:
        return false;
    }
  }

  /** Why a restriction would fail when a table is loaded. */
  public enum ProblemType {
    /** More than one distinct restriction applies to the same target. */
    CONFLICT,
    /** A row filter names a column that the table does not have exactly once. */
    MISSING_COLUMN,
    /** A declared type differs from the column type. */
    TYPE_MISMATCH,
    /** A mask that can return NULL applies to a required column. */
    NULL_ON_REQUIRED_COLUMN,
    /** The stored expression cannot be parsed. */
    INVALID_EXPRESSION
  }

  /** A reason why restrictions on a target would fail. */
  public static final class Problem {
    private final ProblemType type;
    private final List<PolicyEntity> policies;
    private final String parameter;

    private Problem(ProblemType type, List<PolicyEntity> policies, @Nullable String parameter) {
      this.type = type;
      this.policies = policies;
      this.parameter = parameter;
    }

    /**
     * @return the kind of problem
     */
    public ProblemType type() {
      return type;
    }

    /**
     * @return the policies involved
     */
    public List<PolicyEntity> policies() {
      return policies;
    }

    /**
     * @return the SQL parameter concerned, or null
     */
    @Nullable
    public String parameter() {
      return parameter;
    }
  }

  /** The restrictions on one table or column, now and after the change. */
  public static final class TargetImpact {
    private final NameIdentifier table;
    private final String column;
    private final List<PolicyEntity> current;
    private final List<PolicyEntity> proposed;
    private final List<Problem> problems;

    private TargetImpact(
        NameIdentifier table,
        @Nullable String column,
        List<PolicyEntity> current,
        List<PolicyEntity> proposed,
        List<Problem> problems) {
      this.table = table;
      this.column = column;
      this.current = current;
      this.proposed = proposed;
      this.problems = problems;
    }

    /**
     * @return the table
     */
    public NameIdentifier table() {
      return table;
    }

    /**
     * @return the column, or null when the restrictions are the table's row filters
     */
    @Nullable
    public String column() {
      return column;
    }

    /**
     * @return the policies that apply now
     */
    public List<PolicyEntity> current() {
      return current;
    }

    /**
     * @return the policies that would apply
     */
    public List<PolicyEntity> proposed() {
      return proposed;
    }

    /**
     * @return the problems of the proposed state
     */
    public List<Problem> problems() {
      return problems;
    }
  }

  private static final class Target {
    private final NameIdentifier table;
    private final Column column;
    private final MetadataObject object;
    private final Column[] columns;

    private Target(
        NameIdentifier table, @Nullable Column column, MetadataObject object, Column[] columns) {
      this.table = table;
      this.column = column;
      this.object = object;
      this.columns = columns;
    }
  }
}
