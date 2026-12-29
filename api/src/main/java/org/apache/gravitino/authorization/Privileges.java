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
package org.apache.gravitino.authorization;

import com.google.common.collect.Sets;
import java.util.Objects;
import java.util.Set;
import org.apache.gravitino.MetadataObject;

/** The helper class for {@link Privilege}. */
public class Privileges {

  private static final Set<MetadataObject.Type> TABLE_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TABLE);
  private static final Set<MetadataObject.Type> TABLE_LIKE_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TABLE,
          MetadataObject.Type.VIEW);

  private static final Set<MetadataObject.Type> MODEL_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.MODEL);

  private static final Set<MetadataObject.Type> TOPIC_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TOPIC);
  private static final Set<MetadataObject.Type> SCHEMA_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE, MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA);

  private static final Set<MetadataObject.Type> FILESET_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.FILESET);

  private static final Set<MetadataObject.Type> VIEW_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.VIEW);

  /** Types that may carry secret properties or support credential vending. */
  private static final Set<MetadataObject.Type> SECRET_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TABLE,
          MetadataObject.Type.VIEW,
          MetadataObject.Type.TOPIC,
          MetadataObject.Type.FILESET,
          MetadataObject.Type.MODEL);

  private static final Set<MetadataObject.Type> FUNCTION_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.FUNCTION);

  private static final Set<MetadataObject.Type> SEMANTIC_MODEL_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.SEMANTIC_MODEL);

  /**
   * Object types that {@link ManageGrants} can be bound to.
   *
   * <p>Binding at a parent level implicitly covers all children — for example, a grant on a SCHEMA
   * lets the holder manage privileges on every TABLE, VIEW, TOPIC, FILESET, MODEL, FUNCTION, and
   * SEMANTIC_MODEL inside it.
   */
  private static final Set<MetadataObject.Type> MANAGE_GRANTS_SUPPORTED_TYPES =
      Sets.immutableEnumSet(
          MetadataObject.Type.METALAKE,
          MetadataObject.Type.CATALOG,
          MetadataObject.Type.SCHEMA,
          MetadataObject.Type.TABLE,
          MetadataObject.Type.VIEW,
          MetadataObject.Type.TOPIC,
          MetadataObject.Type.FILESET,
          MetadataObject.Type.MODEL,
          MetadataObject.Type.FUNCTION,
          MetadataObject.Type.SEMANTIC_MODEL,
          MetadataObject.Type.DOMAIN);

  /**
   * Returns the Privilege with allow condition from the string representation.
   *
   * @param privilege The string representation of the privilege.
   * @return The Privilege.
   */
  public static Privilege allow(String privilege) {
    Privilege.Name name = Privilege.Name.valueOf(privilege);
    return allow(name);
  }

  /**
   * Returns the Privilege with allow condition from the `Privilege.Name`.
   *
   * @param name The `Privilege.Name` of the privilege.
   * @return The Privilege.
   */
  public static Privilege allow(Privilege.Name name) {
    switch (name) {
      // Catalog
      case CREATE_CATALOG:
        return CreateCatalog.allow();
      case USE_CATALOG:
        return UseCatalog.allow();

      // Schema
      case CREATE_SCHEMA:
        return CreateSchema.allow();
      case USE_SCHEMA:
        return UseSchema.allow();

      // Table
      case CREATE_TABLE:
        return CreateTable.allow();
      case MODIFY_TABLE:
        return ModifyTable.allow();
      case SELECT_TABLE:
        return SelectTable.allow();
      case PROBE_TABLE_LIKE:
        return ProbeTableLike.allow();
      case BROWSE:
        return Browse.allow();

      // Fileset
      case CREATE_FILESET:
        return CreateFileset.allow();
      case WRITE_FILESET:
        return WriteFileset.allow();
      case READ_FILESET:
        return ReadFileset.allow();

      // Topic
      case CREATE_TOPIC:
        return CreateTopic.allow();
      case PRODUCE_TOPIC:
        return ProduceTopic.allow();
      case CONSUME_TOPIC:
        return ConsumeTopic.allow();

      // User
      case MANAGE_USERS:
        return ManageUsers.allow();

      // Group
      case MANAGE_GROUPS:
        return ManageGroups.allow();

      // Role
      case CREATE_ROLE:
        return CreateRole.allow();
      case MANAGE_GRANTS:
        return ManageGrants.allow();

      //  Model
      case REGISTER_MODEL:
        return RegisterModel.allow();
      case CREATE_MODEL:
        return CreateModel.allow();
      case LINK_MODEL_VERSION:
        return LinkModelVersion.allow();
      case CREATE_MODEL_VERSION:
        return CreateModelVersion.allow();
      case USE_MODEL:
        return UseModel.allow();

      // Tag
      case CREATE_TAG:
        return CreateTag.allow();
      case APPLY_TAG:
        return ApplyTag.allow();
      case VIEW_TAG:
        return ViewTag.allow();

      // Policy
      case APPLY_POLICY:
        return ApplyPolicy.allow();
      case VIEW_POLICY:
        return ViewPolicy.allow();
      case CREATE_POLICY:
        return CreatePolicy.allow();

      // Secrets
      case VIEW_SECRET_PROVIDERS:
        return ViewSecretProviders.allow();
      case USE_SECRETS:
        return UseSecrets.allow();
      case INCLUDE_CREDENTIAL_SECRETS:
        return IncludeCredentialSecrets.allow();

      // Job template
      case REGISTER_JOB_TEMPLATE:
        return RegisterJobTemplate.allow();
      case USE_JOB_TEMPLATE:
        return UseJobTemplate.allow();

      // Job
      case RUN_JOB:
        return RunJob.allow();

      // View
      case CREATE_VIEW:
        return CreateView.allow();
      case SELECT_VIEW:
        return SelectView.allow();

      // Function
      case REGISTER_FUNCTION:
        return RegisterFunction.allow();
      case EXECUTE_FUNCTION:
        return ExecuteFunction.allow();
      case MODIFY_FUNCTION:
        return ModifyFunction.allow();

      // Semantic model
      case CREATE_SEMANTIC_MODEL:
        return CreateSemanticModel.allow();
      case USE_SEMANTIC_MODEL:
        return UseSemanticModel.allow();
      case MODIFY_SEMANTIC_MODEL:
        return ModifySemanticModel.allow();
      case MANAGE_DOMAIN:
        return ManageDomain.allow();
      case USE_DOMAIN:
        return UseDomain.allow();
      case CREATE_ONTOLOGY:
        return CreateOntology.allow();
      case USE_ONTOLOGY:
        return UseOntology.allow();
      case MODIFY_ONTOLOGY:
        return ModifyOntology.allow();
      case VIEW_DEFINITION:
        return ViewDefinition.allow();
      case CREATE_DEFINITION:
        return CreateDefinition.allow();
      case MANAGE_DEFINITIONS:
        return ManageDefinitions.allow();

      default:
        throw new IllegalArgumentException("Doesn't support the privilege: " + name);
    }
  }

  /**
   * Returns the Privilege with deny condition from the string representation.
   *
   * @param privilege The string representation of the privilege.
   * @return The Privilege.
   */
  public static Privilege deny(String privilege) {
    Privilege.Name name = Privilege.Name.valueOf(privilege);
    return deny(name);
  }

  /**
   * Returns the Privilege with deny condition from the `Privilege.Name`.
   *
   * @param name The `Privilege.Name` of the privilege.
   * @return The Privilege.
   */
  public static Privilege deny(Privilege.Name name) {
    switch (name) {
      // Catalog
      case CREATE_CATALOG:
        return CreateCatalog.deny();
      case USE_CATALOG:
        return UseCatalog.deny();

      // Schema
      case CREATE_SCHEMA:
        return CreateSchema.deny();
      case USE_SCHEMA:
        return UseSchema.deny();

      // Table
      case CREATE_TABLE:
        return CreateTable.deny();
      case MODIFY_TABLE:
        return ModifyTable.deny();
      case SELECT_TABLE:
        return SelectTable.deny();
      case PROBE_TABLE_LIKE:
        return ProbeTableLike.deny();
      case BROWSE:
        return Browse.deny();

      // Fileset
      case CREATE_FILESET:
        return CreateFileset.deny();
      case WRITE_FILESET:
        return WriteFileset.deny();
      case READ_FILESET:
        return ReadFileset.deny();

      // Topic
      case CREATE_TOPIC:
        return CreateTopic.deny();
      case PRODUCE_TOPIC:
        return ProduceTopic.deny();
      case CONSUME_TOPIC:
        return ConsumeTopic.deny();

      // User
      case MANAGE_USERS:
        return ManageUsers.deny();

      // Group
      case MANAGE_GROUPS:
        return ManageGroups.deny();

      // Role
      case CREATE_ROLE:
        return CreateRole.deny();
      case MANAGE_GRANTS:
        return ManageGrants.deny();

      // Model
      case REGISTER_MODEL:
        return RegisterModel.deny();
      case CREATE_MODEL:
        return CreateModel.deny();
      case LINK_MODEL_VERSION:
        return LinkModelVersion.deny();
      case CREATE_MODEL_VERSION:
        return CreateModelVersion.deny();
      case USE_MODEL:
        return UseModel.deny();

      // Tag
      case CREATE_TAG:
        return CreateTag.deny();
      case APPLY_TAG:
        return ApplyTag.deny();
      case VIEW_TAG:
        return ViewTag.deny();

      // Policy
      case APPLY_POLICY:
        return ApplyPolicy.deny();
      case VIEW_POLICY:
        return ViewPolicy.deny();
      case CREATE_POLICY:
        return CreatePolicy.deny();

      // Secrets
      case VIEW_SECRET_PROVIDERS:
        return ViewSecretProviders.deny();
      case USE_SECRETS:
        return UseSecrets.deny();
      case INCLUDE_CREDENTIAL_SECRETS:
        return IncludeCredentialSecrets.deny();

      // Job template
      case REGISTER_JOB_TEMPLATE:
        return RegisterJobTemplate.deny();
      case USE_JOB_TEMPLATE:
        return UseJobTemplate.deny();

      // Job
      case RUN_JOB:
        return RunJob.deny();

      // View
      case CREATE_VIEW:
        return CreateView.deny();
      case SELECT_VIEW:
        return SelectView.deny();

      // Function
      case REGISTER_FUNCTION:
        return RegisterFunction.deny();
      case EXECUTE_FUNCTION:
        return ExecuteFunction.deny();
      case MODIFY_FUNCTION:
        return ModifyFunction.deny();

      // Semantic model
      case CREATE_SEMANTIC_MODEL:
        return CreateSemanticModel.deny();
      case USE_SEMANTIC_MODEL:
        return UseSemanticModel.deny();
      case MODIFY_SEMANTIC_MODEL:
        return ModifySemanticModel.deny();
      case MANAGE_DOMAIN:
        return ManageDomain.deny();
      case USE_DOMAIN:
        return UseDomain.deny();
      case CREATE_ONTOLOGY:
        return CreateOntology.deny();
      case USE_ONTOLOGY:
        return UseOntology.deny();
      case MODIFY_ONTOLOGY:
        return ModifyOntology.deny();
      case VIEW_DEFINITION:
        return ViewDefinition.deny();
      case CREATE_DEFINITION:
        return CreateDefinition.deny();
      case MANAGE_DEFINITIONS:
        return ManageDefinitions.deny();

      default:
        throw new IllegalArgumentException("Doesn't support the privilege: " + name);
    }
  }

  /**
   * Abstract class representing a generic privilege.
   *
   * @param <T> the type of the privilege
   */
  public abstract static class GenericPrivilege<T extends GenericPrivilege<T>>
      implements Privilege {
    private final Condition condition;
    private final Name name;

    /**
     * Constructor for GenericPrivilege.
     *
     * @param condition the condition of the privilege
     * @param name the name of the privilege
     */
    protected GenericPrivilege(Condition condition, Name name) {
      this.condition = condition;
      this.name = name;
    }

    @Override
    public Name name() {
      return name;
    }

    @Override
    public Condition condition() {
      return condition;
    }

    @Override
    public String simpleString() {
      return condition.name() + " " + name.name().toLowerCase().replace('_', ' ');
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof GenericPrivilege)) return false;
      GenericPrivilege<?> that = (GenericPrivilege<?>) o;
      return condition == that.condition && name == that.name;
    }

    @Override
    public int hashCode() {
      return Objects.hash(condition, name);
    }
  }

  /** The privilege to create a catalog. */
  public static class CreateCatalog extends GenericPrivilege<CreateCatalog> {
    private static final CreateCatalog ALLOW_INSTANCE =
        new CreateCatalog(Condition.ALLOW, Name.CREATE_CATALOG);
    private static final CreateCatalog DENY_INSTANCE =
        new CreateCatalog(Condition.DENY, Name.CREATE_CATALOG);

    private CreateCatalog(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateCatalog allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateCatalog deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to use a catalog. */
  public static class UseCatalog extends GenericPrivilege<UseCatalog> {
    private static final UseCatalog ALLOW_INSTANCE =
        new UseCatalog(Condition.ALLOW, Name.USE_CATALOG);
    private static final UseCatalog DENY_INSTANCE =
        new UseCatalog(Condition.DENY, Name.USE_CATALOG);

    private UseCatalog(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseCatalog allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseCatalog deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.CATALOG;
    }
  }

  /** The privilege to use a schema. */
  public static class UseSchema extends GenericPrivilege<UseSchema> {
    private static final UseSchema ALLOW_INSTANCE = new UseSchema(Condition.ALLOW, Name.USE_SCHEMA);
    private static final UseSchema DENY_INSTANCE = new UseSchema(Condition.DENY, Name.USE_SCHEMA);

    private UseSchema(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseSchema allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseSchema deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a schema. */
  public static class CreateSchema extends GenericPrivilege<CreateSchema> {
    private static final CreateSchema ALLOW_INSTANCE =
        new CreateSchema(Condition.ALLOW, Name.CREATE_SCHEMA);
    private static final CreateSchema DENY_INSTANCE =
        new CreateSchema(Condition.DENY, Name.CREATE_SCHEMA);

    private CreateSchema(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateSchema allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateSchema deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a table. */
  public static class CreateTable extends GenericPrivilege<CreateTable> {
    private static final CreateTable ALLOW_INSTANCE =
        new CreateTable(Condition.ALLOW, Name.CREATE_TABLE);
    private static final CreateTable DENY_INSTANCE =
        new CreateTable(Condition.DENY, Name.CREATE_TABLE);

    private CreateTable(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateTable allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateTable deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to select data from a table. */
  public static class SelectTable extends GenericPrivilege<SelectTable> {
    private static final SelectTable ALLOW_INSTANCE =
        new SelectTable(Condition.ALLOW, Name.SELECT_TABLE);
    private static final SelectTable DENY_INSTANCE =
        new SelectTable(Condition.DENY, Name.SELECT_TABLE);

    private SelectTable(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static SelectTable allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static SelectTable deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TABLE_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to write data to a table or modify the table schema. */
  public static class ModifyTable extends GenericPrivilege<ModifyTable> {
    private static final ModifyTable ALLOW_INSTANCE =
        new ModifyTable(Condition.ALLOW, Name.MODIFY_TABLE);
    private static final ModifyTable DENY_INSTANCE =
        new ModifyTable(Condition.DENY, Name.MODIFY_TABLE);

    private ModifyTable(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ModifyTable allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ModifyTable deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TABLE_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to probe whether a table-like object exists. */
  public static class ProbeTableLike extends GenericPrivilege<ProbeTableLike> {
    private static final ProbeTableLike ALLOW_INSTANCE =
        new ProbeTableLike(Condition.ALLOW, Name.PROBE_TABLE_LIKE);
    private static final ProbeTableLike DENY_INSTANCE =
        new ProbeTableLike(Condition.DENY, Name.PROBE_TABLE_LIKE);

    private ProbeTableLike(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ProbeTableLike allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ProbeTableLike deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TABLE_LIKE_SUPPORTED_TYPES.contains(type);
    }
  }

  /**
   * The opt-in privilege to discover a limited approved table summary without granting table load,
   * data read, or credential access.
   */
  public static class Browse extends GenericPrivilege<Browse> {
    private static final Browse ALLOW_INSTANCE = new Browse(Condition.ALLOW, Name.BROWSE);
    private static final Browse DENY_INSTANCE = new Browse(Condition.DENY, Name.BROWSE);

    private Browse(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static Browse allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static Browse deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TABLE_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a fileset. */
  public static class CreateFileset extends GenericPrivilege<CreateFileset> {
    private static final CreateFileset ALLOW_INSTANCE =
        new CreateFileset(Condition.ALLOW, Name.CREATE_FILESET);
    private static final CreateFileset DENY_INSTANCE =
        new CreateFileset(Condition.DENY, Name.CREATE_FILESET);

    private CreateFileset(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateFileset allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateFileset deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to read a fileset. */
  public static class ReadFileset extends GenericPrivilege<ReadFileset> {
    private static final ReadFileset ALLOW_INSTANCE =
        new ReadFileset(Condition.ALLOW, Name.READ_FILESET);
    private static final ReadFileset DENY_INSTANCE =
        new ReadFileset(Condition.DENY, Name.READ_FILESET);

    private ReadFileset(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ReadFileset allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ReadFileset deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return FILESET_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to write a fileset. */
  public static class WriteFileset extends GenericPrivilege<WriteFileset> {
    private static final WriteFileset ALLOW_INSTANCE =
        new WriteFileset(Condition.ALLOW, Name.WRITE_FILESET);
    private static final WriteFileset DENY_INSTANCE =
        new WriteFileset(Condition.DENY, Name.WRITE_FILESET);

    private WriteFileset(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static WriteFileset allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static WriteFileset deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return FILESET_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a topic. */
  public static class CreateTopic extends GenericPrivilege<CreateTopic> {
    private static final CreateTopic ALLOW_INSTANCE =
        new CreateTopic(Condition.ALLOW, Name.CREATE_TOPIC);
    private static final CreateTopic DENY_INSTANCE =
        new CreateTopic(Condition.DENY, Name.CREATE_TOPIC);

    private CreateTopic(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateTopic allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateTopic deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to consume from a topic. */
  public static class ConsumeTopic extends GenericPrivilege<ConsumeTopic> {
    private static final ConsumeTopic ALLOW_INSTANCE =
        new ConsumeTopic(Condition.ALLOW, Name.CONSUME_TOPIC);
    private static final ConsumeTopic DENY_INSTANCE =
        new ConsumeTopic(Condition.DENY, Name.CONSUME_TOPIC);

    private ConsumeTopic(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ConsumeTopic allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ConsumeTopic deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TOPIC_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to produce to a topic. */
  public static class ProduceTopic extends GenericPrivilege<ProduceTopic> {
    private static final ProduceTopic ALLOW_INSTANCE =
        new ProduceTopic(Condition.ALLOW, Name.PRODUCE_TOPIC);
    private static final ProduceTopic DENY_INSTANCE =
        new ProduceTopic(Condition.DENY, Name.PRODUCE_TOPIC);

    private ProduceTopic(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ProduceTopic allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ProduceTopic deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return TOPIC_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to manage users. */
  public static class ManageUsers extends GenericPrivilege<ManageUsers> {
    private static final ManageUsers ALLOW_INSTANCE =
        new ManageUsers(Condition.ALLOW, Name.MANAGE_USERS);
    private static final ManageUsers DENY_INSTANCE =
        new ManageUsers(Condition.DENY, Name.MANAGE_USERS);

    private ManageUsers(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ManageUsers allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ManageUsers deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to manage groups. */
  public static class ManageGroups extends GenericPrivilege<ManageGroups> {
    private static final ManageGroups ALLOW_INSTANCE =
        new ManageGroups(Condition.ALLOW, Name.MANAGE_GROUPS);
    private static final ManageGroups DENY_INSTANCE =
        new ManageGroups(Condition.DENY, Name.MANAGE_GROUPS);

    private ManageGroups(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ManageGroups allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ManageGroups deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to create a role. */
  public static class CreateRole extends GenericPrivilege<CreateRole> {
    private static final CreateRole ALLOW_INSTANCE =
        new CreateRole(Condition.ALLOW, Name.CREATE_ROLE);
    private static final CreateRole DENY_INSTANCE =
        new CreateRole(Condition.DENY, Name.CREATE_ROLE);

    private CreateRole(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateRole allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateRole deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /**
   * The privilege to grant or revoke privileges on securable objects. If bound on the metalake, we
   * can grant or revoke the role for users or groups.
   *
   * <p>Unlike most privileges, this can be bound at any level of the object hierarchy — METALAKE,
   * CATALOG, SCHEMA, TABLE, VIEW, TOPIC, FILESET, or MODEL. A grant at a parent level implicitly
   * covers all descendants within it.
   */
  public static class ManageGrants extends GenericPrivilege<ManageGrants> {
    private static final ManageGrants ALLOW_INSTANCE =
        new ManageGrants(Condition.ALLOW, Name.MANAGE_GRANTS);
    private static final ManageGrants DENY_INSTANCE =
        new ManageGrants(Condition.DENY, Name.MANAGE_GRANTS);

    private ManageGrants(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ManageGrants allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ManageGrants deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return MANAGE_GRANTS_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to register a model */
  public static class RegisterModel extends GenericPrivilege<RegisterModel> {
    private static final RegisterModel ALLOW_INSTANCE =
        new RegisterModel(Condition.ALLOW, Name.REGISTER_MODEL);
    private static final RegisterModel DENY_INSTANCE =
        new RegisterModel(Condition.DENY, Name.REGISTER_MODEL);

    private RegisterModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static RegisterModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static RegisterModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to view the metadata of the model and download all the model versions */
  public static class UseModel extends GenericPrivilege<UseModel> {
    private static final UseModel ALLOW_INSTANCE = new UseModel(Condition.ALLOW, Name.USE_MODEL);
    private static final UseModel DENY_INSTANCE = new UseModel(Condition.DENY, Name.USE_MODEL);

    private UseModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return MODEL_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to link a model version */
  public static class LinkModelVersion extends GenericPrivilege<LinkModelVersion> {
    private static final LinkModelVersion ALLOW_INSTANCE =
        new LinkModelVersion(Condition.ALLOW, Name.LINK_MODEL_VERSION);
    private static final LinkModelVersion DENY_INSTANCE =
        new LinkModelVersion(Condition.DENY, Name.LINK_MODEL_VERSION);

    private LinkModelVersion(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static LinkModelVersion allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static LinkModelVersion deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return MODEL_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a model. */
  @Deprecated
  public static class CreateModel extends GenericPrivilege<CreateModel> {
    private static final CreateModel ALLOW_INSTANCE =
        new CreateModel(Condition.ALLOW, Name.CREATE_MODEL);
    private static final CreateModel DENY_INSTANCE =
        new CreateModel(Condition.DENY, Name.CREATE_MODEL);

    private CreateModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a model version */
  @Deprecated
  public static class CreateModelVersion extends GenericPrivilege<CreateModelVersion> {
    private static final CreateModelVersion ALLOW_INSTANCE =
        new CreateModelVersion(Condition.ALLOW, Name.CREATE_MODEL_VERSION);
    private static final CreateModelVersion DENY_INSTANCE =
        new CreateModelVersion(Condition.DENY, Name.CREATE_MODEL_VERSION);

    private CreateModelVersion(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateModelVersion allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateModelVersion deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return MODEL_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a tag */
  public static class CreateTag extends GenericPrivilege<CreateTag> {
    private static final CreateTag ALLOW_INSTANCE = new CreateTag(Condition.ALLOW, Name.CREATE_TAG);
    private static final CreateTag DENY_INSTANCE = new CreateTag(Condition.DENY, Name.CREATE_TAG);

    /**
     * Constructor for GenericPrivilege.
     *
     * @param condition the condition of the privilege
     * @param name the name of the privilege
     */
    protected CreateTag(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateTag allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateTag deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to apply tag to object. */
  public static final class ApplyTag extends GenericPrivilege<ApplyTag> {

    private static final ApplyTag ALLOW_INSTANCE = new ApplyTag(Condition.ALLOW, Name.APPLY_TAG);
    private static final ApplyTag DENY_INSTANCE = new ApplyTag(Condition.DENY, Name.APPLY_TAG);

    /**
     * Constructor for GenericPrivilege.
     *
     * @param condition the condition of the privilege
     * @param name the name of the privilege
     */
    ApplyTag(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ApplyTag allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ApplyTag deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.TAG;
    }
  }

  /** The privilege to view tag metadata and associations. */
  public static final class ViewTag extends GenericPrivilege<ViewTag> {

    private static final ViewTag ALLOW_INSTANCE = new ViewTag(Condition.ALLOW, Name.VIEW_TAG);
    private static final ViewTag DENY_INSTANCE = new ViewTag(Condition.DENY, Name.VIEW_TAG);

    private ViewTag(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ViewTag allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ViewTag deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.TAG;
    }
  }

  /** The privilege to create a tag */
  public static class CreatePolicy extends GenericPrivilege<CreatePolicy> {
    private static final CreatePolicy ALLOW_INSTANCE =
        new CreatePolicy(Condition.ALLOW, Name.CREATE_POLICY);
    private static final CreatePolicy DENY_INSTANCE =
        new CreatePolicy(Condition.DENY, Name.CREATE_POLICY);

    /**
     * Constructor for GenericPrivilege.
     *
     * @param condition the condition of the privilege
     * @param name the name of the privilege
     */
    protected CreatePolicy(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreatePolicy allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreatePolicy deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to run a job. */
  public static class RunJob extends GenericPrivilege<RunJob> {
    private static final RunJob ALLOW_INSTANCE = new RunJob(Condition.ALLOW, Name.RUN_JOB);
    private static final RunJob DENY_INSTANCE = new RunJob(Condition.DENY, Name.RUN_JOB);

    private RunJob(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static RunJob allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static RunJob deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to apply policy to object. */
  public static final class ApplyPolicy extends GenericPrivilege<ApplyPolicy> {

    private static final ApplyPolicy ALLOW_INSTANCE =
        new ApplyPolicy(Condition.ALLOW, Name.APPLY_POLICY);
    private static final ApplyPolicy DENY_INSTANCE =
        new ApplyPolicy(Condition.DENY, Name.APPLY_POLICY);

    /**
     * Constructor for GenericPrivilege.
     *
     * @param condition the condition of the privilege
     * @param name the name of the privilege
     */
    ApplyPolicy(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ApplyPolicy allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ApplyPolicy deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.POLICY;
    }
  }

  /** The privilege to view policy metadata, content, and associations. */
  public static final class ViewPolicy extends GenericPrivilege<ViewPolicy> {

    private static final ViewPolicy ALLOW_INSTANCE =
        new ViewPolicy(Condition.ALLOW, Name.VIEW_POLICY);
    private static final ViewPolicy DENY_INSTANCE =
        new ViewPolicy(Condition.DENY, Name.VIEW_POLICY);

    private ViewPolicy(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ViewPolicy allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ViewPolicy deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.POLICY;
    }
  }

  /** The privilege to list configured secrets providers. */
  public static final class ViewSecretProviders extends GenericPrivilege<ViewSecretProviders> {

    private static final ViewSecretProviders ALLOW_INSTANCE =
        new ViewSecretProviders(Condition.ALLOW, Name.VIEW_SECRET_PROVIDERS);
    private static final ViewSecretProviders DENY_INSTANCE =
        new ViewSecretProviders(Condition.DENY, Name.VIEW_SECRET_PROVIDERS);

    private ViewSecretProviders(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ViewSecretProviders allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ViewSecretProviders deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /**
   * The privilege required to call {@code getSecrets}. Without {@link IncludeCredentialSecrets},
   * cloud access-key pairs are omitted from the result.
   *
   * <p>Catalog {@code getCredentials} requires both this privilege and {@link
   * IncludeCredentialSecrets}, or metalake ownership, in addition to metadata access. Fileset
   * credential authorization is path-based. Callers that are not the metalake owner and lack this
   * privilege receive an empty {@code getSecrets} result rather than a forbidden error, once they
   * can already access the metadata object.
   */
  public static final class UseSecrets extends GenericPrivilege<UseSecrets> {

    private static final UseSecrets ALLOW_INSTANCE =
        new UseSecrets(Condition.ALLOW, Name.USE_SECRETS);
    private static final UseSecrets DENY_INSTANCE =
        new UseSecrets(Condition.DENY, Name.USE_SECRETS);

    private UseSecrets(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseSecrets allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseSecrets deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SECRET_SUPPORTED_TYPES.contains(type);
    }
  }

  /**
   * When held together with {@link UseSecrets}, includes cloud access-key pairs and other
   * credential secrets in the {@code getSecrets} result. Both privileges are also required for
   * catalog {@code getCredentials}, unless the caller is the metalake owner.
   *
   * <p>Does not authorize {@code getSecrets} or {@code getCredentials} by itself. Metalake owners
   * and holders of both privileges receive the full secrets map; holders of only {@link UseSecrets}
   * get cloud access-key pairs omitted.
   */
  public static final class IncludeCredentialSecrets
      extends GenericPrivilege<IncludeCredentialSecrets> {

    private static final IncludeCredentialSecrets ALLOW_INSTANCE =
        new IncludeCredentialSecrets(Condition.ALLOW, Name.INCLUDE_CREDENTIAL_SECRETS);
    private static final IncludeCredentialSecrets DENY_INSTANCE =
        new IncludeCredentialSecrets(Condition.DENY, Name.INCLUDE_CREDENTIAL_SECRETS);

    private IncludeCredentialSecrets(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static IncludeCredentialSecrets allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static IncludeCredentialSecrets deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SECRET_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to register a job template. */
  public static class RegisterJobTemplate extends GenericPrivilege<RegisterJobTemplate> {
    private static final RegisterJobTemplate ALLOW_INSTANCE =
        new RegisterJobTemplate(Condition.ALLOW, Name.REGISTER_JOB_TEMPLATE);
    private static final RegisterJobTemplate DENY_INSTANCE =
        new RegisterJobTemplate(Condition.DENY, Name.REGISTER_JOB_TEMPLATE);

    private RegisterJobTemplate(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static RegisterJobTemplate allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static RegisterJobTemplate deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to use a job template. */
  public static class UseJobTemplate extends GenericPrivilege<UseJobTemplate> {
    private static final UseJobTemplate ALLOW_INSTANCE =
        new UseJobTemplate(Condition.ALLOW, Name.USE_JOB_TEMPLATE);
    private static final UseJobTemplate DENY_INSTANCE =
        new UseJobTemplate(Condition.DENY, Name.USE_JOB_TEMPLATE);

    private UseJobTemplate(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseJobTemplate allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseJobTemplate deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.JOB_TEMPLATE;
    }
  }

  /** The privilege to create a view. */
  public static class CreateView extends GenericPrivilege<CreateView> {
    private static final CreateView ALLOW_INSTANCE =
        new CreateView(Condition.ALLOW, Name.CREATE_VIEW);
    private static final CreateView DENY_INSTANCE =
        new CreateView(Condition.DENY, Name.CREATE_VIEW);

    private CreateView(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateView allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateView deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to select data from a view. */
  public static class SelectView extends GenericPrivilege<SelectView> {
    private static final SelectView ALLOW_INSTANCE =
        new SelectView(Condition.ALLOW, Name.SELECT_VIEW);
    private static final SelectView DENY_INSTANCE =
        new SelectView(Condition.DENY, Name.SELECT_VIEW);

    private SelectView(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static SelectView allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static SelectView deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return VIEW_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to register a function. */
  public static class RegisterFunction extends GenericPrivilege<RegisterFunction> {
    private static final RegisterFunction ALLOW_INSTANCE =
        new RegisterFunction(Condition.ALLOW, Name.REGISTER_FUNCTION);
    private static final RegisterFunction DENY_INSTANCE =
        new RegisterFunction(Condition.DENY, Name.REGISTER_FUNCTION);

    private RegisterFunction(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static RegisterFunction allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static RegisterFunction deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to execute (invoke) a function and view its metadata. */
  public static class ExecuteFunction extends GenericPrivilege<ExecuteFunction> {
    private static final ExecuteFunction ALLOW_INSTANCE =
        new ExecuteFunction(Condition.ALLOW, Name.EXECUTE_FUNCTION);
    private static final ExecuteFunction DENY_INSTANCE =
        new ExecuteFunction(Condition.DENY, Name.EXECUTE_FUNCTION);

    private ExecuteFunction(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ExecuteFunction allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ExecuteFunction deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return FUNCTION_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to alter a function's metadata. */
  public static class ModifyFunction extends GenericPrivilege<ModifyFunction> {
    private static final ModifyFunction ALLOW_INSTANCE =
        new ModifyFunction(Condition.ALLOW, Name.MODIFY_FUNCTION);
    private static final ModifyFunction DENY_INSTANCE =
        new ModifyFunction(Condition.DENY, Name.MODIFY_FUNCTION);

    private ModifyFunction(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ModifyFunction allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ModifyFunction deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return FUNCTION_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to create a semantic model. */
  public static class CreateSemanticModel extends GenericPrivilege<CreateSemanticModel> {
    private static final CreateSemanticModel ALLOW_INSTANCE =
        new CreateSemanticModel(Condition.ALLOW, Name.CREATE_SEMANTIC_MODEL);
    private static final CreateSemanticModel DENY_INSTANCE =
        new CreateSemanticModel(Condition.DENY, Name.CREATE_SEMANTIC_MODEL);

    private CreateSemanticModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static CreateSemanticModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static CreateSemanticModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SCHEMA_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to discover a semantic model and load its definition. */
  public static class UseSemanticModel extends GenericPrivilege<UseSemanticModel> {
    private static final UseSemanticModel ALLOW_INSTANCE =
        new UseSemanticModel(Condition.ALLOW, Name.USE_SEMANTIC_MODEL);
    private static final UseSemanticModel DENY_INSTANCE =
        new UseSemanticModel(Condition.DENY, Name.USE_SEMANTIC_MODEL);

    private UseSemanticModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static UseSemanticModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static UseSemanticModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SEMANTIC_MODEL_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to rename a semantic model or alter its definition and metadata. */
  public static class ModifySemanticModel extends GenericPrivilege<ModifySemanticModel> {
    private static final ModifySemanticModel ALLOW_INSTANCE =
        new ModifySemanticModel(Condition.ALLOW, Name.MODIFY_SEMANTIC_MODEL);
    private static final ModifySemanticModel DENY_INSTANCE =
        new ModifySemanticModel(Condition.DENY, Name.MODIFY_SEMANTIC_MODEL);

    private ModifySemanticModel(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The instance with allow condition of the privilege.
     */
    public static ModifySemanticModel allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The instance with deny condition of the privilege.
     */
    public static ModifySemanticModel deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return SEMANTIC_MODEL_SUPPORTED_TYPES.contains(type);
    }
  }

  /** The privilege to manage domains. */
  public static class ManageDomain extends GenericPrivilege<ManageDomain> {

    private static final ManageDomain ALLOW_INSTANCE =
        new ManageDomain(Condition.ALLOW, Name.MANAGE_DOMAIN);
    private static final ManageDomain DENY_INSTANCE =
        new ManageDomain(Condition.DENY, Name.MANAGE_DOMAIN);

    private ManageDomain(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static ManageDomain allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static ManageDomain deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN;
    }
  }

  /** The privilege to use published domains. */
  public static class UseDomain extends GenericPrivilege<UseDomain> {

    private static final UseDomain ALLOW_INSTANCE = new UseDomain(Condition.ALLOW, Name.USE_DOMAIN);
    private static final UseDomain DENY_INSTANCE = new UseDomain(Condition.DENY, Name.USE_DOMAIN);

    private UseDomain(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static UseDomain allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static UseDomain deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN;
    }
  }

  /** The privilege to create ontologies. */
  public static class CreateOntology extends GenericPrivilege<CreateOntology> {

    private static final CreateOntology ALLOW_INSTANCE =
        new CreateOntology(Condition.ALLOW, Name.CREATE_ONTOLOGY);
    private static final CreateOntology DENY_INSTANCE =
        new CreateOntology(Condition.DENY, Name.CREATE_ONTOLOGY);

    private CreateOntology(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static CreateOntology allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static CreateOntology deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE;
    }
  }

  /** The privilege to load and export ontologies. */
  public static class UseOntology extends GenericPrivilege<UseOntology> {

    private static final UseOntology ALLOW_INSTANCE =
        new UseOntology(Condition.ALLOW, Name.USE_ONTOLOGY);
    private static final UseOntology DENY_INSTANCE =
        new UseOntology(Condition.DENY, Name.USE_ONTOLOGY);

    private UseOntology(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static UseOntology allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static UseOntology deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.ONTOLOGY;
    }
  }

  /** The privilege to alter ontologies. */
  public static class ModifyOntology extends GenericPrivilege<ModifyOntology> {

    private static final ModifyOntology ALLOW_INSTANCE =
        new ModifyOntology(Condition.ALLOW, Name.MODIFY_ONTOLOGY);
    private static final ModifyOntology DENY_INSTANCE =
        new ModifyOntology(Condition.DENY, Name.MODIFY_ONTOLOGY);

    private ModifyOntology(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static ModifyOntology allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static ModifyOntology deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.ONTOLOGY;
    }
  }

  /** The privilege to read published glossary definitions. */
  public static class ViewDefinition extends GenericPrivilege<ViewDefinition> {

    private static final ViewDefinition ALLOW_INSTANCE =
        new ViewDefinition(Condition.ALLOW, Name.VIEW_DEFINITION);
    private static final ViewDefinition DENY_INSTANCE =
        new ViewDefinition(Condition.DENY, Name.VIEW_DEFINITION);

    private ViewDefinition(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static ViewDefinition allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static ViewDefinition deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN;
    }
  }

  /** The privilege to create glossary definitions and maintain owned definitions. */
  public static class CreateDefinition extends GenericPrivilege<CreateDefinition> {

    private static final CreateDefinition ALLOW_INSTANCE =
        new CreateDefinition(Condition.ALLOW, Name.CREATE_DEFINITION);
    private static final CreateDefinition DENY_INSTANCE =
        new CreateDefinition(Condition.DENY, Name.CREATE_DEFINITION);

    private CreateDefinition(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static CreateDefinition allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static CreateDefinition deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN;
    }
  }

  /** The privilege to manage all glossary definitions. */
  public static class ManageDefinitions extends GenericPrivilege<ManageDefinitions> {

    private static final ManageDefinitions ALLOW_INSTANCE =
        new ManageDefinitions(Condition.ALLOW, Name.MANAGE_DEFINITIONS);
    private static final ManageDefinitions DENY_INSTANCE =
        new ManageDefinitions(Condition.DENY, Name.MANAGE_DEFINITIONS);

    private ManageDefinitions(Condition condition, Name name) {
      super(condition, name);
    }

    /**
     * @return The allowed privilege.
     */
    public static ManageDefinitions allow() {
      return ALLOW_INSTANCE;
    }

    /**
     * @return The denied privilege.
     */
    public static ManageDefinitions deny() {
      return DENY_INSTANCE;
    }

    @Override
    public boolean canBindTo(MetadataObject.Type type) {
      return type == MetadataObject.Type.METALAKE || type == MetadataObject.Type.DOMAIN;
    }
  }
}
