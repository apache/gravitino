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
package org.apache.gravitino.utils;

import static org.apache.gravitino.Entity.EntityType.DOMAIN;
import static org.apache.gravitino.Entity.EntityType.GLOSSARY_TERM;
import static org.apache.gravitino.Entity.EntityType.GROUP;
import static org.apache.gravitino.Entity.EntityType.JOB;
import static org.apache.gravitino.Entity.EntityType.JOB_TEMPLATE;
import static org.apache.gravitino.Entity.EntityType.ONTOLOGY;
import static org.apache.gravitino.Entity.EntityType.POLICY;
import static org.apache.gravitino.Entity.EntityType.ROLE;
import static org.apache.gravitino.Entity.EntityType.TAG;
import static org.apache.gravitino.Entity.EntityType.USER;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;

/**
 * A name identifier is a sequence of names separated by dots. It's used to identify a metalake, a
 * catalog, a schema or a table. For example, "metalake1" can represent a metalake,
 * "metalake1.catalog1" can represent a catalog, "metalake1.catalog1.schema1" can represent a
 * schema.
 */
public class NameIdentifierUtil {

  private static final Pattern DOTTED_TOPIC_NAME = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

  private NameIdentifierUtil() {}

  private static final Set<Entity.EntityType> SUPPORT_VIRTUAL_NAMESPACE_TYPES =
      ImmutableSet.of(
          USER, GROUP, ROLE, TAG, POLICY, JOB, JOB_TEMPLATE, DOMAIN, ONTOLOGY, GLOSSARY_TERM);

  /**
   * Create the metalake {@link NameIdentifierUtil} with the given name.
   *
   * @param metalake The metalake name
   * @return The created metalake {@link NameIdentifier}
   */
  public static NameIdentifier ofMetalake(String metalake) {
    return NameIdentifier.of(metalake);
  }

  /**
   * Create the catalog {@link NameIdentifierUtil} with the given metalake and catalog name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @return The created catalog {@link NameIdentifier}
   */
  public static NameIdentifier ofCatalog(String metalake, String catalog) {
    return NameIdentifier.of(metalake, catalog);
  }

  /**
   * Create the schema {@link NameIdentifierUtil} with the given metalake, catalog and schema name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @return The created schema {@link NameIdentifierUtil}
   */
  public static NameIdentifier ofSchema(String metalake, String catalog, String schema) {
    return NameIdentifier.of(metalake, catalog, schema);
  }

  /**
   * Create the table {@link NameIdentifier} with the given metalake, catalog, schema and table
   * name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param table The table name
   * @return The created table {@link NameIdentifier}
   */
  public static NameIdentifier ofTable(
      String metalake, String catalog, String schema, String table) {
    return NameIdentifier.of(metalake, catalog, schema, table);
  }

  /**
   * Create the view {@link NameIdentifier} with the given metalake, catalog, schema and view name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param view The view name
   * @return The created view {@link NameIdentifier}
   */
  public static NameIdentifier ofView(String metalake, String catalog, String schema, String view) {
    return NameIdentifier.of(metalake, catalog, schema, view);
  }

  /**
   * Create the semantic model {@link NameIdentifier} with the given parent names.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param semanticModel The semantic model name
   * @return The created semantic model {@link NameIdentifier}
   */
  public static NameIdentifier ofSemanticModel(
      String metalake, String catalog, String schema, String semanticModel) {
    return NameIdentifier.of(metalake, catalog, schema, semanticModel);
  }

  /**
   * Create the tag {@link NameIdentifier} with the given metalake and tag name.
   *
   * @param metalake The metalake name
   * @param tagName The tag name
   * @return The created tag {@link NameIdentifier}
   */
  public static NameIdentifier ofTag(String metalake, String tagName) {
    return NameIdentifier.of(NamespaceUtil.ofTag(metalake), tagName);
  }

  /**
   * Create the policy {@link NameIdentifier} with the given metalake and policy name.
   *
   * @param metalake The metalake name
   * @param policyName The policy name
   * @return the created policy {@link NameIdentifier}
   */
  public static NameIdentifier ofPolicy(String metalake, String policyName) {
    return NameIdentifier.of(NamespaceUtil.ofPolicy(metalake), policyName);
  }

  /**
   * Create the user {@link NameIdentifier} with the given metalake and username.
   *
   * @param metalake The metalake name
   * @param userName The username
   * @return the created user {@link NameIdentifier}
   */
  public static NameIdentifier ofUser(String metalake, String userName) {
    return NameIdentifier.of(NamespaceUtil.ofUser(metalake), userName);
  }

  /**
   * Create the role {@link NameIdentifier} with the given metalake and role name.
   *
   * @param metalake The metalake name
   * @param roleName The role name
   * @return the created role {@link NameIdentifier}
   */
  public static NameIdentifier ofRole(String metalake, String roleName) {
    return NameIdentifier.of(NamespaceUtil.ofRole(metalake), roleName);
  }

  /**
   * Create the column {@link NameIdentifier} with the given metalake, catalog, schema, table and
   * column name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param table The table name
   * @param column The column name
   * @return The created column {@link NameIdentifier}
   */
  public static NameIdentifier ofColumn(
      String metalake, String catalog, String schema, String table, String column) {
    return NameIdentifier.of(metalake, catalog, schema, table, column);
  }

  /**
   * Create the fileset {@link NameIdentifier} with the given metalake, catalog, schema and fileset
   * name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param fileset The fileset name
   * @return The created fileset {@link NameIdentifier}
   */
  public static NameIdentifier ofFileset(
      String metalake, String catalog, String schema, String fileset) {
    return NameIdentifier.of(metalake, catalog, schema, fileset);
  }

  /**
   * Create the topic {@link NameIdentifier} with the given metalake, catalog, schema and topic
   * name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param topic The topic name
   * @return The created topic {@link NameIdentifier}
   */
  public static NameIdentifier ofTopic(
      String metalake, String catalog, String schema, String topic) {
    return NameIdentifier.of(metalake, catalog, schema, topic);
  }

  /**
   * Create the model {@link NameIdentifier} with the given metalake, catalog, schema and model
   * name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param model The model name
   * @return The created model {@link NameIdentifier}
   */
  public static NameIdentifier ofModel(
      String metalake, String catalog, String schema, String model) {
    return NameIdentifier.of(metalake, catalog, schema, model);
  }

  /**
   * Create the function {@link NameIdentifier} with the given metalake, catalog, schema and
   * function name.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param function The function name
   * @return The created function {@link NameIdentifier}
   */
  public static NameIdentifier ofFunction(
      String metalake, String catalog, String schema, String function) {
    return NameIdentifier.of(metalake, catalog, schema, function);
  }

  /**
   * Create the model {@link NameIdentifier} from the give model version's namespace.
   *
   * @param modelVersionNs The model version's namespace
   * @return The created model {@link NameIdentifier}
   */
  public static NameIdentifier toModelIdentifier(Namespace modelVersionNs) {
    return NameIdentifier.of(modelVersionNs.levels());
  }

  /**
   * Create the model {@link NameIdentifier} from the give model version's name identifier.
   *
   * @param modelIdent The model version's name identifier
   * @return The created model {@link NameIdentifier}
   */
  public static NameIdentifier toModelIdentifier(NameIdentifier modelIdent) {
    return NameIdentifier.of(modelIdent.namespace().levels());
  }

  /**
   * Create the model version {@link NameIdentifier} with the given metalake, catalog, schema, model
   * and version.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param model The model name
   * @param version The model version
   * @return The created model version {@link NameIdentifier}
   */
  public static NameIdentifier ofModelVersion(
      String metalake, String catalog, String schema, String model, int version) {
    return NameIdentifier.of(metalake, catalog, schema, model, String.valueOf(version));
  }

  /**
   * Create the model version {@link NameIdentifier} with the given metalake, catalog, schema, model
   * and alias.
   *
   * @param metalake The metalake name
   * @param catalog The catalog name
   * @param schema The schema name
   * @param model The model name
   * @param alias The model version alias
   * @return The created model version {@link NameIdentifier}
   */
  public static NameIdentifier ofModelVersion(
      String metalake, String catalog, String schema, String model, String alias) {
    return NameIdentifier.of(metalake, catalog, schema, model, alias);
  }

  /**
   * Create the model version {@link NameIdentifier} with the given model identifier and version.
   *
   * @param modelIdent The model identifier
   * @param version The model version
   * @return The created model version {@link NameIdentifier}
   */
  public static NameIdentifier toModelVersionIdentifier(NameIdentifier modelIdent, int version) {
    return ofModelVersion(
        modelIdent.namespace().level(0),
        modelIdent.namespace().level(1),
        modelIdent.namespace().level(2),
        modelIdent.name(),
        version);
  }

  /**
   * Create the model version {@link NameIdentifier} with the given model identifier and alias.
   *
   * @param modelIdent The model identifier
   * @param alias The model version alias
   * @return The created model version {@link NameIdentifier}
   */
  public static NameIdentifier toModelVersionIdentifier(NameIdentifier modelIdent, String alias) {
    return ofModelVersion(
        modelIdent.namespace().level(0),
        modelIdent.namespace().level(1),
        modelIdent.namespace().level(2),
        modelIdent.name(),
        alias);
  }

  /**
   * Create the job template {@link NameIdentifier} with the given metalake and job template name.
   *
   * @param metalake The metalake name
   * @param jobTemplateName The job template name
   * @return The created job template {@link NameIdentifier}
   */
  public static NameIdentifier ofJobTemplate(String metalake, String jobTemplateName) {
    return NameIdentifier.of(NamespaceUtil.ofJobTemplate(metalake), jobTemplateName);
  }

  /**
   * Create the domain {@link NameIdentifier} with the given metalake and domain name.
   *
   * @param metalake The metalake name
   * @param domainName The domain name
   * @return The created domain {@link NameIdentifier}
   */
  public static NameIdentifier ofDomain(String metalake, String domainName) {
    return NameIdentifier.of(NamespaceUtil.ofDomain(metalake), domainName);
  }

  /**
   * Returns the identifier of a glossary term, treating its full name as a single name component.
   *
   * @param metalake the metalake name
   * @param termName the term name
   * @return the term identifier
   */
  public static NameIdentifier ofGlossaryTerm(String metalake, String termName) {
    return NameIdentifier.of(NamespaceUtil.ofGlossaryTerm(metalake), termName);
  }

  /**
   * Create the job {@link NameIdentifier} with the given metalake and job name.
   *
   * @param metalake The metalake name
   * @param jobName The job name
   * @return The created job {@link NameIdentifier}
   */
  public static NameIdentifier ofJob(String metalake, String jobName) {
    return NameIdentifier.of(NamespaceUtil.ofJob(metalake), jobName);
  }

  /**
   * Try to get the catalog {@link NameIdentifier} from the given {@link NameIdentifier}.
   *
   * @param ident The {@link NameIdentifier} to check.
   * @return The catalog {@link NameIdentifier}
   * @throws IllegalNameIdentifierException If the given {@link NameIdentifier} does not include
   *     catalog name
   */
  public static NameIdentifier getCatalogIdentifier(NameIdentifier ident)
      throws IllegalNameIdentifierException {
    NameIdentifier.check(
        ident.name() != null && !ident.name().isEmpty(),
        "The name variable in the NameIdentifier must have value.");
    Namespace.check(
        ident.namespace() != null && !ident.namespace().isEmpty(),
        "Catalog namespace must be non-null and have 1 level, the input namespace is %s",
        ident.namespace());

    List<String> allElems =
        Stream.concat(Arrays.stream(ident.namespace().levels()), Stream.of(ident.name()))
            .collect(Collectors.toList());
    if (allElems.size() < 2) {
      throw new IllegalNameIdentifierException(
          "Cannot create a catalog NameIdentifier less than two elements.");
    }
    return NameIdentifier.of(allElems.get(0), allElems.get(1));
  }

  /**
   * Try to get the schema {@link NameIdentifier} from the given {@link NameIdentifier}.
   *
   * @param ident The {@link NameIdentifier} to check.
   * @return The schema {@link NameIdentifier}
   * @throws IllegalNameIdentifierException If the given {@link NameIdentifier} does not include
   *     schema name
   */
  public static NameIdentifier getSchemaIdentifier(NameIdentifier ident)
      throws IllegalNameIdentifierException {
    NameIdentifier.check(
        ident.name() != null && !ident.name().isEmpty(),
        "The name variable in the NameIdentifier must have value.");
    Namespace.check(
        ident.namespace() != null && !ident.namespace().isEmpty() && ident.namespace().length() > 1,
        "Schema namespace must be non-null and at least 1 level, the input namespace is %s",
        ident.namespace());

    List<String> allElems =
        Stream.concat(Arrays.stream(ident.namespace().levels()), Stream.of(ident.name()))
            .collect(Collectors.toList());
    if (allElems.size() < 3) {
      throw new IllegalNameIdentifierException(
          "Cannot create a schema NameIdentifier less than three elements.");
    }
    return NameIdentifier.of(allElems.get(0), allElems.get(1), allElems.get(2));
  }

  /**
   * Try to get the table {@link NameIdentifier} from the given {@link NameIdentifier}.
   *
   * @param ident The {@link NameIdentifier} to check.
   * @return The table {@link NameIdentifier}
   * @throws IllegalNameIdentifierException If the given {@link NameIdentifier} does not include
   *     table name
   */
  public static NameIdentifier getTableIdentifier(NameIdentifier ident)
      throws IllegalNameIdentifierException {
    NameIdentifier.check(
        ident.name() != null && !ident.name().isEmpty(),
        "The name variable in the NameIdentifier must have value.");
    Namespace.check(
        ident.namespace() != null && !ident.namespace().isEmpty() && ident.namespace().length() > 2,
        "Table namespace must be non-null and at least 2 level, the input namespace is %s",
        ident.namespace());

    List<String> allElems =
        Stream.concat(Arrays.stream(ident.namespace().levels()), Stream.of(ident.name()))
            .collect(Collectors.toList());
    if (allElems.size() < 4) {
      throw new IllegalNameIdentifierException(
          "Cannot create a table NameIdentifier less than four elements.");
    }
    return NameIdentifier.of(allElems.get(0), allElems.get(1), allElems.get(2), allElems.get(3));
  }

  /**
   * Check the given {@link NameIdentifier} is a metalake identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The metalake {@link NameIdentifier} to check.
   */
  public static void checkMetalake(NameIdentifier ident) {
    // We don't have to check the name field of NameIdentifier, it's already checked when
    // creating NameIdentifier object.
    NameIdentifier.check(ident != null, "Metalake identifier must not be null");
    NamespaceUtil.checkMetalake(ident.namespace());
  }

  public static void checkTag(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Tag identifier must not be null");
    Namespace namespace = ident.namespace();
    Namespace.check(
        namespace != null && !namespace.isEmpty() && namespace.length() == 3,
        "Tag namespace must be 3 level, the input namespace is %s",
        namespace);
  }

  public static void checkPolicy(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Policy identifier must not be null");
    Namespace namespace = ident.namespace();
    Namespace.check(
        namespace != null && !namespace.isEmpty() && namespace.length() == 3,
        "Policy namespace must be 3 level, the input namespace is %s",
        namespace);
  }

  /**
   * Check the given {@link NameIdentifier} is a catalog identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The catalog {@link NameIdentifier} to check.
   */
  public static void checkCatalog(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Catalog identifier must not be null");
    NamespaceUtil.checkCatalog(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a schema identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The schema {@link NameIdentifier} to check.
   */
  public static void checkSchema(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Schema identifier must not be null");
    NamespaceUtil.checkSchema(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a table identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The table {@link NameIdentifier} to check.
   */
  public static void checkTable(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Table identifier must not be null");
    NamespaceUtil.checkTable(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a view identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The view {@link NameIdentifier} to check.
   */
  public static void checkView(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "View identifier must not be null");
    NamespaceUtil.checkView(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a semantic model identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The semantic model {@link NameIdentifier} to check.
   */
  public static void checkSemanticModel(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Semantic model identifier must not be null");
    NamespaceUtil.checkSemanticModel(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a column identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The column {@link NameIdentifier} to check.
   */
  public static void checkColumn(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Column identifier must not be null");
    NamespaceUtil.checkColumn(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a fileset identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The fileset {@link NameIdentifier} to check.
   */
  public static void checkFileset(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Fileset identifier must not be null");
    NamespaceUtil.checkFileset(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a topic identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The topic {@link NameIdentifier} to check.
   */
  public static void checkTopic(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Topic identifier must not be null");
    NamespaceUtil.checkTopic(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a model identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The model {@link NameIdentifier} to check.
   */
  public static void checkModel(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Model identifier must not be null");
    NamespaceUtil.checkModel(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a model version identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The model version {@link NameIdentifier} to check.
   */
  public static void checkModelVersion(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Model version identifier must not be null");
    NamespaceUtil.checkModelVersion(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a function identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The function {@link NameIdentifier} to check.
   */
  public static void checkFunction(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Function identifier must not be null");
    NamespaceUtil.checkFunction(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a job identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The job {@link NameIdentifier} to check.
   */
  public static void checkJob(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Job identifier must not be null");
    NamespaceUtil.checkJob(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a job template identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The job template {@link NameIdentifier} to check.
   */
  public static void checkJobTemplate(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Job template identifier must not be null");
    NamespaceUtil.checkJobTemplate(ident.namespace());
  }

  /**
   * Check the given {@link NameIdentifier} is a domain identifier. Throw an {@link
   * IllegalNameIdentifierException} if it's not.
   *
   * @param ident The domain {@link NameIdentifier} to check.
   */
  public static void checkDomain(NameIdentifier ident) {
    NameIdentifier.check(ident != null, "Domain identifier must not be null");
    NamespaceUtil.checkDomain(ident.namespace());
  }

  /**
   * Creates the identifier of a metalake-wide ontology.
   *
   * @param metalake The metalake name.
   * @param ontology The ontology name.
   * @return The ontology identifier.
   */
  public static NameIdentifier ofOntology(String metalake, String ontology) {
    return NameIdentifier.of(NamespaceUtil.ofOntology(metalake), ontology);
  }

  /**
   * Check whether the metadata object name can be represented in a qualified metadata object name.
   *
   * @param ident The metadata object identifier to check
   * @param entityType The metadata object entity type
   * @throws IllegalNameIdentifierException If the name contains a reserved qualified-name separator
   */
  public static void checkMetadataObjectName(NameIdentifier ident, Entity.EntityType entityType) {
    Preconditions.checkArgument(
        ident != null && entityType != null, "The identifier and entity type must not be null");

    if (entityType == Entity.EntityType.TOPIC && ident.name().contains(".")) {
      checkTopic(ident);
      if (DOTTED_TOPIC_NAME.matcher(ident.name()).matches()
          && !ident.name().equals(".")
          && !ident.name().equals("..")) {
        return;
      }
    }
    if (entityType != GLOSSARY_TERM && ident.name().contains(".")) {
      throw new IllegalNameIdentifierException(
          "The %s name '%s' is unsupported because '.' is reserved as the qualified-name "
              + "separator.",
          entityType, ident.name());
    }
  }

  /**
   * Convert the given {@link NameIdentifier} and {@link Entity.EntityType} to {@link
   * MetadataObject}.
   *
   * <p>Glossary term names may contain dots. Use {@link #toMetadataObjectForRead} when addressing
   * an existing tag or policy with a legacy dotted name.
   *
   * @param ident The identifier
   * @param entityType The entity type
   * @return The converted {@link MetadataObject}
   */
  public static MetadataObject toMetadataObject(
      NameIdentifier ident, Entity.EntityType entityType) {
    Preconditions.checkArgument(
        ident != null && entityType != null, "The identifier and entity type must not be null");
    checkMetadataObjectName(ident, entityType);

    Joiner dot = Joiner.on(".");

    switch (entityType) {
      case METALAKE:
        checkMetalake(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.METALAKE);

      case CATALOG:
        checkCatalog(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.CATALOG);

      case SCHEMA:
        checkSchema(ident);
        String schemaParent = ident.namespace().level(1);
        return MetadataObjects.of(schemaParent, ident.name(), MetadataObject.Type.SCHEMA);

      case TABLE:
        checkTable(ident);
        String tableParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(tableParent, ident.name(), MetadataObject.Type.TABLE);

      case VIEW:
        checkView(ident);
        String viewParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(viewParent, ident.name(), MetadataObject.Type.VIEW);

      case SEMANTIC_MODEL:
        checkSemanticModel(ident);
        String semanticModelParent =
            dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(
            semanticModelParent, ident.name(), MetadataObject.Type.SEMANTIC_MODEL);

      case COLUMN:
        checkColumn(ident);
        Namespace columnNs = ident.namespace();
        String columnParent = dot.join(columnNs.level(1), columnNs.level(2), columnNs.level(3));
        return MetadataObjects.of(columnParent, ident.name(), MetadataObject.Type.COLUMN);

      case FILESET:
        checkFileset(ident);
        String filesetParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(filesetParent, ident.name(), MetadataObject.Type.FILESET);

      case TOPIC:
        checkTopic(ident);
        String topicParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(topicParent, ident.name(), MetadataObject.Type.TOPIC);

      case MODEL:
        checkModel(ident);
        String modelParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(modelParent, ident.name(), MetadataObject.Type.MODEL);

      case FUNCTION:
        checkFunction(ident);
        String functionParent = dot.join(ident.namespace().level(1), ident.namespace().level(2));
        return MetadataObjects.of(functionParent, ident.name(), MetadataObject.Type.FUNCTION);

      case ROLE:
        AuthorizationUtils.checkRole(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.ROLE);
      case GLOSSARY_TERM:
        Preconditions.checkArgument(
            ident.namespace().length() == 3
                && ident
                    .namespace()
                    .equals(NamespaceUtil.ofGlossaryTerm(ident.namespace().level(0))),
            "Invalid glossary namespace");
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.GLOSSARY_TERM);
      case TAG:
        checkTag(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.TAG);

      case POLICY:
        checkPolicy(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.POLICY);

      case JOB:
        checkJob(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.JOB);

      case JOB_TEMPLATE:
        checkJobTemplate(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.JOB_TEMPLATE);

      case ONTOLOGY:
        NameIdentifier.check(
            ident.namespace().equals(NamespaceUtil.ofOntology(getMetalake(ident))),
            "Invalid ontology namespace: %s",
            ident.namespace());
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.ONTOLOGY);

      case KNOWLEDGE_BASE_ARTICLE:
        Namespace.check(
            ident.namespace().length() == 1,
            "Article identifier must contain a metalake and article name: %s",
            ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);

      case DOMAIN:
        checkDomain(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.DOMAIN);

      default:
        throw new IllegalArgumentException(
            "Entity type " + entityType + " is not supported to convert to MetadataObject");
    }
  }

  /**
   * Converts an existing identifier for reads, authorization, and cleanup.
   *
   * <p>Only tag and policy names accept legacy dots: these are single-level metadata objects with
   * no parent scope. Namespace checks still apply, and all other types use strict conversion. New
   * names and rename targets must use {@link #toMetadataObject} instead.
   *
   * @param ident the existing metadata object's identifier
   * @param entityType the entity type
   * @return the converted metadata object
   * @throws IllegalArgumentException if the identifier or type is invalid
   */
  public static MetadataObject toMetadataObjectForRead(
      NameIdentifier ident, Entity.EntityType entityType) {
    Preconditions.checkArgument(
        ident != null && entityType != null, "The identifier and entity type must not be null");
    switch (entityType) {
      case TAG:
        checkTag(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.TAG);
      case POLICY:
        checkPolicy(ident);
        return MetadataObjects.of(null, ident.name(), MetadataObject.Type.POLICY);
      default:
        return toMetadataObject(ident, entityType);
    }
  }

  /**
   * Get the metalake name of the given {@link NameIdentifier}.
   *
   * @param identifier The name identifier of the entity
   * @return metalake name
   */
  public static String getMetalake(NameIdentifier identifier) {
    if (identifier.hasNamespace()) {
      return identifier.namespace().level(0);
    } else {
      return identifier.name();
    }
  }

  /**
   * Create the group {@link NameIdentifier} with the given metalake and group name.
   *
   * @param metalake The metalake name
   * @param groupName The group name
   * @return the created group {@link NameIdentifier}
   */
  public static NameIdentifier ofGroup(String metalake, String groupName) {
    return NameIdentifier.of(NamespaceUtil.ofGroup(metalake), groupName);
  }

  /**
   * Create a statistic {@link NameIdentifier} from the given identifier and name. The statistic
   * belongs to the given identifier. For example, if the identifier is a table identifier, the
   * statistic will be created for that table.
   *
   * @param entityIdent The identifier to use.
   * @param name The name of the statistic
   * @return The created statistic of {@link NameIdentifier}
   */
  public static NameIdentifier ofStatistic(NameIdentifier entityIdent, String name) {
    return NameIdentifier.of(Namespace.fromString(entityIdent.toString()), name);
  }

  /**
   * Try to get the model {@link NameIdentifier} from the given {@link NameIdentifier}.
   *
   * @param ident The {@link NameIdentifier} to check.
   * @return The model {@link NameIdentifier}
   * @throws IllegalNameIdentifierException If the given {@link NameIdentifier} does not include
   *     model name
   */
  public static NameIdentifier getModelIdentifier(NameIdentifier ident) {
    NameIdentifier.check(
        ident.name() != null && !ident.name().isEmpty(),
        "The name variable in the NameIdentifier must have value.");
    Namespace.check(
        ident.namespace() != null
            && !ident.namespace().isEmpty()
            && ident.namespace().length() >= 4,
        "ModelVersion namespace must be non-null and at least 4 level, the input namespace is %s",
        ident.namespace());

    List<String> allElems =
        Stream.concat(Arrays.stream(ident.namespace().levels()), Stream.of(ident.name()))
            .collect(Collectors.toList());
    if (allElems.size() < 4) {
      throw new IllegalNameIdentifierException(
          "Cannot create a model NameIdentifier less than four elements.");
    }
    return NameIdentifier.of(allElems.get(0), allElems.get(1), allElems.get(2), allElems.get(3));
  }

  public static NameIdentifier parentNameIdentifier(
      NameIdentifier nameIdentifier, Entity.EntityType type) {

    if (SUPPORT_VIRTUAL_NAMESPACE_TYPES.contains(type)) {
      return NameIdentifier.of(NameIdentifierUtil.getMetalake(nameIdentifier));

    } else if (nameIdentifier.hasNamespace()) {
      return NameIdentifier.of(nameIdentifier.namespace().levels());

    } else {
      throw new IllegalArgumentException("The entity has no parent name identifier");
    }
  }

  /**
   * Build a NameIdentifier for the given entity type and name, using the provided entity context.
   * This method constructs the identifier hierarchically using the parent entity type
   * relationships.
   *
   * <p>Examples:
   *
   * <pre>
   * 1. Build a TABLE identifier:
   *    Input:
   *      type = Entity.EntityType.TABLE
   *      name = "users"
   *      entities = {
   *        METALAKE -> "my_metalake",
   *        CATALOG -> "my_catalog",
   *        SCHEMA -> "my_schema"
   *      }
   *    Result: NameIdentifier.of("my_metalake", "my_catalog", "my_schema", "users")
   *
   * 2. Build a SCHEMA identifier:
   *    Input:
   *      type = Entity.EntityType.SCHEMA
   *      name = "my_schema"
   *      entities = {
   *        METALAKE -> "my_metalake",
   *        CATALOG -> "my_catalog"
   *      }
   *    Result: NameIdentifier.of("my_metalake", "my_catalog", "my_schema")
   *
   * 3. Build a USER identifier (virtual namespace type):
   *    Input:
   *      type = Entity.EntityType.USER
   *      name = "john_doe"
   *      entities = {
   *        METALAKE -> "my_metalake"
   *      }
   *    Result: NameIdentifier.of(NamespaceUtil.ofUser("my_metalake"), "john_doe")
   *            which creates a NameIdentifier with namespace ["my_metalake", "system", "user"]
   *            and name "john_doe"
   *
   * 4. Build a COLUMN identifier:
   *    Input:
   *      type = Entity.EntityType.COLUMN
   *      name = "id"
   *      entities = {
   *        METALAKE -> "my_metalake",
   *        CATALOG -> "my_catalog",
   *        SCHEMA -> "my_schema",
   *        TABLE -> "users"
   *      }
   *    Result: NameIdentifier.of("my_metalake", "my_catalog", "my_schema", "users", "id")
   * </pre>
   *
   * @param type The entity type
   * @param name The entity name
   * @param entities Map containing the metalake, catalog, schema names and other parent entities
   * @return The created NameIdentifier
   * @throws IllegalArgumentException if the entity type is not supported or required parent
   *     entities are missing
   */
  public static NameIdentifier buildNameIdentifier(
      Entity.EntityType type, String name, Map<Entity.EntityType, String> entities) {
    String metalake = entities.get(Entity.EntityType.METALAKE);

    // Handle metalake as the root
    if (type == Entity.EntityType.METALAKE) {
      return ofMetalake(metalake);
    }

    // Handle virtual namespace types early to avoid unnecessary work
    if (SUPPORT_VIRTUAL_NAMESPACE_TYPES.contains(type)) {
      Namespace namespace = createVirtualNamespace(type, metalake);
      return NameIdentifier.of(namespace, name);
    }

    // Build the full name path by traversing the hierarchy from child to root
    // Using LinkedList for efficient prepend operations
    LinkedList<String> levels = new LinkedList<>();
    levels.add(name);

    Entity.EntityType currentType = type;
    while (currentType != Entity.EntityType.METALAKE) {
      Entity.EntityType parentType = parentEntityType(currentType);
      String parentName = entities.get(parentType);

      if (parentType == Entity.EntityType.METALAKE) {
        levels.addFirst(metalake);
        break;
      } else if (parentName == null) {
        throw new IllegalArgumentException(
            "Cannot build NameIdentifier for type "
                + type
                + ": missing parent entity of type "
                + parentType);
      }

      levels.addFirst(parentName);
      currentType = parentType;
    }

    // Create NameIdentifier from the full path
    return NameIdentifier.of(levels.toArray(new String[0]));
  }

  /**
   * Build a map of NameIdentifiers from entity data.
   *
   * @param entities Map containing entity types and their names (e.g., METALAKE, CATALOG, SCHEMA,
   *     etc.)
   * @return Map of entity types to their NameIdentifiers
   */
  public static Map<Entity.EntityType, NameIdentifier> buildNameIdentifierMap(
      Map<Entity.EntityType, String> entities) {
    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap = Maps.newHashMap();

    entities.forEach(
        (type, name) -> {
          NameIdentifier identifier = buildNameIdentifier(type, name, entities);
          nameIdentifierMap.put(type, identifier);
        });

    return nameIdentifierMap;
  }

  public static Entity.EntityType parentEntityType(Entity.EntityType type) {
    switch (type) {
      case COLUMN:
        return Entity.EntityType.TABLE;
      case MODEL_VERSION:
        return Entity.EntityType.MODEL;

      case TABLE:
      case VIEW:
      case SEMANTIC_MODEL:
      case FILESET:
      case MODEL:
      case TOPIC:
      case FUNCTION:
        return Entity.EntityType.SCHEMA;

      case SCHEMA:
        return Entity.EntityType.CATALOG;

      case CATALOG:
      case USER:
      case GROUP:
      case ROLE:
      case TAG:
      case POLICY:
      case JOB:
      case JOB_TEMPLATE:
      case GLOSSARY_TERM:
      case KNOWLEDGE_BASE_ARTICLE:
      case DOMAIN:
      case ONTOLOGY:
        return Entity.EntityType.METALAKE;

      case METALAKE:
      default:
        throw new IllegalArgumentException("Metalake has no parent entity type");
    }
  }

  /**
   * Extract the parent metadata from NameIdentifier. For example, when given a Table
   * NameIdentifier, it returns a map containing the Table itself along with its parent Schema and
   * Catalog.
   *
   * @param metalake metalake
   * @param entityType metadata type
   * @param nameIdentifier metadata name
   * @return A map containing the metadata object and all its parent objects, keyed by their types
   */
  public static Map<Entity.EntityType, NameIdentifier> splitNameIdentifier(
      String metalake, Entity.EntityType entityType, NameIdentifier nameIdentifier) {
    Map<Entity.EntityType, NameIdentifier> nameIdentifierMap = new HashMap<>();
    nameIdentifierMap.put(Entity.EntityType.METALAKE, ofMetalake(metalake));
    while (entityType != Entity.EntityType.METALAKE) {
      nameIdentifierMap.put(entityType, nameIdentifier);
      entityType = parentEntityType(entityType);
      nameIdentifier = parentNameIdentifier(nameIdentifier, entityType);
    }
    return nameIdentifierMap;
  }

  private static Namespace createVirtualNamespace(Entity.EntityType type, String metalake) {
    switch (type) {
      case USER:
        return NamespaceUtil.ofUser(metalake);
      case GROUP:
        return NamespaceUtil.ofGroup(metalake);
      case ROLE:
        return NamespaceUtil.ofRole(metalake);
      case TAG:
        return NamespaceUtil.ofTag(metalake);
      case POLICY:
        return NamespaceUtil.ofPolicy(metalake);
      case JOB:
        return NamespaceUtil.ofJob(metalake);
      case JOB_TEMPLATE:
        return NamespaceUtil.ofJobTemplate(metalake);
      case GLOSSARY_TERM:
        return NamespaceUtil.ofGlossaryTerm(metalake);
      case DOMAIN:
        return NamespaceUtil.ofDomain(metalake);
      case ONTOLOGY:
        return NamespaceUtil.ofOntology(metalake);
      default:
        throw new IllegalArgumentException("Unsupported virtual namespace type: " + type);
    }
  }
}
