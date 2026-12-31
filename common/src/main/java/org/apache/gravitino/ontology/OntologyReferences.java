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
package org.apache.gravitino.ontology;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableSet;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import org.apache.gravitino.exceptions.IllegalOntologyException;
import org.apache.gravitino.exceptions.IllegalOntologyMappingException;

/** Indexes a structurally validated ontology and checks its structured references. */
public final class OntologyReferences {

  private static final Set<String> BUILT_INS =
      ImmutableSet.of(
          "Any", "Boolean", "Date", "DateTime", "Decimal", "Float", "Integer", "String");
  // Match the schemes recognized without // or a second colon by Ossie 3719487.
  private static final Set<String> URI_SCHEMES =
      ImmutableSet.of(
          "http", "https", "urn", "mailto", "tel", "file", "ftp", "data", "did", "doi", "geo",
          "ldap", "news", "sms", "tag");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final Map<String, Concept> concepts = new LinkedHashMap<>();

  private OntologyReferences(OntologyDefinition definition, boolean strict) {
    JsonNode root = MAPPER.valueToTree(definition.fields());
    visit(
        root.path("ontology"),
        "$.ontology",
        (node, path) -> {
          String name = node.path("concept").asText();
          if (BUILT_INS.contains(name)
              || concepts.putIfAbsent(name, new Concept(node, path)) != null) {
            throw new IllegalOntologyException(
                "%s.concept: duplicate or built-in concept '%s'", path, name);
          }
        });
    JsonNode prefixes = root.path("prefixes");
    concepts.values().forEach(concept -> validateDeclaration(concept, prefixes, strict));
    validateInheritance();
    concepts.forEach(
        (name, concept) ->
            visit(
                concept.node.path("identifyBy"),
                concept.path + ".identifyBy",
                (item, path) -> {
                  String identifier = item.asText();
                  JsonNode relationship = findRelationshipByDeclaredName(name, identifier);
                  if (relationship == null) {
                    throw new IllegalOntologyException(
                        "%s: unknown identifying relationship '%s'", path, identifier);
                  }
                  if (relationship.path("roles").size() != 1) {
                    throw new IllegalOntologyException(
                        "%s: identifying relationship '%s' must be binary", path, identifier);
                  }
                  concept.identifiers.add(relationship);
                }));
  }

  /**
   * Validates ontology names, inheritance, and relationship references and builds an index.
   *
   * @param definition The ontology definition after structural validation.
   * @return The index for validating one or more mappings.
   */
  public static OntologyReferences of(OntologyDefinition definition) {
    return new OntologyReferences(definition, true);
  }

  /**
   * Validates a replacement mapping against the stored ontology. An older ontology may have
   * declarations that fail newer checks. Allow its mappings to be repaired before the ontology.
   *
   * @param stored The ontology currently referenced by the mapping.
   * @param replacement The structurally validated replacement mapping.
   */
  public static void validateMappingReplacement(
      OntologyDefinition stored, OntologyMappingDefinition replacement) {
    new OntologyReferences(stored, false).validateMapping(replacement);
  }

  /**
   * Validates the structured concept and relationship references in a mapping.
   *
   * @param definition The mapping definition after structural validation.
   */
  public void validateMapping(OntologyMappingDefinition definition) {
    JsonNode root = MAPPER.valueToTree(definition.fields());
    visit(
        root.path("conceptMappings"),
        "$.conceptMappings",
        (node, path) -> {
          String concept = node.path("concept").asText();
          requireMappingConcept(concept, path + ".concept");
          visit(
              node.path("objectMappings"),
              path + ".objectMappings",
              (object, objectPath) -> checkObjectMapping(object, concept, objectPath));
          visit(
              node.path("linkMappings"),
              path + ".linkMappings",
              (link, linkPath) -> checkLinkMapping(link, concept, linkPath, 1, null));
        });
  }

  private void validateDeclaration(Concept concept, JsonNode prefixes, boolean strict) {
    if (strict) {
      checkIri(concept.node, prefixes, concept.path);
    }
    String conceptName = concept.node.path("concept").asText();
    boolean valueType = isValueType(conceptName);
    if (strict && valueType && concept.node.path("extends").isEmpty()) {
      throw new IllegalOntologyException(
          "%s.extends: value type '%s' must extend a value type", concept.path, conceptName);
    }
    visit(
        concept.node.path("extends"),
        concept.path + ".extends",
        (item, path) -> {
          String parent = item.asText();
          requireOntologyConcept(parent, path);
          if (strict && isValueType(parent) != valueType) {
            throw new IllegalOntologyException(
                "%s: '%s' and its parent '%s' must both be entity types or both be value types",
                path, conceptName, parent);
          }
          concept.parents.add(parent);
        });
    visit(
        concept.node.path("relationships"),
        concept.path + ".relationships",
        (node, path) -> {
          if (strict) {
            checkIri(node, prefixes, path);
          }
          String name = node.path("name").asText();
          if (concept.relationships.putIfAbsent(name, node) != null) {
            throw new IllegalOntologyException("%s.name: duplicate relationship '%s'", path, name);
          }
          if (node.path("verbalizes").isEmpty()) {
            throw new IllegalOntologyException(
                "%s.verbalizes: at least one verbalization is required", path);
          }
          Set<String> roleNames = new HashSet<>();
          roleNames.add(conceptName);
          visit(
              node.path("roles"),
              path + ".roles",
              (role, rolePath) -> {
                String roleConcept = role.path("concept").asText();
                requireOntologyConcept(roleConcept, rolePath + ".concept");
                String roleName = role.path("name").asText(roleConcept);
                if (!roleNames.add(roleName)) {
                  throw new IllegalOntologyException(
                      "%s: duplicate role name '%s'", rolePath, roleName);
                }
              });
        });
  }

  private static void checkIri(JsonNode node, JsonNode prefixes, String path) {
    String iri = node.path("iri").asText();
    int colon = iri.indexOf(':');
    if (colon <= 0 || iri.startsWith("//", colon + 1) || iri.indexOf(':', colon + 1) >= 0) {
      return;
    }
    String prefix = iri.substring(0, colon);
    if (!prefixes.has(prefix) && !URI_SCHEMES.contains(prefix.toLowerCase(Locale.ROOT))) {
      throw new IllegalOntologyException("%s.iri: undeclared prefix '%s'", path, prefix);
    }
  }

  private void validateInheritance() {
    // Removing root concepts and their edges leaves exactly the cycles and their dependents.
    Map<String, List<String>> children = new HashMap<>();
    Map<String, Integer> remainingParents = new LinkedHashMap<>();
    Deque<String> roots = new ArrayDeque<>(BUILT_INS);
    concepts.forEach(
        (name, concept) -> {
          remainingParents.put(name, concept.parents.size());
          if (concept.parents.isEmpty()) {
            roots.addLast(name);
          }
          concept.parents.forEach(
              parent -> children.computeIfAbsent(parent, ignored -> new ArrayList<>()).add(name));
        });
    while (!roots.isEmpty()) {
      String resolved = roots.removeFirst();
      remainingParents.remove(resolved);
      if (!children.containsKey(resolved)) {
        continue;
      }
      for (String child : children.get(resolved)) {
        if (remainingParents.computeIfPresent(child, (name, pending) -> pending - 1) == 0) {
          roots.addLast(child);
        }
      }
    }
    if (!remainingParents.isEmpty()) {
      String remaining = remainingParents.keySet().iterator().next();
      throw new IllegalOntologyException(
          "%s.extends: inheritance cycle involving or inherited by '%s'",
          concepts.get(remaining).path, remaining);
    }
  }

  @Nullable
  private JsonNode findRelationshipByDeclaredName(String concept, String name) {
    String declaringConcept = findDeclaringConcept(concept, name);
    return declaringConcept == null ? null : concepts.get(declaringConcept).relationships.get(name);
  }

  @Nullable
  private String findDeclaringConcept(String concept, String name) {
    for (String ancestor : lineage(concept)) {
      Concept declaration = concepts.get(ancestor);
      if (declaration != null && declaration.relationships.containsKey(name)) {
        return ancestor;
      }
    }
    return null;
  }

  private String qualifiedRelationshipHint(String concept, String dottedName) {
    String declaringConcept = findDeclaringConcept(concept, dottedName);
    return declaringConcept == null
        ? ""
        : String.format("; use '%s.%s' to reference it", declaringConcept, dottedName);
  }

  private List<String> lineage(String name) {
    List<String> ordered = new ArrayList<>();
    Set<String> visited = new HashSet<>();
    Deque<String> pending = new ArrayDeque<>();
    pending.push(name);
    while (!pending.isEmpty()) {
      String current = pending.pop();
      if (!visited.add(current)) {
        continue;
      }
      ordered.add(current);
      Concept declaration = concepts.get(current);
      if (declaration != null) {
        for (int i = declaration.parents.size() - 1; i >= 0; i--) {
          pending.push(declaration.parents.get(i));
        }
      }
    }
    return ordered;
  }

  private void checkObjectMapping(JsonNode node, @Nullable String concept, String path) {
    String target = concept;
    if (node.has("concept")) {
      target = node.path("concept").asText();
      requireMappingConcept(target, path + ".concept");
    }
    checkObjectReference(node, target, path);
  }

  private void checkObjectReference(JsonNode node, @Nullable String concept, String path) {
    JsonNode referents = node.path("referentMappings");
    if (node.has("expression")
        && referents.isEmpty()
        && concept != null
        && !canMapByExpression(concept)) {
      throw new IllegalOntologyMappingException(
          "%s.expression: an expression-only mapping for '%s' requires exactly one identifying relationship to a value type",
          path, concept);
    }
    checkReferents(referents, concept, path + ".referentMappings");
  }

  private boolean canMapByExpression(String name) {
    if (isValueType(name)) {
      return true;
    }
    // The first identifier in extends order wins. Its roles were resolved on the declaring concept.
    for (String ancestor : lineage(name)) {
      Concept declaring = concepts.get(ancestor);
      if (declaring != null && !declaring.identifiers.isEmpty()) {
        return declaring.identifiers.size() == 1
            && isValueType(lastRole(declaring.identifiers.iterator().next()));
      }
    }
    return false;
  }

  private boolean isValueType(@Nullable String name) {
    if (BUILT_INS.contains(name)) {
      // Any is Ossie's only built-in entity type.
      return !"Any".equals(name);
    }
    Concept concept = concepts.get(name);
    return concept != null && "ValueType".equals(concept.node.path("type").asText());
  }

  private void checkReferents(JsonNode nodes, @Nullable String concept, String path) {
    visit(
        nodes,
        path,
        (node, here) -> {
          String name = node.path("relationship").asText();
          JsonNode relationship = requireRelationship(concept, name, here + ".relationship");
          if (!concepts.get(concept).identifiers.contains(relationship)) {
            throw new IllegalOntologyMappingException(
                "%s.relationship: '%s' is not an identifying relationship of '%s'",
                here, name, concept);
          }
          checkObjectReference(node, lastRole(relationship), here);
        });
  }

  private void checkLinkMapping(
      JsonNode node, String concept, String path, int depth, @Nullable JsonNode parentRoles) {
    JsonNode relationship = null;
    if (node.has("relationship")) {
      String name = node.path("relationship").asText();
      relationship = requireRelationship(concept, name, path + ".relationship");
      int arity = 1 + relationship.path("roles").size();
      if (arity != depth) {
        throw new IllegalOntologyMappingException(
            "%s.relationship: '%s' has arity %s but is mapped at depth %s",
            path, name, arity, depth);
      }
      // The first role is always the concept of this link tree.
      for (int i = 0; parentRoles != null && i < parentRoles.size(); i++) {
        String parent = parentRoles.get(i).path("concept").asText();
        String child = relationship.path("roles").get(i).path("concept").asText();
        if (!related(parent, child)) {
          throw new IllegalOntologyMappingException(
              "%s.relationship: '%s' expects '%s' at position %s of the parent tuple, found '%s'",
              path, name, child, i + 2, parent);
        }
      }
    }
    JsonNode object = node.path("objectMapping");
    String expected = depth == 1 ? concept : lastRole(relationship);
    if (expected != null && object.has("concept")) {
      String actual = object.path("concept").asText();
      if (hasConcept(actual) && !related(actual, expected)) {
        throw new IllegalOntologyMappingException(
            "%s.objectMapping.concept: '%s' cannot play role '%s'", path, actual, expected);
      }
    }
    checkObjectMapping(object, expected, path + ".objectMapping");
    // An unnamed intermediate link must not discard the last declared tuple.
    JsonNode prefix = relationship == null ? parentRoles : relationship.path("roles");
    visit(
        node.path("children"),
        path + ".children",
        (child, childPath) -> checkLinkMapping(child, concept, childPath, depth + 1, prefix));
  }

  private boolean related(String left, String right) {
    if (left.equals(right)) {
      return true;
    }
    if ("Any".equals(left) || "Any".equals(right)) {
      return !isValueType(left) && !isValueType(right);
    }
    return lineage(left).contains(right) || lineage(right).contains(left);
  }

  private JsonNode requireRelationship(@Nullable String concept, String name, String path) {
    if (concept == null) {
      throw new IllegalOntologyMappingException(
          "%s: no concept to resolve relationship '%s' on", path, name);
    }
    if (name.contains(".")) {
      int separator = name.indexOf('.');
      String qualifier = name.substring(0, separator);
      String shortName = name.substring(separator + 1);
      String suggestion = qualifiedRelationshipHint(concept, name);
      if (!hasConcept(qualifier)) {
        throw new IllegalOntologyMappingException(
            "%s: concept '%s' in qualified relationship '%s' is not declared%s",
            path, qualifier, name, suggestion);
      }
      if (!lineage(concept).contains(qualifier)) {
        throw new IllegalOntologyMappingException(
            "%s: concept '%s' in qualified relationship '%s' is neither '%s' nor one of its"
                + " supertypes%s",
            path, qualifier, name, concept, suggestion);
      }
      JsonNode result = findRelationshipByDeclaredName(qualifier, shortName);
      if (result == null) {
        throw new IllegalOntologyMappingException(
            "%s: relationship '%s' is not declared or inherited by '%s'%s",
            path, shortName, qualifier, suggestion);
      }
      return result;
    }
    JsonNode result = findRelationshipByDeclaredName(concept, name);
    if (result == null) {
      throw new IllegalOntologyMappingException(
          "%s: relationship '%s' is not declared or inherited by '%s'", path, name, concept);
    }
    return result;
  }

  private boolean hasConcept(String name) {
    return BUILT_INS.contains(name) || concepts.containsKey(name);
  }

  private void requireOntologyConcept(String name, String path) {
    if (!hasConcept(name)) {
      throw new IllegalOntologyException("%s: unknown concept '%s'", path, name);
    }
  }

  private void requireMappingConcept(String name, String path) {
    if (!hasConcept(name)) {
      throw new IllegalOntologyMappingException("%s: unknown concept '%s'", path, name);
    }
  }

  @Nullable
  private static String lastRole(@Nullable JsonNode relationship) {
    if (relationship == null) {
      return null;
    }
    JsonNode roles = relationship.path("roles");
    return roles.isEmpty() ? null : roles.get(roles.size() - 1).path("concept").asText();
  }

  private static void visit(JsonNode items, String path, BiConsumer<JsonNode, String> visitor) {
    for (int i = 0; i < items.size(); i++) {
      visitor.accept(items.get(i), path + "[" + i + "]");
    }
  }

  private static final class Concept {

    private final JsonNode node;
    private final String path;
    private final List<String> parents = new ArrayList<>();
    private final Map<String, JsonNode> relationships = new HashMap<>();
    // Track the resolved declarations so identical JSON in different concepts stays distinct.
    private final Set<JsonNode> identifiers = Collections.newSetFromMap(new IdentityHashMap<>());

    private Concept(JsonNode node, String path) {
      this.node = node;
      this.path = path;
    }
  }
}
