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

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Audit;
import org.apache.gravitino.exceptions.IllegalOntologyException;
import org.apache.gravitino.exceptions.IllegalOntologyMappingException;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestOssieOntologyDocuments {

  @Test
  void testExtendsRespectsConceptKinds() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Orders
        ontology:
          - {concept: OrderCode, type: ValueType, extends: [Code]}
          - {concept: Code, type: ValueType, extends: [String]}
          - {concept: Order, type: EntityType}
          - {concept: WebOrder, type: EntityType, extends: [Order]}
        """;
    OntologyReferences.of(
        OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology)).definition());

    for (String declaration :
        List.of(
            "{concept: BadOrder, type: EntityType, extends: [String]}",
            "{concept: BadOrder, type: EntityType, extends: [OrderCode]}",
            "{concept: BadCode, type: ValueType}",
            "{concept: BadCode, type: ValueType, extends: [Order]}")) {
      OntologyDefinition definition =
          OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology + "  - " + declaration))
              .definition();
      IllegalOntologyException error =
          Assertions.assertThrows(
              IllegalOntologyException.class, () -> OntologyReferences.of(definition));
      Assertions.assertTrue(error.getMessage().contains("$.ontology[4].extends"));
    }
  }

  @Test
  void testMultiplicityCountsTheDeclaringConcept() {
    String ontology =
        """
        version: dev
        name: Sales
        ontology:
          - concept: Order
            type: EntityType
            relationships:
              - {name: price, verbalizes: [price], %s}
        """;
    String binary = "roles: [{concept: String}]";
    String ternary = "roles: [{concept: String}, {concept: Decimal}]";
    for (String relationship :
        List.of(
            "roles: []",
            "multiplicity: ManyToOne, " + binary,
            "multiplicity: OneToOne, " + binary,
            "multiplicity: ManyToOne, " + ternary)) {
      OntologyReferences.of(
          OssieOntologyDocuments.importOntology(
                  OssieDocument.yaml(ontology.formatted(relationship)))
              .definition());
    }
    for (String relationship :
        List.of(
            "multiplicity: ManyToOne",
            "multiplicity: OneToOne, roles: []",
            "multiplicity: OneToOne, " + ternary)) {
      OntologyDefinition invalid =
          OssieOntologyDocuments.importOntology(
                  OssieDocument.yaml(ontology.formatted(relationship)))
              .definition();
      IllegalOntologyException error =
          Assertions.assertThrows(
              IllegalOntologyException.class, () -> OntologyReferences.of(invalid));
      Assertions.assertTrue(
          error.getMessage().contains("$.ontology[0].relationships[0].multiplicity"));
      if (relationship.equals("multiplicity: ManyToOne")) {
        Assertions.assertTrue(
            error.getMessage().contains("ManyToOne requires at least one entry in 'roles'"));
      }
      OntologyReferences.validateMappingReplacement(
          invalid, mappingFor("String", Map.of("expression", "orders.code")));
    }
  }

  @Test
  void testPinnedFlightsOntologyAndMapping() throws IOException {
    OssieOntologyDocuments.ParsedOntology ontology =
        OssieOntologyDocuments.importOntology(fixture("flights.ontology.yaml"));
    OssieOntologyDocuments.ParsedMapping mapping =
        OssieOntologyDocuments.importMapping(
            fixture("flights.mapping.yaml"), "Flights semantic model");

    Assertions.assertEquals("Flights", ontology.name());
    Assertions.assertEquals(ontology.name(), mapping.ontology());
    Assertions.assertEquals(
        OssieOntologyDocuments.DEFAULT_VERSION,
        ontology.properties().get(OssieOntologyDocuments.VERSION_PROPERTY));
    OntologyReferences.of(ontology.definition()).validateMapping(mapping.definition());

    OntologyMapping current =
        new CurrentMapping(
            mapping.name(),
            mapping.comment(),
            "Renamed",
            mapping.definition(),
            Map.of("owner", "team"));
    for (OssieFormat format : OssieFormat.values()) {
      OssieDocument out = OssieOntologyDocuments.exportMapping(current, "Renamed Model", format);
      Assertions.assertFalse(out.content().contains("flights.semantic_model.yaml"));
      OssieOntologyDocuments.ParsedMapping roundTrip =
          OssieOntologyDocuments.importMapping(out, "Renamed Model");
      Assertions.assertEquals("Renamed", roundTrip.ontology());
      Assertions.assertEquals("team", roundTrip.properties().get("owner"));
      Assertions.assertEquals(mapping.definition(), roundTrip.definition());
    }
  }

  @Test
  void testVersionAndOpaqueAnnotationsRoundTrip() {
    OssieOntologyDocuments.ParsedOntology parsed =
        OssieOntologyDocuments.importOntology(
            OssieDocument.yaml(
                "version: 0.3.0.dev9\nname: Example\n"
                    + "ai_context: {instructions: explanation}\n"
                    + "annotations: {identify_by: vendor, gravitino_properties: {team: analytics}}\n"
                    + "ontology: [{concept: Party, type: EntityType}]\n"));
    Ontology ontology =
        new CurrentOntology(
            parsed.name(), parsed.comment(), parsed.definition(), parsed.properties());
    OssieDocument json = OssieOntologyDocuments.exportOntology(ontology, OssieFormat.JSON);
    OssieOntologyDocuments.ParsedOntology roundTrip = OssieOntologyDocuments.importOntology(json);
    Assertions.assertEquals(parsed.definition(), roundTrip.definition());
    Assertions.assertEquals(
        Map.of("ossie-version", "0.3.0.dev9", "team", "analytics"), roundTrip.properties());
    Assertions.assertEquals(
        Map.of("identify_by", "vendor"), roundTrip.definition().fields().get("annotations"));
  }

  @Test
  void testYamlDecimalExtensionsAndAnnotations() {
    OssieOntologyDocuments.ParsedMapping parsed =
        OssieOntologyDocuments.importMapping(
            OssieDocument.yaml(
                """
            version: dev
            name: sales_mapping
            ontology_ref: {name: Sales}
            semantic_model_ref: {name: shop}
            concept_mappings: []
            nonportable_extensions:
              - vendor_name: ACME
                data: {values: [100.0, 1.0e-8, 1.25e-9, 0.5, 100, "1E+2", 0.0, 1.0, -17.0, 1]}
            """),
            "shop");
    OntologyMapping mapping =
        new CurrentMapping(
            parsed.name(),
            parsed.comment(),
            parsed.ontology(),
            parsed.definition(),
            parsed.properties());
    OssieDocument yaml = OssieOntologyDocuments.exportMapping(mapping, "shop", OssieFormat.YAML);
    // PyYAML requires a decimal point before an exponent to recognize a float.
    Assertions.assertTrue(yaml.content().contains("1.0E+2"));
    Assertions.assertTrue(yaml.content().contains("1.0E-8"));
    Assertions.assertEquals(
        parsed.definition(), OssieOntologyDocuments.importMapping(yaml, "shop").definition());

    OssieOntologyDocuments.ParsedOntology source =
        OssieOntologyDocuments.importOntology(
            OssieDocument.json(
                """
            {"version":"dev","name":"Sales","ontology":[{"concept":"Order","type":"EntityType"}],"annotations":{"weight":-1e-8}}
            """));
    Ontology ontology =
        new CurrentOntology(
            source.name(), source.comment(), source.definition(), source.properties());
    OssieDocument out = OssieOntologyDocuments.exportOntology(ontology, OssieFormat.YAML);
    Assertions.assertTrue(out.content().contains("-1.0E-8"));
    Assertions.assertEquals(
        source.definition(), OssieOntologyDocuments.importOntology(out).definition());
  }

  @Test
  void testAnyNonBlankVersionIsAccepted() throws IOException {
    // The vendored schemas relax the upstream root version constraint to minLength 1. Re-vendoring
    // the upstream files without re-applying that change makes this test fail.
    OssieOntologyDocuments.ParsedOntology ontology =
        OssieOntologyDocuments.importOntology(withVersion(fixture("flights.ontology.yaml"), "1"));
    Assertions.assertEquals(
        "1", ontology.properties().get(OssieOntologyDocuments.VERSION_PROPERTY));

    OssieOntologyDocuments.ParsedMapping mapping =
        OssieOntologyDocuments.importMapping(
            withVersion(fixture("flights.mapping.yaml"), "1"), "Flights semantic model");
    Assertions.assertEquals("1", mapping.properties().get(OssieOntologyDocuments.VERSION_PROPERTY));
  }

  @Test
  void testInvalidDocumentShape() {
    IllegalOntologyException badRole =
        Assertions.assertThrows(
            IllegalOntologyException.class,
            () ->
                OssieOntologyDocuments.importOntology(
                    OssieDocument.yaml(
                        "version: dev\nname: Example\n"
                            + "ontology: [{concept: X, type: EntityType, relationships: [{name: r, verbalizes: []"
                            + ", roles: [{name: roleWithoutConcept}]}]}]\n")));
    Assertions.assertTrue(badRole.getMessage().contains("$.ontology[0].relationships[0].roles[0]"));
    Assertions.assertThrows(
        IllegalOntologyException.class,
        () ->
            OssieOntologyDocuments.importOntology(
                OssieDocument.yaml(
                    "version: dev\nname: Example\nontology_mappings: []\nontology: []\n")));
    Assertions.assertThrows(
        IllegalOntologyException.class,
        () ->
            OssieOntologyDocuments.importOntology(
                OssieDocument.yaml(
                    "version: dev\nname: Example\nname: Duplicate\nontology: []\n")));
    Assertions.assertThrows(
        IllegalOntologyMappingException.class,
        () -> OssieOntologyDocuments.importMapping(fixture("flights.mapping.yaml"), "Other model"));
    Assertions.assertThrows(
        IllegalOntologyMappingException.class,
        () ->
            OssieOntologyDocuments.importMapping(
                OssieDocument.yaml(
                    "version: dev\nname: Example\nontology_ref: {name: Sales}\n"
                        + "semantic_model_ref: {name: model}\nconcept_mappings: [{concept: Party}]\n"),
                "model"));
  }

  @Test
  void testRejectsYamlAliasesInOntologyAnnotations() {
    String yaml =
        """
        version: dev
        name: Sales
        annotations: {columns: [&amount net_price, *amount]}
        ontology: [{concept: Party, type: EntityType}]
        """;
    for (String document : List.of(yaml, yaml.replace("net_price", "{name: net_price}"))) {
      IllegalOntologyException error =
          Assertions.assertThrows(
              IllegalOntologyException.class,
              () -> OssieOntologyDocuments.importOntology(OssieDocument.yaml(document)));
      Assertions.assertTrue(error.getMessage().contains("YAML aliases are not supported"));
    }
  }

  @Test
  void testRejectsYamlAliasesInMappingExpressions() {
    String yaml =
        """
        version: dev
        name: sales_mapping
        ontology_ref: {name: Sales}
        semantic_model_ref: {name: shop}
        concept_mappings:
          - concept: Code
            object_mappings:
              - expression: &amount net_price
              - expression: *amount
        """;
    IllegalOntologyMappingException error =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> OssieOntologyDocuments.importMapping(OssieDocument.yaml(yaml), "shop"));
    Assertions.assertTrue(error.getMessage().contains("YAML aliases are not supported"));
  }

  @Test
  void testDefinitionCopiesCallerData() {
    List<Map<String, String>> concepts = new ArrayList<>();
    concepts.add(Map.of("concept", "Party", "type", "EntityType"));
    OntologyDefinition definition = OntologyDefinition.of(Map.of("ontology", concepts));
    concepts.clear();
    Assertions.assertEquals(
        List.of(Map.of("concept", "Party", "type", "EntityType")),
        definition.fields().get("ontology"));
    Assertions.assertThrows(UnsupportedOperationException.class, () -> definition.fields().clear());
  }

  @Test
  void testInvalidReferencesAndArity() {
    OntologyDefinition definition =
        OntologyDefinition.of(
            Map.of(
                "ontology",
                List.of(
                    Map.of(
                        "concept",
                        "Party",
                        "type",
                        "EntityType",
                        "relationships",
                        List.of(
                            Map.of(
                                "name",
                                "number",
                                "roles",
                                List.of(Map.of("concept", "Integer")),
                                "verbalizes",
                                List.of("number")))),
                    Map.of(
                        "concept",
                        "Customer",
                        "type",
                        "EntityType",
                        "extends",
                        List.of("Party"),
                        "identifyBy",
                        List.of("number")))));
    OntologyReferences references = OntologyReferences.of(definition);
    references.validateMapping(
        OntologyMappingDefinition.of(
            Map.of(
                "conceptMappings",
                List.of(
                    Map.of(
                        "concept",
                        "Customer",
                        "objectMappings",
                        List.of(
                            Map.of(
                                "referentMappings",
                                List.of(
                                    Map.of(
                                        "relationship",
                                        "Party.number",
                                        "expression",
                                        "raw sql")))))))));
    IllegalOntologyMappingException error =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () ->
                references.validateMapping(
                    OntologyMappingDefinition.of(
                        Map.of(
                            "conceptMappings",
                            List.of(
                                Map.of(
                                    "concept",
                                    "Customer",
                                    "linkMappings",
                                    List.of(
                                        Map.of(
                                            "relationship",
                                            "number",
                                            "objectMapping",
                                            Map.of("expression", "customers.id")))))))));
    Assertions.assertTrue(
        error.getMessage().contains("$.conceptMappings[0].linkMappings[0].relationship"));
    Assertions.assertThrows(
        IllegalOntologyException.class,
        () ->
            OntologyReferences.of(
                OntologyDefinition.of(
                    Map.of(
                        "ontology",
                        List.of(
                            Map.of(
                                "concept",
                                "Customer",
                                "type",
                                "EntityType",
                                "extends",
                                List.of("Party")),
                            Map.of(
                                "concept",
                                "Party",
                                "type",
                                "EntityType",
                                "extends",
                                List.of("Customer")))))));
  }

  @Test
  void testLinkRolesAndTuplePrefixes() {
    String text =
        """
        version: dev
        name: Sales
        ontology:
          - {concept: Code, type: ValueType, extends: [String]}
          - {concept: Zip, type: ValueType, extends: [Code]}
          - {concept: WebOrder, type: EntityType, extends: [Order]}
          - concept: Order
            type: EntityType
            identify_by: [id]
            relationships:
              - {name: id, roles: [{concept: Integer}], verbalizes: [id]}
              - {name: code, roles: [{concept: Code}], verbalizes: [code]}
              - {name: owner, roles: [{concept: Any}], verbalizes: [owner]}
              - {name: price, roles: [{concept: String}, {concept: Decimal}], verbalizes: [price]}
              - {name: tax, roles: [{concept: Zip}, {concept: Decimal}], verbalizes: [tax]}
              - {name: cost, roles: [{concept: Integer}, {concept: Decimal}], verbalizes: [cost]}
        """;
    OntologyDefinition definition =
        OssieOntologyDocuments.importOntology(OssieDocument.yaml(text)).definition();
    OntologyReferences references = OntologyReferences.of(definition);
    references.validateMapping(linkDefinition("Order", "Order.code", "Code", "price"));
    references.validateMapping(linkDefinition("Order", "code", "Zip", "tax"));
    references.validateMapping(linkDefinition("Order", "code", "String", "price"));
    references.validateMapping(linkDefinition("Order", "owner", "Order", ""));
    for (OntologyMappingDefinition invalid :
        List.of(
            linkDefinition("String", "code", "Code", ""),
            linkDefinition("Order", "code", "Integer", ""),
            linkDefinition("Order", "owner", "String", ""))) {
      IllegalOntologyMappingException error =
          Assertions.assertThrows(
              IllegalOntologyMappingException.class, () -> references.validateMapping(invalid));
      Assertions.assertTrue(error.getMessage().contains(".objectMapping.concept"));
    }
    OntologyMappingDefinition wrongPrefix = linkDefinition("Order", "code", "Code", "cost");
    IllegalOntologyMappingException error =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class, () -> references.validateMapping(wrongPrefix));
    Assertions.assertTrue(error.getMessage().contains(".children[0].children[0].relationship"));
    Assertions.assertThrows(
        IllegalOntologyMappingException.class,
        () -> OntologyReferences.validateMappingReplacement(definition, wrongPrefix));
  }

  @Test
  void testUnnamedLinkRetainsTheParentTuple() {
    String ontology =
        """
        version: dev
        name: Sales
        ontology:
          - {concept: Code, type: ValueType, extends: [String]}
          - concept: Order
            type: EntityType
            identify_by: [code]
            relationships:
              - {name: code, roles: [{concept: Code}], verbalizes: [code]}
              - name: audit
                roles: [{concept: %s}, {concept: Decimal}, {concept: String}]
                verbalizes: [audit]
        """;
    String mapping =
        """
        version: dev
        name: orders
        ontology_ref: {name: Sales}
        semantic_model_ref: {name: shop}
        concept_mappings:
          - concept: Order
            link_mappings:
              - object_mapping: {expression: orders.code}
                children:
                  - relationship: code
                    object_mapping: {expression: orders.code}
                    children:
                      - object_mapping: {expression: orders.amount}
                        children:
                          - relationship: audit
                            object_mapping: {expression: orders.note}
        """;
    OntologyMappingDefinition links =
        OssieOntologyDocuments.importMapping(OssieDocument.yaml(mapping), "shop").definition();
    OntologyDefinition compatible =
        OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology.formatted("Code")))
            .definition();
    OntologyReferences.of(compatible).validateMapping(links);
    OntologyDefinition incompatible =
        OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology.formatted("Integer")))
            .definition();
    OntologyReferences references = OntologyReferences.of(incompatible);
    IllegalOntologyMappingException error =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class, () -> references.validateMapping(links));
    Assertions.assertTrue(
        error.getMessage().contains(".children[0].children[0].children[0].relationship"));
  }

  @Test
  void testIdentifyByUsesTheDeclaredRelationshipName() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Places
        ontology:
          - concept: Place
            type: EntityType
            relationships:
              - name: geo.distance
                roles: [{concept: Integer}]
                verbalizes: [distance]
          - concept: Airport
            type: EntityType
            extends: [Place]
            identify_by: [%s]
        """;
    OntologyDefinition exactName =
        OssieOntologyDocuments.importOntology(
                OssieDocument.yaml(ontology.formatted("geo.distance")))
            .definition();
    OntologyReferences.of(exactName);

    OntologyDefinition qualifiedName =
        OssieOntologyDocuments.importOntology(
                OssieDocument.yaml(ontology.formatted("Place.geo.distance")))
            .definition();
    IllegalOntologyException error =
        Assertions.assertThrows(
            IllegalOntologyException.class, () -> OntologyReferences.of(qualifiedName));
    Assertions.assertTrue(error.getMessage().contains("$.ontology[1].identifyBy[0]"));
  }

  @Test
  void testDottedRelationshipErrorMessages() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Places
        ontology:
          - concept: Thing
            type: EntityType
            identify_by: [id]
            relationships:
              - name: id
                roles: [{concept: Integer}]
                verbalizes: [id]
              - name: geo.distance
                roles: [{concept: Integer}]
                verbalizes: [distance]
          - concept: Airport
            type: EntityType
            extends: [Thing]
            identify_by: [id]
          - concept: Unrelated
            type: EntityType
        """;
    OntologyReferences references =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology)).definition());

    // Qualified form resolves the dotted relationship name.
    references.validateMapping(linkMappingFor("Thing", "Thing.geo.distance"));
    references.validateMapping(linkMappingFor("Airport", "Thing.geo.distance"));

    // Case 1: prefix before the first dot is not a declared concept.
    IllegalOntologyMappingException unknownConcept =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> references.validateMapping(linkMappingFor("Thing", "geo.distance")));
    Assertions.assertEquals(
        "$.conceptMappings[0].linkMappings[0].children[0].relationship: concept 'geo' in qualified"
            + " relationship 'geo.distance' is not declared; use 'Thing.geo.distance' to"
            + " reference it",
        unknownConcept.getMessage());

    // Case 1 inherited: suggestion uses the declaring supertype.
    IllegalOntologyMappingException unknownConceptInherited =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> references.validateMapping(linkMappingFor("Airport", "geo.distance")));
    Assertions.assertEquals(
        "$.conceptMappings[0].linkMappings[0].children[0].relationship: concept 'geo' in qualified"
            + " relationship 'geo.distance' is not declared; use 'Thing.geo.distance' to"
            + " reference it",
        unknownConceptInherited.getMessage());

    // Case 1 without a matching dotted relationship: no suggestion.
    IllegalOntologyMappingException unknownConceptNoMatch =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> references.validateMapping(linkMappingFor("Thing", "missing.rel")));
    Assertions.assertEquals(
        "$.conceptMappings[0].linkMappings[0].children[0].relationship: concept 'missing' in"
            + " qualified relationship 'missing.rel' is not declared",
        unknownConceptNoMatch.getMessage());

    // Case 2: prefix is a declared concept, but neither the mapped concept nor a supertype.
    IllegalOntologyMappingException unrelatedConcept =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> references.validateMapping(linkMappingFor("Thing", "Unrelated.distance")));
    Assertions.assertEquals(
        "$.conceptMappings[0].linkMappings[0].children[0].relationship: concept 'Unrelated' in"
            + " qualified relationship 'Unrelated.distance' is neither 'Thing' nor one of its"
            + " supertypes",
        unrelatedConcept.getMessage());

    // Case 3: prefix is in lineage, but relationship is not declared on it or its supertypes.
    IllegalOntologyMappingException missingRelationship =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class,
            () -> references.validateMapping(linkMappingFor("Airport", "Thing.missing")));
    Assertions.assertEquals(
        "$.conceptMappings[0].linkMappings[0].children[0].relationship: relationship 'missing' is"
            + " not declared or inherited by 'Thing'",
        missingRelationship.getMessage());
  }

  private static OntologyMappingDefinition linkMappingFor(String concept, String relationship) {
    return OntologyMappingDefinition.of(
        Map.of(
            "conceptMappings",
            List.of(
                Map.of(
                    "concept",
                    concept,
                    "linkMappings",
                    List.of(
                        Map.of(
                            "objectMapping",
                            Map.of("expression", "places.id"),
                            "children",
                            List.of(
                                Map.of(
                                    "relationship",
                                    relationship,
                                    "objectMapping",
                                    Map.of("expression", "places.distance")))))))));
  }

  @Test
  void testOntologyRoleNamesAndIdentifierArity() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Sales
        ontology:
          - concept: Customer
            type: EntityType
            identify_by: [%s]
            relationships:
              - name: parent
                roles: [{concept: Customer%s}]
                verbalizes: [parent]
              - name: active
                verbalizes: [active]
        """;
    OntologyReferences.of(
        OssieOntologyDocuments.importOntology(
                OssieDocument.yaml(ontology.formatted("parent", ", name: parent")))
            .definition());
    IllegalOntologyException duplicate =
        Assertions.assertThrows(
            IllegalOntologyException.class,
            () ->
                OntologyReferences.of(
                    OssieOntologyDocuments.importOntology(
                            OssieDocument.yaml(ontology.formatted("parent", "")))
                        .definition()));
    Assertions.assertTrue(
        duplicate.getMessage().contains("$.ontology[0].relationships[0].roles[0]"));
    IllegalOntologyException nonBinary =
        Assertions.assertThrows(
            IllegalOntologyException.class,
            () ->
                OntologyReferences.of(
                    OssieOntologyDocuments.importOntology(
                            OssieDocument.yaml(ontology.formatted("active", ", name: parent")))
                        .definition()));
    Assertions.assertTrue(nonBinary.getMessage().contains("$.ontology[0].identifyBy[0]"));
  }

  @Test
  void testMappingReferencesFollowOntologyIdentifiers() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Sales
        ontology:
          - {concept: EmailAddress, type: ValueType, extends: [String]}
          - concept: Customer
            type: EntityType
            identify_by: [%s]
            relationships:
              - name: id
                roles: [{concept: Integer}]
                verbalizes: [id]
              - name: email
                roles: [{concept: EmailAddress}]
                verbalizes: [email]
        """;
    OntologyMappingDefinition referent =
        mappingFor(
            "Customer",
            Map.of(
                "referentMappings",
                List.of(Map.of("relationship", "Customer.id", "expression", "customers.id"))));
    OntologyMappingDefinition expression =
        mappingFor("Customer", Map.of("expression", "customers.id"));
    OntologyReferences simple =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology.formatted("id")))
                .definition());
    simple.validateMapping(referent);
    simple.validateMapping(expression);

    OntologyReferences changed =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology.formatted("email")))
                .definition());
    changed.validateMapping(mappingFor("Customer", Map.of("expression", "customers.email")));
    IllegalOntologyMappingException wrongReferent =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class, () -> changed.validateMapping(referent));
    Assertions.assertTrue(
        wrongReferent
            .getMessage()
            .contains("$.conceptMappings[0].objectMappings[0].referentMappings[0].relationship"));

    OntologyReferences compound =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(
                    OssieDocument.yaml(ontology.formatted("id, email")))
                .definition());
    IllegalOntologyMappingException missingReferents =
        Assertions.assertThrows(
            IllegalOntologyMappingException.class, () -> compound.validateMapping(expression));
    Assertions.assertTrue(
        missingReferents
            .getMessage()
            .contains("$.conceptMappings[0].objectMappings[0].expression"));
    compound.validateMapping(
        mappingFor(
            "Customer",
            Map.of(
                "referentMappings",
                List.of(
                    Map.of("relationship", "id", "expression", "customers.id"),
                    Map.of("relationship", "email", "expression", "customers.email")))));
  }

  @Test
  void testExpressionOnlyEntityMappingsRequireASimpleIdentifier() {
    String ontology =
        """
        version: 0.3.0.dev0
        name: Billing
        ontology:
          - concept: Order
            type: EntityType
            identify_by: [%s]
            relationships:
              - {name: store_code, roles: [{concept: String}], verbalizes: [store]}
              - {name: order_no, roles: [{concept: Integer}], verbalizes: [number]}
          - concept: Invoice
            type: EntityType
            identify_by: [order]
            relationships:
              - {name: order, roles: [{concept: Order}], verbalizes: [order]}
          - {concept: Unidentified, type: EntityType}
        """;
    OntologyReferences compoundOrder =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(
                    OssieDocument.yaml(ontology.formatted("store_code, order_no")))
                .definition());
    Map<String, String> orderNumber = Map.of("expression", "sales.order_no");
    for (String entity : List.of("Invoice", "Unidentified", "Any")) {
      IllegalOntologyMappingException error =
          Assertions.assertThrows(
              IllegalOntologyMappingException.class,
              () -> compoundOrder.validateMapping(mappingFor(entity, orderNumber)),
              entity);
      Assertions.assertTrue(
          error.getMessage().contains("$.conceptMappings[0].objectMappings[0].expression"));
      Assertions.assertTrue(error.getMessage().contains("'" + entity + "'"));
    }

    List<Map<String, String>> orderIdentifiers =
        List.of(
            Map.of("relationship", "store_code", "expression", "sales.store_code"),
            Map.of("relationship", "order_no", "expression", "sales.order_no"));
    Map<String, Object> orderReferent =
        Map.of("relationship", "order", "referentMappings", orderIdentifiers);
    compoundOrder.validateMapping(
        mappingFor("Invoice", Map.of("referentMappings", List.of(orderReferent))));

    OntologyReferences simpleOrder =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(
                    OssieDocument.yaml(ontology.formatted("order_no")))
                .definition());
    simpleOrder.validateMapping(mappingFor("Order", orderNumber));
    Assertions.assertThrows(
        IllegalOntologyMappingException.class,
        () -> simpleOrder.validateMapping(mappingFor("Invoice", orderNumber)));
  }

  @Test
  void testInheritedExpressionIdentifiers() {
    String ontology =
        """
        version: dev
        name: Sales
        ontology:
          - concept: Party
            type: EntityType
            identify_by: [id]
            relationships:
              - {name: id, roles: [{concept: Integer}], verbalizes: ["{Party} has {Integer}"]}
          - {concept: Buyer, type: EntityType, extends: [Party]}
          - concept: Member
            type: EntityType
            extends: [Buyer]
            relationships:
              - {name: id, roles: [{concept: Party}], verbalizes: ["{Member} knows {Party}"]}
          - concept: Account
            type: EntityType
            extends: [Party]
            identify_by: [id, code]
            relationships:
              - {name: code, roles: [{concept: String}], verbalizes: ["{Account} has {String}"]}
          - {concept: SubAccount, type: EntityType, extends: [Account, Buyer]}
          - {concept: Subscriber, type: EntityType, extends: [Buyer, Account]}
          - {concept: Delegate, type: EntityType, extends: [Member], identify_by: [id]}
        """;
    OntologyReferences references =
        OntologyReferences.of(
            OssieOntologyDocuments.importOntology(OssieDocument.yaml(ontology)).definition());
    Map<String, String> expression = Map.of("expression", "orders.id");
    references.validateMapping(mappingFor("Buyer", expression));
    references.validateMapping(mappingFor("Subscriber", expression));
    // Member.id shadows Party.id but does not change the identifier declared by Party.
    references.validateMapping(mappingFor("Member", expression));
    for (String entity : List.of("Account", "SubAccount", "Delegate")) {
      Assertions.assertThrows(
          IllegalOntologyMappingException.class,
          () -> references.validateMapping(mappingFor(entity, expression)),
          entity);
    }
  }

  private static OntologyMappingDefinition linkDefinition(
      String root, String relationship, String role, String child) {
    String mapping =
        """
        version: dev
        name: orders
        ontology_ref: {name: Sales}
        semantic_model_ref: {name: shop}
        concept_mappings:
          - concept: WebOrder
            link_mappings:
              - object_mapping: {concept: %s, expression: orders.id}
                children:
                  - relationship: %s
                    object_mapping: {concept: %s, expression: orders.code}
                    %s
        """;
    String children =
        child.isEmpty()
            ? ""
            : "children: [{relationship: "
                + child
                + ", object_mapping: {expression: orders.price}}]";
    return OssieOntologyDocuments.importMapping(
            OssieDocument.yaml(mapping.formatted(root, relationship, role, children)), "shop")
        .definition();
  }

  private static OntologyMappingDefinition mappingFor(
      String concept, Map<String, ?> objectMapping) {
    return OntologyMappingDefinition.of(
        Map.of(
            "conceptMappings",
            List.of(Map.of("concept", concept, "objectMappings", List.of(objectMapping)))));
  }

  private static OssieDocument withVersion(OssieDocument document, String version) {
    String content =
        document.content().replaceFirst("(?m)^version: .*$", "version: \"" + version + "\"");
    Assertions.assertNotEquals(document.content(), content);
    return OssieDocument.yaml(content);
  }

  private static OssieDocument fixture(String name) throws IOException {
    try (InputStream stream =
        TestOssieOntologyDocuments.class.getResourceAsStream("/ossie/ontology/" + name)) {
      return OssieDocument.yaml(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    }
  }

  @SuppressWarnings("UnusedVariable")
  private record CurrentOntology(
      String name, String comment, OntologyDefinition definition, Map<String, String> properties)
      implements Ontology {
    @Override
    public Audit auditInfo() {
      throw new UnsupportedOperationException();
    }
  }

  @SuppressWarnings("UnusedVariable")
  private record CurrentMapping(
      String name,
      String comment,
      String ontology,
      OntologyMappingDefinition definition,
      Map<String, String> properties)
      implements OntologyMapping {
    @Override
    public Audit auditInfo() {
      throw new UnsupportedOperationException();
    }
  }
}
