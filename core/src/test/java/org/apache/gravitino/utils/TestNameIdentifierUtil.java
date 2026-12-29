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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.util.Map;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.IllegalNameIdentifierException;
import org.apache.gravitino.exceptions.IllegalNamespaceException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestNameIdentifierUtil {

  @Test
  public void testCheckNameIdentifier() {
    NameIdentifier abc = NameIdentifier.of("a", "b", "c");
    NameIdentifier abcd = NameIdentifier.of("a", "b", "c", "d");

    // Test metalake
    assertThrows(
        IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkMetalake(null));
    Throwable excep =
        assertThrows(IllegalNamespaceException.class, () -> NameIdentifierUtil.checkMetalake(abc));
    assertTrue(excep.getMessage().contains("Metalake namespace must be non-null and empty"));

    // test catalog
    assertThrows(IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkCatalog(null));
    Throwable excep1 =
        assertThrows(IllegalNamespaceException.class, () -> NameIdentifierUtil.checkCatalog(abc));
    assertTrue(excep1.getMessage().contains("Catalog namespace must be non-null and have 1 level"));

    // test schema
    assertThrows(IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkSchema(null));
    Throwable excep2 =
        assertThrows(IllegalNamespaceException.class, () -> NameIdentifierUtil.checkSchema(abcd));
    assertTrue(excep2.getMessage().contains("Schema namespace must be non-null and have 2 levels"));

    // test table
    assertThrows(IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkTable(null));
    Throwable excep3 =
        assertThrows(IllegalNamespaceException.class, () -> NameIdentifierUtil.checkTable(abc));
    assertTrue(excep3.getMessage().contains("Table namespace must be non-null and have 3 levels"));

    // test model
    assertThrows(IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkModel(null));
    Throwable excep4 =
        assertThrows(IllegalNamespaceException.class, () -> NameIdentifierUtil.checkModel(abc));
    assertTrue(excep4.getMessage().contains("Model namespace must be non-null and have 3 levels"));

    // test model version
    assertThrows(
        IllegalNameIdentifierException.class, () -> NameIdentifierUtil.checkModelVersion(null));
    Throwable excep5 =
        assertThrows(
            IllegalNamespaceException.class, () -> NameIdentifierUtil.checkModelVersion(abcd));
    assertTrue(
        excep5.getMessage().contains("Model version namespace must be non-null and have 4 levels"));
  }

  @Test
  public void testToMetadataObject() {
    // test metalake
    NameIdentifier metalake = NameIdentifier.of("metalake1");
    MetadataObject metalakeObject =
        MetadataObjects.parse("metalake1", MetadataObject.Type.METALAKE);
    assertEquals(
        metalakeObject, NameIdentifierUtil.toMetadataObject(metalake, Entity.EntityType.METALAKE));

    // test catalog
    NameIdentifier catalog = NameIdentifier.of("metalake1", "catalog1");
    MetadataObject catalogObject = MetadataObjects.parse("catalog1", MetadataObject.Type.CATALOG);
    assertEquals(
        catalogObject, NameIdentifierUtil.toMetadataObject(catalog, Entity.EntityType.CATALOG));

    // test schema
    NameIdentifier schema = NameIdentifier.of("metalake1", "catalog1", "schema1");
    MetadataObject schemaObject =
        MetadataObjects.parse("catalog1.schema1", MetadataObject.Type.SCHEMA);
    assertEquals(
        schemaObject, NameIdentifierUtil.toMetadataObject(schema, Entity.EntityType.SCHEMA));

    // test table
    NameIdentifier table = NameIdentifier.of("metalake1", "catalog1", "schema1", "table1");
    MetadataObject tableObject =
        MetadataObjects.parse("catalog1.schema1.table1", MetadataObject.Type.TABLE);
    assertEquals(tableObject, NameIdentifierUtil.toMetadataObject(table, Entity.EntityType.TABLE));

    // test topic
    NameIdentifier topic = NameIdentifier.of("metalake1", "catalog1", "schema1", "topic1");
    MetadataObject topicObject =
        MetadataObjects.parse("catalog1.schema1.topic1", MetadataObject.Type.TOPIC);
    assertEquals(topicObject, NameIdentifierUtil.toMetadataObject(topic, Entity.EntityType.TOPIC));

    // test fileset
    NameIdentifier fileset = NameIdentifier.of("metalake1", "catalog1", "schema1", "fileset1");
    MetadataObject filesetObject =
        MetadataObjects.parse("catalog1.schema1.fileset1", MetadataObject.Type.FILESET);
    assertEquals(
        filesetObject, NameIdentifierUtil.toMetadataObject(fileset, Entity.EntityType.FILESET));

    NameIdentifier column =
        NameIdentifier.of("metalake1", "catalog1", "schema1", "table1", "column1");
    MetadataObject columnObject =
        MetadataObjects.parse("catalog1.schema1.table1.column1", MetadataObject.Type.COLUMN);
    assertEquals(
        columnObject, NameIdentifierUtil.toMetadataObject(column, Entity.EntityType.COLUMN));

    // test model
    NameIdentifier model = NameIdentifier.of("metalake1", "catalog1", "schema1", "model1");
    MetadataObject modelObject =
        MetadataObjects.parse("catalog1.schema1.model1", MetadataObject.Type.MODEL);
    assertEquals(modelObject, NameIdentifierUtil.toMetadataObject(model, Entity.EntityType.MODEL));

    // test view
    NameIdentifier view = NameIdentifier.of("metalake1", "catalog1", "schema1", "view1");
    MetadataObject viewObject =
        MetadataObjects.parse("catalog1.schema1.view1", MetadataObject.Type.VIEW);
    assertEquals(viewObject, NameIdentifierUtil.toMetadataObject(view, Entity.EntityType.VIEW));

    // test semantic model
    NameIdentifier semanticModel =
        NameIdentifier.of("metalake1", "catalog1", "schema1", "semantic_model1");
    MetadataObject semanticModelObject =
        MetadataObjects.parse(
            "catalog1.schema1.semantic_model1", MetadataObject.Type.SEMANTIC_MODEL);
    assertEquals(
        semanticModelObject,
        NameIdentifierUtil.toMetadataObject(semanticModel, Entity.EntityType.SEMANTIC_MODEL));

    // test null
    Throwable e1 =
        assertThrows(
            IllegalArgumentException.class, () -> NameIdentifierUtil.toMetadataObject(null, null));
    assertTrue(e1.getMessage().contains("The identifier and entity type must not be null"));

    // test tag
    MetadataObject expectedTagObject = MetadataObjects.parse("tag1", MetadataObject.Type.TAG);
    MetadataObject tagObject =
        NameIdentifierUtil.toMetadataObject(
            NameIdentifierUtil.ofTag("metalake1", "tag1"), Entity.EntityType.TAG);
    assertEquals(expectedTagObject, tagObject);

    // Test a domain identifier.
    NameIdentifier domain = NameIdentifierUtil.ofDomain("metalake1", "Finance_Trading");
    assertEquals(NamespaceUtil.ofDomain("metalake1"), domain.namespace());
    assertEquals(
        MetadataObjects.parse("Finance_Trading", MetadataObject.Type.DOMAIN),
        NameIdentifierUtil.toMetadataObject(domain, Entity.EntityType.DOMAIN));
    assertEquals(
        domain,
        NameIdentifierUtil.buildNameIdentifier(
            Entity.EntityType.DOMAIN,
            "Finance_Trading",
            ImmutableMap.of(Entity.EntityType.METALAKE, "metalake1")));
    assertEquals(
        NameIdentifier.of("metalake1"),
        NameIdentifierUtil.parentNameIdentifier(domain, Entity.EntityType.DOMAIN));
    assertThrows(
        IllegalNamespaceException.class,
        () ->
            NameIdentifierUtil.toMetadataObject(
                NameIdentifier.of("metalake1", "Finance"), Entity.EntityType.DOMAIN));

    // test model version is not convertible to MetadataObject
    NameIdentifier modelVersion =
        NameIdentifier.of("metalake1", "catalog1", "schema1", "model1", "0");
    assertThrows(
        IllegalArgumentException.class,
        () -> NameIdentifierUtil.toMetadataObject(modelVersion, Entity.EntityType.MODEL_VERSION));
  }

  /** Domain names use the same identifier rules as catalogs. */
  @Test
  public void testRejectDottedDomainMetadataObjectName() {
    NameIdentifier domain = NameIdentifier.of("metalake1", "Finance.Trading");
    assertThrows(
        IllegalArgumentException.class,
        () -> NameIdentifierUtil.toMetadataObject(domain, Entity.EntityType.DOMAIN));
  }

  @Test
  public void testRejectDottedMetadataObjectName() {
    NameIdentifier table = NameIdentifier.of("metalake1", "catalog1", "schema1", "sales.2024");
    IllegalNameIdentifierException tableException =
        assertThrows(
            IllegalNameIdentifierException.class,
            () -> NameIdentifierUtil.toMetadataObject(table, Entity.EntityType.TABLE));
    assertEquals(
        "The TABLE name 'sales.2024' is unsupported because '.' is reserved as the "
            + "qualified-name separator.",
        tableException.getMessage());

    for (String invalid : new String[] {".", "..", "orders.*", "orders.a/b"}) {
      NameIdentifier topic = NameIdentifier.of("metalake1", "catalog1", "schema1", invalid);
      assertThrows(
          IllegalNameIdentifierException.class,
          () -> NameIdentifierUtil.toMetadataObject(topic, Entity.EntityType.TOPIC));
    }
  }

  /** Topic names are a single leaf when converted to and from authorization objects. */
  @Test
  public void testDottedTopicRoundTrip() {
    NameIdentifier topic =
        NameIdentifier.of("metalake1", "catalog1", "schema1", "orders.created.v1");
    MetadataObject object = NameIdentifierUtil.toMetadataObject(topic, Entity.EntityType.TOPIC);
    assertEquals("catalog1.schema1", object.parent());
    assertEquals("orders.created.v1", object.name());
    assertEquals(object, MetadataObjects.parse(object.fullName(), MetadataObject.Type.TOPIC));
    assertEquals(topic, MetadataObjectUtil.toEntityIdent("metalake1", object));
  }

  /** Legacy tag/policy names retain their literal name and type for authorization and cleanup. */
  @Test
  public void testLegacyDottedTagAndPolicyMetadataObjects() {
    for (Entity.EntityType type :
        new Entity.EntityType[] {Entity.EntityType.TAG, Entity.EntityType.POLICY}) {
      NameIdentifier ident =
          type == Entity.EntityType.TAG
              ? NameIdentifierUtil.ofTag("metalake1", "legacy.with.dot")
              : NameIdentifierUtil.ofPolicy("metalake1", "legacy.with.dot");
      assertThrows(
          IllegalNameIdentifierException.class,
          () -> NameIdentifierUtil.toMetadataObject(ident, type));
      MetadataObject object = NameIdentifierUtil.toMetadataObjectForRead(ident, type);
      assertEquals("legacy.with.dot", object.name());
      assertEquals("legacy.with.dot", object.fullName());
      assertEquals(MetadataObject.Type.valueOf(type.name()), object.type());
      assertEquals(null, object.parent());
      assertEquals(ident, MetadataObjectUtil.toEntityIdent("metalake1", object));
      assertThrows(
          IllegalNameIdentifierException.class,
          () -> NameIdentifierUtil.checkMetadataObjectName(ident, type));
    }
  }

  /** The read conversion retains namespace and external-object name validation. */
  @Test
  public void testReadConversionRetainsStrictValidation() {
    assertThrows(
        IllegalArgumentException.class,
        () -> NameIdentifierUtil.toMetadataObjectForRead(null, Entity.EntityType.TAG));
    assertThrows(
        IllegalArgumentException.class,
        () -> NameIdentifierUtil.toMetadataObjectForRead(NameIdentifier.of("tag"), null));
    for (Entity.EntityType type :
        new Entity.EntityType[] {Entity.EntityType.TAG, Entity.EntityType.POLICY}) {
      assertThrows(
          IllegalNamespaceException.class,
          () -> NameIdentifierUtil.toMetadataObjectForRead(NameIdentifier.of("legacy.tag"), type));
    }
    NameIdentifier table = NameIdentifier.of("metalake1", "catalog1", "schema1", "sales.2024");
    assertThrows(
        IllegalNameIdentifierException.class,
        () -> NameIdentifierUtil.toMetadataObjectForRead(table, Entity.EntityType.TABLE));
    NameIdentifier valid = NameIdentifier.of("metalake1", "catalog1", "schema1", "sales");
    assertEquals(
        NameIdentifierUtil.toMetadataObject(valid, Entity.EntityType.TABLE),
        NameIdentifierUtil.toMetadataObjectForRead(valid, Entity.EntityType.TABLE));
  }

  @Test
  void testOfUser() {
    String userName = "userA";
    String metalake = "demo_metalake";

    NameIdentifier nameIdentifier = NameIdentifierUtil.ofUser(metalake, userName);
    Assertions.assertEquals(
        Joiner.on(".")
            .join(metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.USER_SCHEMA_NAME, userName),
        nameIdentifier.toString());
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> NameIdentifierUtil.ofUser(null, userName));
  }

  @Test
  void testOfGroup() {
    String groupName = "groupA";
    String metalake = "demo_metalake";

    NameIdentifier nameIdentifier = NameIdentifierUtil.ofGroup(metalake, groupName);
    Assertions.assertEquals(
        Joiner.on(".")
            .join(
                metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.GROUP_SCHEMA_NAME, groupName),
        nameIdentifier.toString());
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> NameIdentifierUtil.ofGroup(null, groupName));
  }

  @Test
  void testOfRole() {
    String roleName = "roleA";
    String metalake = "demo_metalake";

    NameIdentifier nameIdentifier = NameIdentifierUtil.ofRole(metalake, roleName);
    Assertions.assertEquals(
        Joiner.on(".")
            .join(metalake, Entity.SYSTEM_CATALOG_RESERVED_NAME, Entity.ROLE_SCHEMA_NAME, roleName),
        nameIdentifier.toString());
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> NameIdentifierUtil.ofRole(null, roleName));
  }

  @Test
  void testBuildNameIdentifier() {
    String metalake = "my_metalake";
    String catalog = "my_catalog";
    String schema = "my_schema";
    String tableName = "users";
    String columnName = "id";
    String userName = "john_doe";

    // Test 1: Build a METALAKE identifier
    Map<Entity.EntityType, String> metalakeEntities = Maps.newHashMap();
    metalakeEntities.put(Entity.EntityType.METALAKE, metalake);
    NameIdentifier metalakeIdent =
        NameIdentifierUtil.buildNameIdentifier(
            Entity.EntityType.METALAKE, metalake, metalakeEntities);
    assertEquals(NameIdentifier.of(metalake), metalakeIdent);
    assertEquals(metalake, metalakeIdent.name());

    // Test 2: Build a CATALOG identifier
    Map<Entity.EntityType, String> catalogEntities = Maps.newHashMap();
    catalogEntities.put(Entity.EntityType.METALAKE, metalake);
    NameIdentifier catalogIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.CATALOG, catalog, catalogEntities);
    assertEquals(NameIdentifier.of(metalake, catalog), catalogIdent);
    assertEquals(catalog, catalogIdent.name());
    assertEquals(1, catalogIdent.namespace().length());

    // Test 3: Build a SCHEMA identifier
    Map<Entity.EntityType, String> schemaEntities = Maps.newHashMap();
    schemaEntities.put(Entity.EntityType.METALAKE, metalake);
    schemaEntities.put(Entity.EntityType.CATALOG, catalog);
    NameIdentifier schemaIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.SCHEMA, schema, schemaEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema), schemaIdent);
    assertEquals(schema, schemaIdent.name());
    assertEquals(2, schemaIdent.namespace().length());

    // Test 4: Build a TABLE identifier
    Map<Entity.EntityType, String> tableEntities = Maps.newHashMap();
    tableEntities.put(Entity.EntityType.METALAKE, metalake);
    tableEntities.put(Entity.EntityType.CATALOG, catalog);
    tableEntities.put(Entity.EntityType.SCHEMA, schema);
    NameIdentifier tableIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.TABLE, tableName, tableEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema, tableName), tableIdent);
    assertEquals(tableName, tableIdent.name());
    assertEquals(3, tableIdent.namespace().length());

    // Test 5: Build a COLUMN identifier
    Map<Entity.EntityType, String> columnEntities = Maps.newHashMap();
    columnEntities.put(Entity.EntityType.METALAKE, metalake);
    columnEntities.put(Entity.EntityType.CATALOG, catalog);
    columnEntities.put(Entity.EntityType.SCHEMA, schema);
    columnEntities.put(Entity.EntityType.TABLE, tableName);
    NameIdentifier columnIdent =
        NameIdentifierUtil.buildNameIdentifier(
            Entity.EntityType.COLUMN, columnName, columnEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema, tableName, columnName), columnIdent);
    assertEquals(columnName, columnIdent.name());
    assertEquals(4, columnIdent.namespace().length());

    // Test 6: Build a USER identifier (virtual namespace type)
    Map<Entity.EntityType, String> userEntities = Maps.newHashMap();
    userEntities.put(Entity.EntityType.METALAKE, metalake);
    NameIdentifier userIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.USER, userName, userEntities);
    NameIdentifier expectedUserIdent = NameIdentifierUtil.ofUser(metalake, userName);
    assertEquals(expectedUserIdent, userIdent);
    assertEquals(userName, userIdent.name());
    // Virtual namespace should have 3 levels: [metalake, "system", "user"]
    assertEquals(3, userIdent.namespace().length());
    assertEquals(metalake, userIdent.namespace().level(0));
    assertEquals(Entity.SYSTEM_CATALOG_RESERVED_NAME, userIdent.namespace().level(1));
    assertEquals(Entity.USER_SCHEMA_NAME, userIdent.namespace().level(2));

    // Test 7: Build a TAG identifier (virtual namespace type)
    String tagName = "sensitive";
    Map<Entity.EntityType, String> tagEntities = Maps.newHashMap();
    tagEntities.put(Entity.EntityType.METALAKE, metalake);
    NameIdentifier tagIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.TAG, tagName, tagEntities);
    NameIdentifier expectedTagIdent = NameIdentifierUtil.ofTag(metalake, tagName);
    assertEquals(expectedTagIdent, tagIdent);
    assertEquals(tagName, tagIdent.name());

    // Test 8: Build a ROLE identifier (virtual namespace type)
    String roleName = "admin";
    Map<Entity.EntityType, String> roleEntities = Maps.newHashMap();
    roleEntities.put(Entity.EntityType.METALAKE, metalake);
    NameIdentifier roleIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.ROLE, roleName, roleEntities);
    NameIdentifier expectedRoleIdent = NameIdentifierUtil.ofRole(metalake, roleName);
    assertEquals(expectedRoleIdent, roleIdent);
    assertEquals(roleName, roleIdent.name());

    // Test 9: Error case - missing parent entity (CATALOG without METALAKE)
    Map<Entity.EntityType, String> invalidEntities = Maps.newHashMap();
    // Missing METALAKE entry - should throw an exception about null or empty identifiers
    Throwable exception1 =
        assertThrows(
            Exception.class,
            () ->
                NameIdentifierUtil.buildNameIdentifier(
                    Entity.EntityType.CATALOG, catalog, invalidEntities));
    // The exception could be about null identifiers or missing parent, both are valid
    assertTrue(
        exception1.getMessage().contains("null")
            || exception1.getMessage().contains("empty")
            || exception1.getMessage().contains("missing parent entity of type"));

    // Test 10: Error case - missing intermediate parent (TABLE without SCHEMA)
    Map<Entity.EntityType, String> missingSchemaEntities = Maps.newHashMap();
    missingSchemaEntities.put(Entity.EntityType.METALAKE, metalake);
    missingSchemaEntities.put(Entity.EntityType.CATALOG, catalog);
    // Missing SCHEMA
    Throwable exception2 =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                NameIdentifierUtil.buildNameIdentifier(
                    Entity.EntityType.TABLE, tableName, missingSchemaEntities));
    assertTrue(exception2.getMessage().contains("missing parent entity of type"));
    assertTrue(exception2.getMessage().contains("SCHEMA"));

    // Test 11: Build a FILESET identifier
    String filesetName = "my_fileset";
    Map<Entity.EntityType, String> filesetEntities = Maps.newHashMap();
    filesetEntities.put(Entity.EntityType.METALAKE, metalake);
    filesetEntities.put(Entity.EntityType.CATALOG, catalog);
    filesetEntities.put(Entity.EntityType.SCHEMA, schema);
    NameIdentifier filesetIdent =
        NameIdentifierUtil.buildNameIdentifier(
            Entity.EntityType.FILESET, filesetName, filesetEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema, filesetName), filesetIdent);
    assertEquals(filesetName, filesetIdent.name());

    // Test 12: Build a TOPIC identifier
    String topicName = "my_topic";
    Map<Entity.EntityType, String> topicEntities = Maps.newHashMap();
    topicEntities.put(Entity.EntityType.METALAKE, metalake);
    topicEntities.put(Entity.EntityType.CATALOG, catalog);
    topicEntities.put(Entity.EntityType.SCHEMA, schema);
    NameIdentifier topicIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.TOPIC, topicName, topicEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema, topicName), topicIdent);
    assertEquals(topicName, topicIdent.name());

    // Test 13: Build a VIEW identifier
    String viewName = "my_view";
    Map<Entity.EntityType, String> viewEntities = Maps.newHashMap();
    viewEntities.put(Entity.EntityType.METALAKE, metalake);
    viewEntities.put(Entity.EntityType.CATALOG, catalog);
    viewEntities.put(Entity.EntityType.SCHEMA, schema);
    NameIdentifier viewIdent =
        NameIdentifierUtil.buildNameIdentifier(Entity.EntityType.VIEW, viewName, viewEntities);
    assertEquals(NameIdentifier.of(metalake, catalog, schema, viewName), viewIdent);
    assertEquals(viewName, viewIdent.name());

    // Test 14: Build a SEMANTIC_MODEL identifier
    String semanticModelName = "my_semantic_model";
    Map<Entity.EntityType, String> semanticModelEntities = Maps.newHashMap();
    semanticModelEntities.put(Entity.EntityType.METALAKE, metalake);
    semanticModelEntities.put(Entity.EntityType.CATALOG, catalog);
    semanticModelEntities.put(Entity.EntityType.SCHEMA, schema);
    NameIdentifier semanticModelIdent =
        NameIdentifierUtil.buildNameIdentifier(
            Entity.EntityType.SEMANTIC_MODEL, semanticModelName, semanticModelEntities);
    assertEquals(
        NameIdentifier.of(metalake, catalog, schema, semanticModelName), semanticModelIdent);
    assertEquals(semanticModelName, semanticModelIdent.name());
  }
}
