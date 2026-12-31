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
package org.apache.gravtitino.catalog.model.integration.test;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.client.GravitinoMetalake;
import org.apache.gravitino.exceptions.ModelAlreadyExistsException;
import org.apache.gravitino.exceptions.ModelVersionAliasesAlreadyExistException;
import org.apache.gravitino.exceptions.NoSuchModelException;
import org.apache.gravitino.exceptions.NoSuchModelVersionException;
import org.apache.gravitino.exceptions.NoSuchModelVersionURINameException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.integration.test.util.BaseIT;
import org.apache.gravitino.model.Model;
import org.apache.gravitino.model.ModelCatalog;
import org.apache.gravitino.model.ModelChange;
import org.apache.gravitino.model.ModelVersion;
import org.apache.gravitino.model.ModelVersionChange;
import org.apache.gravitino.utils.RandomNameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ModelCatalogOperationsIT extends BaseIT {

  private final String metalakeName = RandomNameUtils.genRandomName("model_it_metalake");
  private final String catalogName = RandomNameUtils.genRandomName("model_it_catalog");
  private final String schemaName = RandomNameUtils.genRandomName("model_it_schema");

  private GravitinoMetalake gravitinoMetalake;
  private Catalog gravitinoCatalog;

  @BeforeAll
  public void setUp() {
    createMetalake();
    createCatalog();
  }

  @AfterAll
  public void tearDown() {
    gravitinoMetalake.dropCatalog(catalogName, true);
    client.dropMetalake(metalakeName, true);
  }

  @BeforeEach
  public void beforeEach() {
    createSchema();
  }

  @AfterEach
  public void afterEach() {
    dropSchema();
  }

  @Test
  void testExistingCatalogConnectionIsUnsupported() {
    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> gravitinoMetalake.testConnection(catalogName));
  }

  @Test
  public void testRegisterAndGetModel() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    String comment = "comment";
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");

    Model model = gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);
    Assertions.assertEquals(modelName, model.name());
    Assertions.assertEquals(comment, model.comment());
    assertPropertiesEqual(properties, model.properties());

    Model loadModel = gravitinoCatalog.asModelCatalog().getModel(modelIdent);
    Assertions.assertEquals(modelName, loadModel.name());
    Assertions.assertEquals(comment, loadModel.comment());
    assertPropertiesEqual(properties, loadModel.properties());

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelExists(modelIdent));

    // Test register existing model
    Assertions.assertThrows(
        ModelAlreadyExistsException.class,
        () -> gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties));

    // Test register model in a non-existent schema
    NameIdentifier nonExistentSchemaIdent = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertThrows(
        NoSuchSchemaException.class,
        () ->
            gravitinoCatalog
                .asModelCatalog()
                .registerModel(nonExistentSchemaIdent, comment, properties));

    // Test get non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().getModel(nonExistentModelIdent));

    // Test get model from non-existent schema
    NameIdentifier nonExistentModelIdent2 = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().getModel(nonExistentModelIdent2));
  }

  @Test
  public void testRegisterAndListModels() {
    String modelName1 = RandomNameUtils.genRandomName("model1");
    String modelName2 = RandomNameUtils.genRandomName("model2");
    NameIdentifier modelIdent1 = NameIdentifier.of(schemaName, modelName1);
    NameIdentifier modelIdent2 = NameIdentifier.of(schemaName, modelName2);

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent1, null, null);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent2, null, null);

    NameIdentifier[] models =
        gravitinoCatalog.asModelCatalog().listModels(Namespace.of(schemaName));
    Set<NameIdentifier> resultSet = Sets.newHashSet(models);

    Assertions.assertEquals(2, resultSet.size());
    Assertions.assertTrue(resultSet.contains(modelIdent1));
    Assertions.assertTrue(resultSet.contains(modelIdent2));

    // Test delete and list models
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModel(modelIdent1));
    NameIdentifier[] modelsAfterDelete =
        gravitinoCatalog.asModelCatalog().listModels(Namespace.of(schemaName));

    Assertions.assertEquals(1, modelsAfterDelete.length);
    Assertions.assertEquals(modelIdent2, modelsAfterDelete[0]);

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModel(modelIdent2));
    NameIdentifier[] modelsAfterDeleteAll =
        gravitinoCatalog.asModelCatalog().listModels(Namespace.of(schemaName));

    Assertions.assertEquals(0, modelsAfterDeleteAll.length);

    // Test list models from non-existent schema
    Assertions.assertThrows(
        NoSuchSchemaException.class,
        () -> gravitinoCatalog.asModelCatalog().listModels(Namespace.of("non_existent_schema")));
  }

  @Test
  public void testRegisterAndDeleteModel() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModel(modelIdent));
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().modelExists(modelIdent));
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().deleteModel(modelIdent));

    // Test delete non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().deleteModel(nonExistentModelIdent));

    // Test delete model from non-existent schema
    NameIdentifier nonExistentSchemaIdent = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().deleteModel(nonExistentSchemaIdent));
  }

  @Test
  public void testLinkAndGerModelVersion() {
    String modelName = RandomNameUtils.genRandomName("model1");
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", new String[] {"alias1"}, "comment", properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias1");

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));

    ModelVersion modelVersion1 = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion1.version());
    Assertions.assertEquals("uri", modelVersion1.uri());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersion1.aliases());
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, 0));

    // Test link a version to a non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertThrows(
        NoSuchModelException.class,
        () ->
            gravitinoCatalog
                .asModelCatalog()
                .linkModelVersion(
                    nonExistentModelIdent, "uri", new String[] {"alias1"}, "comment", properties));

    // Test link a version using existing alias
    Assertions.assertThrows(
        ModelVersionAliasesAlreadyExistException.class,
        () ->
            gravitinoCatalog
                .asModelCatalog()
                .linkModelVersion(
                    modelIdent, "uri", new String[] {"alias1"}, "comment", properties));

    // Test get non-existent model version
    Assertions.assertThrows(
        NoSuchModelVersionException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "non_existent_alias"));
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "non_existent_alias"));

    Assertions.assertThrows(
        NoSuchModelVersionException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 1));
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, 1));
  }

  @Test
  public void testLinkAndDeleteModelVersions() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri1", new String[] {"alias1"}, "comment1", null);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri2", new String[] {"alias2"}, "comment2", null);

    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, "alias1"));
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 0));

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 1));
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias2"));
    Assertions.assertFalse(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 1));

    // Test delete non-existent model version
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, "non_existent_alias"));

    // Test delete model version of non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().deleteModelVersion(nonExistentModelIdent, "alias1"));

    // Test delete model version of non-existent schema
    NameIdentifier nonExistentSchemaIdent = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertFalse(
        gravitinoCatalog.asModelCatalog().deleteModelVersion(nonExistentSchemaIdent, "alias1"));
  }

  @Test
  public void testLinkAndListModelVersions() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri1", new String[] {"alias1"}, "comment1", null);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri2", new String[] {"alias2"}, "comment2", null);

    int[] modelVersions = gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent);
    Set<Integer> resultSet = Arrays.stream(modelVersions).boxed().collect(Collectors.toSet());

    Assertions.assertEquals(2, resultSet.size());
    Assertions.assertTrue(resultSet.contains(0));
    Assertions.assertTrue(resultSet.contains(1));

    // Test list model versions of non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().listModelVersions(nonExistentModelIdent));

    // Test list model versions of non-existent schema
    NameIdentifier nonExistentSchemaIdent = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().listModelVersions(nonExistentSchemaIdent));

    // Test delete and list model versions
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 1));
    int[] modelVersionsAfterDelete =
        gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent);

    Assertions.assertEquals(1, modelVersionsAfterDelete.length);
    Assertions.assertEquals(0, modelVersionsAfterDelete[0]);

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 0));
    int[] modelVersionsAfterDeleteAll =
        gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent);

    Assertions.assertEquals(0, modelVersionsAfterDeleteAll.length);
  }

  @Test
  public void testLinkAndListModelVersionInfos() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri1", new String[] {"alias1"}, "comment1", null);

    ModelVersion[] modelVersions =
        gravitinoCatalog.asModelCatalog().listModelVersionInfos(modelIdent);
    Assertions.assertEquals(1, modelVersions.length);
    Assertions.assertEquals(0, modelVersions[0].version());
    Assertions.assertEquals("uri1", modelVersions[0].uri());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersions[0].aliases());
    Assertions.assertEquals("comment1", modelVersions[0].comment());
    assertPropertiesEqual(Collections.emptyMap(), modelVersions[0].properties());
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));

    // Test list model versions info of non-existent model
    NameIdentifier nonExistentModelIdent = NameIdentifier.of(schemaName, "non_existent_model");
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().listModelVersionInfos(nonExistentModelIdent));

    // Test list model versions info of non-existent schema
    NameIdentifier nonExistentSchemaIdent = NameIdentifier.of("non_existent_schema", modelName);
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().listModelVersionInfos(nonExistentSchemaIdent));

    // Test delete and list model versions info
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 0));
    ModelVersion[] modelVersionsAfterDelete =
        gravitinoCatalog.asModelCatalog().listModelVersionInfos(modelIdent);
    Assertions.assertEquals(0, modelVersionsAfterDelete.length);
  }

  @Test
  public void testLinkModelVersionWithMultipleUris() {
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);
    Map<String, String> uris = ImmutableMap.of("n1", "u1", "n2", "u2");
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uris, new String[] {"alias1"}, "comment1", null);

    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, 0));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));

    // Test get model version
    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals(uris, modelVersion.uris());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersion.aliases());
    Assertions.assertEquals("comment1", modelVersion.comment());
    assertPropertiesEqual(Collections.emptyMap(), modelVersion.properties());

    // Test list model versions
    int[] modelVersions = gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent);
    Set<Integer> resultSet = Arrays.stream(modelVersions).boxed().collect(Collectors.toSet());
    Assertions.assertEquals(1, resultSet.size());
    Assertions.assertTrue(resultSet.contains(0));

    // Test list model version infos
    ModelVersion[] modelVersionInfos =
        gravitinoCatalog.asModelCatalog().listModelVersionInfos(modelIdent);
    Assertions.assertEquals(1, modelVersionInfos.length);
    Assertions.assertEquals(0, modelVersionInfos[0].version());
    Assertions.assertEquals(uris, modelVersionInfos[0].uris());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersionInfos[0].aliases());
    Assertions.assertEquals("comment1", modelVersionInfos[0].comment());
    assertPropertiesEqual(Collections.emptyMap(), modelVersionInfos[0].properties());

    // Test delete and list model versions info
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().deleteModelVersion(modelIdent, 0));
    int[] modelVersionsAfterDelete =
        gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent);
    Assertions.assertEquals(0, modelVersionsAfterDelete.length);
  }

  @Test
  void testLinkAndUpdateModelVersionComment() {
    String modelName = RandomNameUtils.genRandomName("model1");
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    String versionNewComment = "new comment";

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", new String[] {"alias1"}, "comment", properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange updateComment = ModelVersionChange.updateComment(versionNewComment);
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, updateComment);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(versionNewComment, updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionCommentViaAlias() {
    String modelName = RandomNameUtils.genRandomName("model1");
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    String aliasNewComment = "new comment";

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", new String[] {"alias1"}, "comment", properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias1");
    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(new String[] {"alias1"}, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange updateComment = ModelVersionChange.updateComment(aliasNewComment);
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, "alias1", updateComment);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(aliasNewComment, updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());
  }

  @Test
  public void testRegisterAndRenameModel() {
    String comment = "comment";
    String modelName = RandomNameUtils.genRandomName("alter_name_model");
    String newName = RandomNameUtils.genRandomName("new_name");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> properties = ImmutableMap.of("owner", "data-team");

    Model createdModel =
        gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);

    ModelChange updateName = ModelChange.rename(newName);
    Model alteredModel = gravitinoCatalog.asModelCatalog().alterModel(modelIdent, updateName);

    Assertions.assertEquals(newName, alteredModel.name());
    Assertions.assertEquals(createdModel.properties(), alteredModel.properties());
    Assertions.assertEquals(createdModel.comment(), alteredModel.comment());

    NameIdentifier nonExistIdent = NameIdentifier.of(schemaName, "non_exist_model");
    Assertions.assertThrows(
        NoSuchModelException.class,
        () -> gravitinoCatalog.asModelCatalog().alterModel(nonExistIdent, updateName));

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            gravitinoCatalog
                .asModelCatalog()
                .alterModel(NameIdentifier.of(schemaName, null), updateName));

    // reload model and check name
    Model reloadedModel =
        gravitinoCatalog
            .asModelCatalog()
            .getModel(NameIdentifier.of(modelIdent.namespace(), newName));
    Assertions.assertEquals(newName, reloadedModel.name());
    Assertions.assertEquals(createdModel.properties(), reloadedModel.properties());
    Assertions.assertEquals(createdModel.comment(), reloadedModel.comment());
  }

  @Test
  void testRegisterAndAddModelProperty() {
    String comment = "comment";
    String modelName = RandomNameUtils.genRandomName("alter_name_model");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> properties = ImmutableMap.of("owner", "data-team", "key1", "val1");
    Map<String, String> newProperties =
        ImmutableMap.of("owner", "data-team", "key1", "val1", "key2", "val2");

    Model createdModel =
        gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);

    ModelChange addProperty = ModelChange.setProperty("key2", "val2");
    Model alteredModel = gravitinoCatalog.asModelCatalog().alterModel(modelIdent, addProperty);

    Assertions.assertEquals(modelName, alteredModel.name());
    Assertions.assertNotEquals(createdModel.properties(), alteredModel.properties());
    assertPropertiesEqual(newProperties, alteredModel.properties());
    Assertions.assertEquals(createdModel.comment(), alteredModel.comment());

    // reload model and check properties
    Model reloadedModel = gravitinoCatalog.asModelCatalog().getModel(modelIdent);
    Assertions.assertEquals(modelName, reloadedModel.name());
    Assertions.assertNotEquals(createdModel.properties(), reloadedModel.properties());
    assertPropertiesEqual(newProperties, reloadedModel.properties());
    Assertions.assertEquals(createdModel.comment(), reloadedModel.comment());
  }

  @Test
  void testRegisterAndUpdateModelProperty() {
    String comment = "comment";
    String modelName = RandomNameUtils.genRandomName("alter_name_model");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> properties = ImmutableMap.of("owner", "data-team", "key1", "val1");
    Map<String, String> newProperties = ImmutableMap.of("owner", "data-team", "key1", "val3");

    Model createdModel =
        gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);
    ModelChange addProperty = ModelChange.setProperty("key1", "val3");
    Model alteredModel = gravitinoCatalog.asModelCatalog().alterModel(modelIdent, addProperty);

    Assertions.assertEquals(modelName, alteredModel.name());
    assertPropertiesEqual(newProperties, alteredModel.properties());
    Assertions.assertEquals(createdModel.comment(), alteredModel.comment());

    // reload model and check properties
    Model reloadedModel = gravitinoCatalog.asModelCatalog().getModel(modelIdent);
    Assertions.assertEquals(modelName, reloadedModel.name());
    assertPropertiesEqual(newProperties, reloadedModel.properties());
    Assertions.assertEquals(createdModel.comment(), reloadedModel.comment());
  }

  @Test
  void testRegisterAndRemoveModelProperty() {
    String comment = "comment";
    String modelName = RandomNameUtils.genRandomName("alter_name_model");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> properties = ImmutableMap.of("owner", "data-team", "key1", "val1");
    Map<String, String> newProperties = ImmutableMap.of("owner", "data-team");

    Model createdModel =
        gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);
    ModelChange addProperty = ModelChange.removeProperty("key1");
    Model alteredModel = gravitinoCatalog.asModelCatalog().alterModel(modelIdent, addProperty);

    Assertions.assertEquals(modelName, alteredModel.name());
    assertPropertiesEqual(newProperties, alteredModel.properties());
    Assertions.assertEquals(createdModel.comment(), alteredModel.comment());

    // reload model and check properties
    Model reloadedModel = gravitinoCatalog.asModelCatalog().getModel(modelIdent);
    Assertions.assertEquals(modelName, reloadedModel.name());
    assertPropertiesEqual(newProperties, reloadedModel.properties());
    Assertions.assertEquals(createdModel.comment(), reloadedModel.comment());
  }

  @Test
  void testRegisterAndUpdateModelComment() {
    String comment = "comment";
    String newComment = "new comment";
    String modelName = RandomNameUtils.genRandomName("alter_name_model");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> properties = ImmutableMap.of("owner", "data-team", "key1", "val1");

    Model createdModel =
        gravitinoCatalog.asModelCatalog().registerModel(modelIdent, comment, properties);
    ModelChange change = ModelChange.updateComment(newComment);
    Model alteredModel = gravitinoCatalog.asModelCatalog().alterModel(modelIdent, change);

    Assertions.assertEquals(createdModel.name(), alteredModel.name());
    Assertions.assertEquals(createdModel.properties(), alteredModel.properties());
    Assertions.assertEquals(newComment, alteredModel.comment());

    // reload model and check comment
    Model reloadedModel = gravitinoCatalog.asModelCatalog().getModel(modelIdent);
    Assertions.assertEquals(createdModel.name(), reloadedModel.name());
    Assertions.assertEquals(createdModel.properties(), reloadedModel.properties());
    Assertions.assertEquals(newComment, reloadedModel.comment());
  }

  @Test
  void testLinkAndSetModelVersionProperties() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> newProperties =
        ImmutableMap.of("key1", "new value", "key2", "val2", "key3", "val3");

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange[] changes = {
      ModelVersionChange.setProperty("key1", "new value"),
      ModelVersionChange.setProperty("key3", "val3")
    };
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, changes);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    assertPropertiesEqual(newProperties, updatedModelVersion.properties());

    // reload model version and check properties
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    assertPropertiesEqual(newProperties, reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndSetModelVersionPropertiesByAlias() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> newProperties =
        ImmutableMap.of("key1", "new value", "key2", "val2", "key3", "val3");

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange[] changes = {
      ModelVersionChange.setProperty("key1", "new value"),
      ModelVersionChange.setProperty("key3", "val3")
    };
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, aliases[0], changes);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    assertPropertiesEqual(newProperties, updatedModelVersion.properties());

    // reload model version and check properties
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    assertPropertiesEqual(newProperties, reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionUri() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    String uri = "s3://bucket/path/to/model.zip";
    String newUri = "s3://bucket/path/to/new_model.zip";
    String versionComment = "comment";

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uri, aliases, versionComment, properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals(uri, modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals(versionComment, modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange updateUriChange = ModelVersionChange.updateUri(newUri);
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, updateUriChange);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(newUri, updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    // reload model version and check uri
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(newUri, reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionUriWithMultipleUris() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    Map<String, String> uris = ImmutableMap.of("n1", "u1");
    String versionComment = "comment";

    // create and link model version
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uris, aliases, versionComment, properties);
    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals(uris, modelVersion.uris());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals(versionComment, modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    // Test update uri
    Map<String, String> updatedUris = ImmutableMap.of("n1", "u1-1");
    ModelVersionChange updateUriChange = ModelVersionChange.updateUri("n1", "u1-1");
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, updateUriChange);
    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(updatedUris, updatedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(updatedUris, reloadedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());

    // Test add uri
    updatedUris = ImmutableMap.of("n1", "u1-1", "n2", "u2");
    ModelVersionChange addUriChange = ModelVersionChange.addUri("n2", "u2");
    updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, addUriChange);
    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(updatedUris, updatedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    reloadedModelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(updatedUris, reloadedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());

    // Test remove uri
    updatedUris = ImmutableMap.of("n2", "u2");
    ModelVersionChange removeUriChange = ModelVersionChange.removeUri("n1");
    updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, removeUriChange);
    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(updatedUris, updatedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    reloadedModelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(updatedUris, reloadedModelVersion.uris());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionUriByAlias() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    String uri = "s3://bucket/path/to/model.zip";
    String newUri = "s3://bucket/path/to/new_model.zip";
    String versionComment = "comment";

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uri, aliases, versionComment, properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals(uri, modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals(versionComment, modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange updateUriChange = ModelVersionChange.updateUri(newUri);
    ModelVersion updatedModelVersion =
        gravitinoCatalog
            .asModelCatalog()
            .alterModelVersion(modelIdent, aliases[0], updateUriChange);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(newUri, updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    // reload model version and check uri
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(newUri, reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndRemoveModelVersionProperties() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> newProperties = ImmutableMap.of("key2", "val2");

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange change = ModelVersionChange.removeProperty("key1");
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, change);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    assertPropertiesEqual(newProperties, updatedModelVersion.properties());

    // reload model version and check properties
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    assertPropertiesEqual(newProperties, reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndRemoveModelVersionPropertiesByAlias() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    Map<String, String> newProperties = ImmutableMap.of("key2", "val2");

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange change = ModelVersionChange.removeProperty("key1");
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, aliases[0], change);

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    assertPropertiesEqual(newProperties, updatedModelVersion.properties());

    // reload model version and check properties
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, aliases[0]);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(modelVersion.aliases(), reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    assertPropertiesEqual(newProperties, reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionAliases() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1", "alias2"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange change =
        ModelVersionChange.updateAliases(
            new String[] {"alias1", "alias3"}, new String[] {"alias1", "alias2"});
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, change);
    String[] newAliases = {"alias1", "alias3"};

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(newAliases, updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    // reload model version and check aliases
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(newAliases, reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());
  }

  @Test
  void testLinkAndUpdateModelVersionAliasesByAlias() {
    String modelName = RandomNameUtils.genRandomName("model1");
    String[] aliases = {"alias1", "alias2"};
    Map<String, String> properties = ImmutableMap.of("key1", "val1", "key2", "val2");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", aliases, "comment", properties);

    ModelVersion modelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias1");

    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals("uri", modelVersion.uri());
    Assertions.assertArrayEquals(aliases, modelVersion.aliases());
    Assertions.assertEquals("comment", modelVersion.comment());
    assertPropertiesEqual(properties, modelVersion.properties());

    ModelVersionChange change =
        ModelVersionChange.updateAliases(
            new String[] {"alias1", "alias3"}, new String[] {"alias1", "alias2"});
    ModelVersion updatedModelVersion =
        gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, "alias1", change);
    String[] newAliases = {"alias1", "alias3"};

    Assertions.assertEquals(modelVersion.version(), updatedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), updatedModelVersion.uri());
    Assertions.assertArrayEquals(newAliases, updatedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), updatedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), updatedModelVersion.properties());

    // reload model version and check aliases
    Assertions.assertThrows(
        NoSuchModelVersionException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias2"));
    Assertions.assertDoesNotThrow(
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias1"));
    Assertions.assertDoesNotThrow(
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias3"));
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias3");

    Assertions.assertEquals(modelVersion.version(), reloadedModelVersion.version());
    Assertions.assertEquals(modelVersion.uri(), reloadedModelVersion.uri());
    Assertions.assertArrayEquals(newAliases, reloadedModelVersion.aliases());
    Assertions.assertEquals(modelVersion.comment(), reloadedModelVersion.comment());
    Assertions.assertEquals(modelVersion.properties(), reloadedModelVersion.properties());
  }

  @Test
  void testUpdateModelVersionAliasesHeldByAnotherVersion() {
    NameIdentifier modelIdent =
        NameIdentifier.of(schemaName, RandomNameUtils.genRandomName("model1"));
    ModelCatalog modelCatalog = gravitinoCatalog.asModelCatalog();
    modelCatalog.registerModel(modelIdent, null, null);
    modelCatalog.linkModelVersion(modelIdent, "uri0", new String[] {"production"}, "comment", null);
    modelCatalog.linkModelVersion(modelIdent, "uri1", new String[] {"candidate"}, "comment", null);

    // Adding an alias held by version 0 is rejected, by version number and by alias.
    ModelVersionChange addAlias =
        ModelVersionChange.updateAliases(new String[] {"production"}, new String[] {});
    ModelVersionAliasesAlreadyExistException exception =
        Assertions.assertThrows(
            ModelVersionAliasesAlreadyExistException.class,
            () -> modelCatalog.alterModelVersion(modelIdent, 1, addAlias));
    Assertions.assertTrue(exception.getMessage().contains("[production]"), exception.getMessage());
    Assertions.assertThrows(
        ModelVersionAliasesAlreadyExistException.class,
        () -> modelCatalog.alterModelVersion(modelIdent, "candidate", addAlias));

    // Neither version is changed by the rejected updates.
    Assertions.assertArrayEquals(
        new String[] {"production"}, modelCatalog.getModelVersion(modelIdent, 0).aliases());
    Assertions.assertArrayEquals(
        new String[] {"candidate"}, modelCatalog.getModelVersion(modelIdent, 1).aliases());

    // The alias can be added after it is removed from version 0.
    modelCatalog.alterModelVersion(
        modelIdent,
        0,
        ModelVersionChange.updateAliases(new String[] {}, new String[] {"production"}));
    modelCatalog.alterModelVersion(modelIdent, 1, addAlias);
    Assertions.assertEquals(1, modelCatalog.getModelVersion(modelIdent, "production").version());
    Assertions.assertEquals(0, modelCatalog.getModelVersion(modelIdent, 0).aliases().length);
  }

  @Test
  void testLinkAndUpdateModelVersionAliasesFromEmpty() {
    // Regression test for https://github.com/apache/gravitino/issues/9727:
    // updating aliases on a model version that was linked without any aliases must not throw.
    String modelName = RandomNameUtils.genRandomName("model1");
    Map<String, String> properties = ImmutableMap.of("key1", "val1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);

    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    // Link a model version with NO aliases
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", new String[] {}, "comment", properties);

    ModelVersion modelVersion = gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertEquals(0, modelVersion.version());
    Assertions.assertEquals(0, modelVersion.aliases().length);

    // Now add aliases to the version that previously had none — must not throw
    ModelVersionChange change =
        ModelVersionChange.updateAliases(new String[] {"alias1", "alias2"}, new String[] {});
    ModelVersion updatedModelVersion =
        Assertions.assertDoesNotThrow(
            () -> gravitinoCatalog.asModelCatalog().alterModelVersion(modelIdent, 0, change));

    String[] expectedAliases = {"alias1", "alias2"};
    Assertions.assertEquals(0, updatedModelVersion.version());
    Assertions.assertArrayEquals(expectedAliases, updatedModelVersion.aliases());

    // Reload and verify aliases are persisted
    ModelVersion reloadedModelVersion =
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0);
    Assertions.assertArrayEquals(expectedAliases, reloadedModelVersion.aliases());

    // Verify lookups by alias now work
    Assertions.assertDoesNotThrow(
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias1"));
    Assertions.assertDoesNotThrow(
        () -> gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, "alias2"));
  }

  @Test
  public void testGetModelVersionUri() {
    // Test get model version without default uri name
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);
    Map<String, String> uris = ImmutableMap.of("n1", "u1", "n2", "u2");
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uris, new String[] {"alias1"}, "comment1", null);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, 0));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, 0, "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, 0, "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, 0, "n3"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, 0, null));

    // Test get model version with default uri name
    String modelName1 = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent1 = NameIdentifier.of(schemaName, modelName1);
    Map<String, String> modelProperties =
        ImmutableMap.of(ModelVersion.PROPERTY_DEFAULT_URI_NAME, "n1");
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent1, null, modelProperties);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent1, uris, new String[] {"alias2"}, "comment1", null);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, 0));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, "alias2"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 0, "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 0, "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 0, "n3"));
    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 0, null));

    Map<String, String> modelVersionProperties =
        ImmutableMap.of(ModelVersion.PROPERTY_DEFAULT_URI_NAME, "n2");
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(
            modelIdent1, uris, new String[] {"alias3"}, "comment1", modelVersionProperties);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, 1));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, "alias3"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 1, "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 1, "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 1, "n3"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, 1, null));
  }

  @Test
  public void testGetModelVersionUriByAlias() {
    // Test get model version without default uri name
    String modelName = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);
    Map<String, String> uris = ImmutableMap.of("n1", "u1", "n2", "u2");
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, uris, new String[] {"alias1"}, "comment1", null);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, 0));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent, "alias1"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, "alias1", "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, "alias1", "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, "alias1", "n3"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent, "alias1", null));

    // Test get model version with default uri name
    String modelName1 = RandomNameUtils.genRandomName("model1");
    NameIdentifier modelIdent1 = NameIdentifier.of(schemaName, modelName1);
    Map<String, String> modelProperties =
        ImmutableMap.of(ModelVersion.PROPERTY_DEFAULT_URI_NAME, "n1");
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent1, null, modelProperties);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent1, uris, new String[] {"alias2"}, "comment1", null);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, 0));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, "alias2"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias2", "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias2", "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias2", "n3"));
    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias2", null));

    Map<String, String> modelVersionProperties =
        ImmutableMap.of(ModelVersion.PROPERTY_DEFAULT_URI_NAME, "n2");
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(
            modelIdent1, uris, new String[] {"alias3"}, "comment1", modelVersionProperties);
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, 1));
    Assertions.assertTrue(
        gravitinoCatalog.asModelCatalog().modelVersionExists(modelIdent1, "alias3"));

    Assertions.assertEquals(
        "u1", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias3", "n1"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias3", "n2"));
    Assertions.assertThrows(
        NoSuchModelVersionURINameException.class,
        () -> gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias3", "n3"));
    Assertions.assertEquals(
        "u2", gravitinoCatalog.asModelCatalog().getModelVersionUri(modelIdent1, "alias3", null));
  }

  @Test
  public void testRenameModelWithIllegalName() {
    String modelName = RandomNameUtils.genRandomName("model_rename_spec");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    String tooLongName = "m".repeat(65);
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                gravitinoCatalog
                    .asModelCatalog()
                    .alterModel(modelIdent, ModelChange.rename(tooLongName)));
    String expectedMessage =
        "The MODEL name must not exceed 64 characters. Illegal name: " + tooLongName;
    Assertions.assertTrue(e.getMessage().contains(expectedMessage), e.getMessage());
    Assertions.assertTrue(gravitinoCatalog.asModelCatalog().modelExists(modelIdent));
  }

  @Test
  public void testModelVersionAliasLength() {
    String modelName = RandomNameUtils.genRandomName("model_alias_length");
    NameIdentifier modelIdent = NameIdentifier.of(schemaName, modelName);
    gravitinoCatalog.asModelCatalog().registerModel(modelIdent, null, null);

    String tooLongAlias = StringUtils.repeat("a", 129);
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                gravitinoCatalog
                    .asModelCatalog()
                    .linkModelVersion(
                        modelIdent, "uri", new String[] {tooLongAlias}, "comment", null));
    Assertions.assertTrue(
        e.getMessage().contains("The alias of the model version must not exceed 128 characters"),
        e.getMessage());
    Assertions.assertEquals(
        0, gravitinoCatalog.asModelCatalog().listModelVersions(modelIdent).length);

    String maxLengthAlias = StringUtils.repeat("a", 128);
    gravitinoCatalog
        .asModelCatalog()
        .linkModelVersion(modelIdent, "uri", new String[] {maxLengthAlias}, "comment", null);
    Assertions.assertArrayEquals(
        new String[] {maxLengthAlias},
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0).aliases());

    e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                gravitinoCatalog
                    .asModelCatalog()
                    .alterModelVersion(
                        modelIdent,
                        0,
                        ModelVersionChange.updateAliases(new String[] {tooLongAlias}, null)));
    Assertions.assertTrue(
        e.getMessage().contains("The alias of the model version must not exceed 128 characters"),
        e.getMessage());
    Assertions.assertArrayEquals(
        new String[] {maxLengthAlias},
        gravitinoCatalog.asModelCatalog().getModelVersion(modelIdent, 0).aliases());
  }

  private static void assertPropertiesEqual(
      Map<String, String> expectedUserProps, Map<String, String> actual) {
    Assertions.assertFalse(actual.containsKey(StringIdentifier.ID_KEY));
    Assertions.assertEquals(expectedUserProps, actual);
  }

  private void createMetalake() {
    GravitinoMetalake[] gravitinoMetalakes = client.listMetalakes();
    Assertions.assertEquals(0, gravitinoMetalakes.length);

    client.createMetalake(metalakeName, "comment", Collections.emptyMap());
    GravitinoMetalake loadMetalake = client.loadMetalake(metalakeName);
    Assertions.assertEquals(metalakeName, loadMetalake.name());

    gravitinoMetalake = loadMetalake;
  }

  private void createCatalog() {
    gravitinoMetalake.createCatalog(catalogName, Catalog.Type.MODEL, "comment", ImmutableMap.of());
    gravitinoCatalog = gravitinoMetalake.loadCatalog(catalogName);
  }

  private void createSchema() {
    Map<String, String> properties = Maps.newHashMap();
    properties.put("key1", "val1");
    properties.put("key2", "val2");
    String comment = "comment";

    gravitinoCatalog.asSchemas().createSchema(schemaName, comment, properties);
    Schema loadSchema = gravitinoCatalog.asSchemas().loadSchema(schemaName);
    Assertions.assertEquals(schemaName, loadSchema.name());
    Assertions.assertEquals(comment, loadSchema.comment());
    Assertions.assertEquals("val1", loadSchema.properties().get("key1"));
    Assertions.assertEquals("val2", loadSchema.properties().get("key2"));
  }

  private void dropSchema() {
    gravitinoCatalog.asSchemas().dropSchema(schemaName, true);
  }
}
