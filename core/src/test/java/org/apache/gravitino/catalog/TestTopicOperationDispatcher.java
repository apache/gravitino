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
package org.apache.gravitino.catalog;

import static org.apache.gravitino.Configs.TREE_LOCK_CLEAN_INTERVAL;
import static org.apache.gravitino.Configs.TREE_LOCK_MAX_NODE_IN_MEMORY;
import static org.apache.gravitino.Configs.TREE_LOCK_MIN_NODE_IN_MEMORY;
import static org.apache.gravitino.Entity.EntityType.SCHEMA;
import static org.apache.gravitino.Entity.EntityType.TOPIC;
import static org.apache.gravitino.StringIdentifier.ID_KEY;
import static org.apache.gravitino.TestBasePropertiesMetadata.COMMENT_KEY;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY1;
import static org.apache.gravitino.TestCatalog.PROPERTY_KEY5_PREFIX;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityFieldLimits;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.TestCatalog;
import org.apache.gravitino.auth.AuthConstants;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.connector.TestCatalogOperations;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.lock.LockManager;
import org.apache.gravitino.lock.LockType;
import org.apache.gravitino.messaging.Topic;
import org.apache.gravitino.messaging.TopicChange;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.TopicEntity;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class TestTopicOperationDispatcher extends TestOperationDispatcher {

  static SchemaOperationDispatcher schemaOperationDispatcher;
  static TopicOperationDispatcher topicOperationDispatcher;

  @BeforeAll
  public static void initialize() throws IOException, IllegalAccessException {
    schemaOperationDispatcher =
        new SchemaOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);
    topicOperationDispatcher =
        new TopicOperationDispatcher(catalogManager, entityStore, idGenerator, secretManager);

    Config config = mock(Config.class);
    doReturn(100000L).when(config).get(TREE_LOCK_MAX_NODE_IN_MEMORY);
    doReturn(1000L).when(config).get(TREE_LOCK_MIN_NODE_IN_MEMORY);
    doReturn(36000L).when(config).get(TREE_LOCK_CLEAN_INTERVAL);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "lockManager", new LockManager(config), true);
    FieldUtils.writeField(
        GravitinoEnv.getInstance(), "internalSchemaDispatcher", schemaOperationDispatcher, true);
  }

  @Test
  public void testCreateAndListTopics() {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema121");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);

    NameIdentifier topicIdent1 = NameIdentifier.of(topicNs, "topic1");
    Topic topic1 = topicOperationDispatcher.createTopic(topicIdent1, "comment", null, props);
    Assertions.assertEquals("topic1", topic1.name());
    Assertions.assertEquals("comment", topic1.comment());
    testProperties(props, topic1.properties());

    NameIdentifier[] idents = topicOperationDispatcher.listTopics(topicNs);
    Assertions.assertEquals(1, idents.length);
    Assertions.assertEquals(topicIdent1, idents[0]);

    Map<String, String> illegalProps = ImmutableMap.of("k2", "v2");
    testPropertyException(
        () -> topicOperationDispatcher.createTopic(topicIdent1, "comment", null, illegalProps),
        "Properties or property prefixes are required and must be set");

    Map<String, String> illegalProps2 =
        ImmutableMap.of(PROPERTY_KEY1, "v1", PROPERTY_KEY5_PREFIX + "1", "value1", ID_KEY, "test");
    testPropertyException(
        () -> topicOperationDispatcher.createTopic(topicIdent1, "comment", null, illegalProps2),
        "Properties or property prefixes are reserved and cannot be set",
        "gravitino.identifier");
  }

  @Test
  public void testCreateAndLoadTopic() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema131");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);

    NameIdentifier topicIdent1 = NameIdentifier.of(topicNs, "topic11");
    Topic topic1 = topicOperationDispatcher.createTopic(topicIdent1, "comment", null, props);
    Assertions.assertEquals("topic11", topic1.name());
    Assertions.assertEquals("comment", topic1.comment());
    testProperties(props, topic1.properties());

    Topic loadedTopic1 = topicOperationDispatcher.loadTopic(topicIdent1);
    Assertions.assertEquals(topic1.name(), loadedTopic1.name());
    Assertions.assertEquals(topic1.comment(), loadedTopic1.comment());
    testProperties(props, loadedTopic1.properties());
    // Audit info is gotten from the entity store
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, loadedTopic1.auditInfo().creator());

    // Case 2: Test if the topic entity is not found in the entity store
    reset(entityStore);
    entityStore.delete(topicIdent1, Entity.EntityType.TOPIC);
    entityStore.delete(NameIdentifier.of(topicNs.levels()), SCHEMA);
    doThrow(new NoSuchEntityException(""))
        .when(entityStore)
        .get(any(), eq(Entity.EntityType.TOPIC), any());
    Topic loadedTopic2 = topicOperationDispatcher.loadTopic(topicIdent1);
    // Succeed to import the topic entity
    Assertions.assertTrue(entityStore.exists(topicIdent1, Entity.EntityType.TOPIC));
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(topicNs.levels()), SCHEMA));
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", loadedTopic2.auditInfo().creator());

    // Case 3: Test if the entity store is failed to get the topic entity
    reset(entityStore);
    entityStore.delete(topicIdent1, Entity.EntityType.TOPIC);
    entityStore.delete(NameIdentifier.of(topicNs.levels()), SCHEMA);
    doThrow(new IOException()).when(entityStore).get(any(), eq(Entity.EntityType.TOPIC), any());
    Topic loadedTopic3 = topicOperationDispatcher.loadTopic(topicIdent1);
    // Succeed to import the topic entity
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(topicNs.levels()), SCHEMA));
    Assertions.assertTrue(entityStore.exists(topicIdent1, Entity.EntityType.TOPIC));
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", loadedTopic3.auditInfo().creator());

    // Case 4: Test if the topic entity is not matched
    reset(entityStore);
    TopicEntity unmatchedEntity =
        TopicEntity.builder()
            .withId(1L)
            .withName("topic11")
            .withNamespace(topicNs)
            .withAuditInfo(
                AuditInfo.builder().withCreator("gravitino").withCreateTime(Instant.now()).build())
            .build();
    doReturn(unmatchedEntity).when(entityStore).get(any(), eq(Entity.EntityType.TOPIC), any());
    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> topicOperationDispatcher.loadTopic(topicIdent1));
    Assertions.assertTrue(exception.getMessage().contains("topic " + topicIdent1));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("metadata-only unregister of an individual external topic"));
    Assertions.assertTrue(exception.getMessage().contains("catalog-specific recovery guidance"));
    verify(entityStore).put(any(TopicEntity.class), eq(false));
    reset(entityStore);
    TopicEntity topicEntity =
        entityStore.get(topicIdent1, Entity.EntityType.TOPIC, TopicEntity.class);
    Assertions.assertEquals("test", topicEntity.auditInfo().creator());
  }

  @Test
  public void testConcurrentImportTopicReusesExistingEntity() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_topic_concurrent_import");
    NameIdentifier schemaIdent = NameIdentifier.of(topicNs.levels());
    schemaOperationDispatcher.createSchema(
        schemaIdent, "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic_concurrent_import");
    createTopicForLockTest(topicIdent);
    TopicEntity importedTopicEntity = entityStore.get(topicIdent, TOPIC, TopicEntity.class);

    reset(entityStore);
    doThrow(new NoSuchEntityException("mock error"))
        .doThrow(new NoSuchEntityException("mock error"))
        .doReturn(importedTopicEntity)
        .when(entityStore)
        .get(any(), eq(TOPIC), any());
    doThrow(new EntityAlreadyExistsException("mock conflict"))
        .when(entityStore)
        .put(any(TopicEntity.class), eq(false));

    Topic loadedTopic =
        Assertions.assertDoesNotThrow(() -> topicOperationDispatcher.loadTopic(topicIdent));
    Assertions.assertEquals(topicIdent.name(), loadedTopic.name());
  }

  @Test
  void testImportTopicAfterRegistrationDeletionReusesIdentifier() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_reimport_topic_identifier");
    NameIdentifier schemaIdent = NameIdentifier.of(topicNs.levels());
    schemaOperationDispatcher.createSchema(
        schemaIdent, "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic_reimport_identifier");
    createTopicForLockTest(topicIdent);
    TopicEntity topicEntity = entityStore.get(topicIdent, TOPIC, TopicEntity.class);
    entityStore.delete(topicIdent, TOPIC);

    reset(entityStore);
    Assertions.assertDoesNotThrow(() -> topicOperationDispatcher.loadTopic(topicIdent));
    Assertions.assertEquals(
        topicEntity.id(), entityStore.get(topicIdent, TOPIC, TopicEntity.class).id());
    verify(entityStore).put(any(TopicEntity.class), eq(false));
  }

  @Test
  public void testCreateAndAlterTopic() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema141");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);

    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic21");
    Topic topic = topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);

    TopicChange[] changes =
        new TopicChange[] {TopicChange.setProperty("k3", "v3"), TopicChange.removeProperty("k1")};

    Topic alteredTopic = topicOperationDispatcher.alterTopic(topicIdent, changes);
    Assertions.assertEquals(topic.name(), alteredTopic.name());
    Assertions.assertEquals(topic.comment(), alteredTopic.comment());
    Map<String, String> expectedProps = ImmutableMap.of("k2", "v2", "k3", "v3");
    testProperties(expectedProps, alteredTopic.properties());
    // Audit info is gotten from gravitino entity store
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, alteredTopic.auditInfo().creator());
    Assertions.assertEquals(AuthConstants.ANONYMOUS_USER, alteredTopic.auditInfo().lastModifier());

    // Case 2: Test if the topic entity is not found in the entity store
    reset(entityStore);
    doThrow(new NoSuchEntityException("")).when(entityStore).update(any(), any(), any(), any());
    Topic alteredTopic2 = topicOperationDispatcher.alterTopic(topicIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTopic2.auditInfo().creator());
    Assertions.assertEquals("test", alteredTopic2.auditInfo().lastModifier());

    // Case 3: Test if the entity store is failed to update the topic entity
    reset(entityStore);
    doThrow(new IOException()).when(entityStore).update(any(), any(), any(), any());
    Topic alteredTopic3 = topicOperationDispatcher.alterTopic(topicIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTopic3.auditInfo().creator());
    Assertions.assertEquals("test", alteredTopic3.auditInfo().lastModifier());

    // Case 4: Test if the topic entity is not matched
    reset(entityStore);
    TopicEntity unmatchedEntity =
        TopicEntity.builder()
            .withId(1L)
            .withName("topic21")
            .withNamespace(topicNs)
            .withAuditInfo(
                AuditInfo.builder().withCreator("gravitino").withCreateTime(Instant.now()).build())
            .build();
    doReturn(unmatchedEntity).when(entityStore).update(any(), any(), any(), any());
    Topic alteredTopic4 = topicOperationDispatcher.alterTopic(topicIdent, changes);
    // Audit info is gotten from the catalog, not from the entity store
    Assertions.assertEquals("test", alteredTopic4.auditInfo().creator());
    Assertions.assertEquals("test", alteredTopic4.auditInfo().lastModifier());

    // Test immutable topic properties
    TopicChange[] illegalChange =
        new TopicChange[] {TopicChange.setProperty(COMMENT_KEY, "new comment")};
    testPropertyException(
        () -> topicOperationDispatcher.alterTopic(topicIdent, illegalChange),
        "Property comment is immutable or reserved, cannot be set");
  }

  @Test
  public void testCreateAndDropTopic() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema151");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);

    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic31");
    Topic topic = topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    Assertions.assertEquals("topic31", topic.name());
    Assertions.assertEquals("comment", topic.comment());
    testProperties(props, topic.properties());

    boolean dropped = topicOperationDispatcher.dropTopic(topicIdent);
    Assertions.assertTrue(dropped);
    Assertions.assertFalse(topicOperationDispatcher.dropTopic(topicIdent));

    // Test if the entity store is failed to drop the topic entity
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    reset(entityStore);
    doThrow(new IOException()).when(entityStore).delete(any(), any(), anyBoolean());
    Assertions.assertThrows(
        RuntimeException.class, () -> topicOperationDispatcher.dropTopic(topicIdent));

    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    reset(entityStore);
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .delete(any(), any(), anyBoolean(), any(), any());
    Assertions.assertThrows(
        OptimisticLockException.class, () -> topicOperationDispatcher.dropTopic(topicIdent));
  }

  @Test
  public void testImportTopicPropagatesOptimisticLockConflict() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_import_topic_occ");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic_import_occ");
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    entityStore.delete(topicIdent, Entity.EntityType.TOPIC);

    doThrow(new NoSuchEntityException(""))
        .when(entityStore)
        .get(any(), eq(Entity.EntityType.TOPIC), any());
    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .put(any(TopicEntity.class), anyBoolean());
    try {
      Assertions.assertThrows(
          OptimisticLockException.class, () -> topicOperationDispatcher.loadTopic(topicIdent));
    } finally {
      reset(entityStore);
    }
  }

  @Test
  public void testImportTopicRejectsOversizedName() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_import_topic_long_name");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);

    // Create the topic directly in the catalog, as if it was created externally. A Kafka topic name
    // can be longer than the topic_name column of the entity store.
    NameIdentifier topicIdent =
        NameIdentifier.of(topicNs, "t".repeat(EntityFieldLimits.MAX_NAME_LENGTH + 1));
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    ((TestCatalogOperations) testCatalog.ops()).createTopic(topicIdent, "comment", null, props);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> topicOperationDispatcher.loadTopic(topicIdent));
    Assertions.assertEquals(
        "The name of the topic must not exceed 128 characters", exception.getMessage());
    Assertions.assertFalse(entityStore.exists(topicIdent, Entity.EntityType.TOPIC));
  }

  @Test
  public void testDropTopicPropagatesOptimisticLockConflict() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_drop_topic_occ");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    schemaOperationDispatcher.createSchema(NameIdentifier.of(topicNs.levels()), "comment", props);
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic_occ");
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);

    doThrow(new OptimisticLockException("mock conflict"))
        .when(entityStore)
        .delete(any(), any(), anyBoolean());
    try {
      Assertions.assertThrows(
          OptimisticLockException.class, () -> topicOperationDispatcher.dropTopic(topicIdent));
    } finally {
      reset(entityStore);
    }
  }

  @Test
  public void testCreateTopicNeedImportingSchema() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema161");
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic61");
    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    TestCatalog testCatalog =
        (TestCatalog)
            catalogManager.loadCatalogAndWrap(NameIdentifier.of(metalake, catalog)).catalog();
    TestCatalogOperations testCatalogOperations = (TestCatalogOperations) testCatalog.ops();
    testCatalogOperations.createSchema(
        NameIdentifier.of(topicNs.levels()), "", Collections.emptyMap());
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    Assertions.assertTrue(entityStore.exists(NameIdentifier.of(topicNs.levels()), SCHEMA));
    Assertions.assertTrue(entityStore.exists(topicIdent, Entity.EntityType.TOPIC));
  }

  @Test
  public void testCreateAndAlterTopicRejectMaskedPlaceholder() throws IOException {
    Namespace topicNs = Namespace.of(metalake, catalog, "schema_masked_topic");
    NameIdentifier topicIdent = NameIdentifier.of(topicNs, "topic_masked");
    schemaOperationDispatcher.createSchema(
        NameIdentifier.of(topicNs.levels()), "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));

    Map<String, String> createProps =
        ImmutableMap.of("k1", HiddenPropertyMaskUtils.MASKED_VALUE, "k2", "v2");
    testMaskedPlaceholderRejected(
        () -> topicOperationDispatcher.createTopic(topicIdent, "comment", null, createProps), "k1");

    Map<String, String> props = ImmutableMap.of("k1", "v1", "k2", "v2");
    topicOperationDispatcher.createTopic(topicIdent, "comment", null, props);
    testMaskedPlaceholderRejected(
        () ->
            topicOperationDispatcher.alterTopic(
                topicIdent, TopicChange.setProperty("k3", HiddenPropertyMaskUtils.MASKED_VALUE)),
        "k3");
  }

  public static SchemaOperationDispatcher getSchemaOperationDispatcher() {
    return schemaOperationDispatcher;
  }

  public static TopicOperationDispatcher getTopicOperationDispatcher() {
    return topicOperationDispatcher;
  }

  @Test
  public void testCreateTopicRunsConcurrentlyWithCreateTopicOfAnotherTopic() throws Exception {
    NameIdentifier schemaIdent = NameIdentifier.of(metalake, catalog, "schema_topic_lock_1");
    createSchemaForLockTest(schemaIdent);

    // Another in-flight create holds the WRITE lock on its own topic node.
    try (TreeLockTestSupport.HeldLock inFlightCreate =
        TreeLockTestSupport.HeldLock.acquire(
            NameIdentifier.of(metalake, catalog, "schema_topic_lock_1", "other_topic"),
            LockType.WRITE)) {
      TreeLockTestSupport.assertRunsConcurrentlyWith(
          inFlightCreate,
          () ->
              createTopicForLockTest(
                  NameIdentifier.of(metalake, catalog, "schema_topic_lock_1", "topic1")));
    }
  }

  @Test
  public void testCreateTopicWaitsForCreateTopicOfSameName() throws Exception {
    NameIdentifier schemaIdent = NameIdentifier.of(metalake, catalog, "schema_topic_lock_2");
    createSchemaForLockTest(schemaIdent);
    NameIdentifier ident = NameIdentifier.of(metalake, catalog, "schema_topic_lock_2", "topic1");

    TreeLockTestSupport.HeldLock sameNameCreate =
        TreeLockTestSupport.HeldLock.acquire(ident, LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(sameNameCreate, () -> createTopicForLockTest(ident));
  }

  @Test
  public void testCreateTopicWaitsForSchemaWriteLock() throws Exception {
    NameIdentifier schemaIdent = NameIdentifier.of(metalake, catalog, "schema_topic_lock_3");
    createSchemaForLockTest(schemaIdent);

    TreeLockTestSupport.HeldLock schemaWriter =
        TreeLockTestSupport.HeldLock.acquire(schemaIdent, LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(
        schemaWriter,
        () ->
            createTopicForLockTest(
                NameIdentifier.of(metalake, catalog, "schema_topic_lock_3", "topic1")));
  }

  @Test
  public void testCreateTopicWaitsForCatalogWriteLock() throws Exception {
    NameIdentifier schemaIdent = NameIdentifier.of(metalake, catalog, "schema_topic_lock_4");
    createSchemaForLockTest(schemaIdent);

    TreeLockTestSupport.HeldLock catalogWriter =
        TreeLockTestSupport.HeldLock.acquire(NameIdentifier.of(metalake, catalog), LockType.WRITE);
    TreeLockTestSupport.assertWaitsFor(
        catalogWriter,
        () ->
            createTopicForLockTest(
                NameIdentifier.of(metalake, catalog, "schema_topic_lock_4", "topic1")));
  }

  private static void createSchemaForLockTest(NameIdentifier schemaIdent) {
    schemaOperationDispatcher.createSchema(
        schemaIdent, "comment", ImmutableMap.of("k1", "v1", "k2", "v2"));
  }

  private static Topic createTopicForLockTest(NameIdentifier ident) {
    return topicOperationDispatcher.createTopic(
        ident, "comment", null, ImmutableMap.of("k1", "v1", "k2", "v2"));
  }
}
