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
package org.apache.gravitino.storage.relational.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.RelationEdgeTarget;
import org.apache.gravitino.RelationQuery;
import org.apache.gravitino.RelationUpdate;
import org.apache.gravitino.RelationUpdateResult;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchTagException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.FilesetEntity;
import org.apache.gravitino.meta.GenericEntity;
import org.apache.gravitino.meta.ModelEntity;
import org.apache.gravitino.meta.PolicyEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.TagEntity;
import org.apache.gravitino.meta.TopicEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.CatalogMetaMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.CatalogPO;
import org.apache.gravitino.storage.relational.po.MetalakePO;
import org.apache.gravitino.storage.relational.po.TagMetadataObjectRelPO;
import org.apache.gravitino.storage.relational.po.TagPO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.Tag;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.tag.TagValueConstraint;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

public class TestTagMetaService extends TestJDBCBackend {

  private static final String METALAKE_NAME = "metalake_for_tag_meta_service_test";

  private final Map<String, String> props = ImmutableMap.of("k1", "v1");

  /** Verifies missing tags to add fail the whole change, while missing tags to remove do not. */
  @TestTemplate
  public void testAssociateMissingTags() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "missing_tag_catalog");
    TagEntity current = createAssignmentModeTag("current_tag", false);
    TagEntity other = createAssignmentModeTag("other_tag", false);
    TagMetaService service = TagMetaService.getInstance();
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(current.name(), "v")},
        null);

    // The valued (v2) path reports every missing tag once and applies nothing.
    NoSuchTagException valued =
        Assertions.assertThrows(
            NoSuchTagException.class,
            () ->
                service.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new TagValue[] {
                      TagValue.of("missing_a", "x"),
                      TagValue.of("missing_a", "y"),
                      TagValue.of(other.name(), "v"),
                      TagValue.noValue("missing_b")
                    },
                    new TagValue[] {TagValue.of(current.name(), "v")}));
    assertTrue(valued.getMessage().contains("[missing_a, missing_b]"));
    assertEquals(1, countActiveTagRel(current.id()));
    assertEquals(0, countActiveTagRel(other.id()));

    // The valueless (v1) path behaves the same.
    NoSuchTagException valueless =
        Assertions.assertThrows(
            NoSuchTagException.class,
            () ->
                service.associateTagsWithMetadataObject(
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new NameIdentifier[] {
                      other.nameIdentifier(), NameIdentifierUtil.ofTag(METALAKE_NAME, "missing_a")
                    },
                    new NameIdentifier[] {current.nameIdentifier()}));
    assertTrue(valueless.getMessage().contains("[missing_a]"));
    assertEquals(1, countActiveTagRel(current.id()));
    assertEquals(0, countActiveTagRel(other.id()));

    // A missing tag to remove is ignored, and the rest of the change is applied.
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(other.name(), "v")},
        new TagValue[] {TagValue.noValue("missing_a")});
    assertEquals(1, countActiveTagRel(other.id()));
    service.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        null,
        new NameIdentifier[] {
          other.nameIdentifier(), NameIdentifierUtil.ofTag(METALAKE_NAME, "missing_a")
        });
    assertEquals(1, countActiveTagRel(current.id()));
    assertEquals(0, countActiveTagRel(other.id()));

    // A missing tag in both lists cancels out before the check, so the request succeeds.
    TagValue[] missingValue = {TagValue.of("missing_a", "x")};
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(), catalog.type(), missingValue, missingValue);
    NameIdentifier[] missingName = {NameIdentifierUtil.ofTag(METALAKE_NAME, "missing_a")};
    service.associateTagsWithMetadataObject(
        catalog.nameIdentifier(), catalog.type(), missingName, missingName);
    assertEquals(1, countActiveTagRel(current.id()));
  }

  /** Verifies single-value replacement, idempotence, invalid input rollback, and key-only no-op. */
  @TestTemplate
  public void testSingleValueReplacement() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "single_catalog");
    TagEntity tag = createAssignmentModeTag("single_tag", false);
    TagMetaService service = TagMetaService.getInstance();
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.noValue(tag.name())},
        null);
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(tag.name(), "old")},
        null);
    RelationUpdateResult<TagEntity> result =
        service.associateTagValuesWithMetadataObjectWithResult(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.of(tag.name(), "new"), TagValue.of(tag.name(), "new")},
            null,
            null);
    assertAssignmentValues(result.entities().get(0), "new");
    assertChangedValues(result.addedTargets().orElseThrow(), "new");
    assertChangedValues(result.removedTargets().orElseThrow(), "old");
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.associateTagValuesWithMetadataObject(
                catalog.nameIdentifier(),
                catalog.type(),
                new TagValue[] {
                  TagValue.of(tag.name(), "first"), TagValue.of(tag.name(), "second")
                },
                null));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.associateTagValuesWithMetadataObject(
                catalog.nameIdentifier(),
                catalog.type(),
                new TagValue[] {TagValue.of(tag.name(), " bad")},
                null));
    List<TagEntity> unchanged =
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.noValue(tag.name())},
            null);
    assertAssignmentValues(unchanged.get(0), "new");
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
  }

  /** Identical replacement requests remain stable, and mixed new/existing batches never toggle. */
  @TestTemplate
  public void testSingleValueAssignmentRetrySafety() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "retry_catalog");
    TagEntity tag = createAssignmentModeTag("retry_tag", false);
    TagMetaService service = TagMetaService.getInstance();
    TagValue finance = TagValue.of(tag.name(), "finance");
    TagValue risk = TagValue.of(tag.name(), "risk");
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(), catalog.type(), new TagValue[] {risk}, null);
    for (TagValue[] request : new TagValue[][] {{finance, risk}, {risk, finance}}) {
      for (int attempt = 0; attempt < 2; attempt++) {
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                service.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(), catalog.type(), request, null));
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            "risk");
      }
    }
    for (TagValue value : new TagValue[] {finance, risk}) {
      TagValue[] request = {value};
      for (int attempt = 0; attempt < 2; attempt++) {
        RelationUpdateResult<TagEntity> result =
            service.associateTagValuesWithMetadataObjectWithResult(
                catalog.nameIdentifier(), catalog.type(), request, null, null);
        assertAssignmentValues(result.entities().get(0), value.value().orElseThrow());
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            value.value().orElseThrow());
        if (attempt == 1) {
          Assertions.assertEquals(0, result.addedTargets().orElseThrow().length);
          Assertions.assertEquals(0, result.removedTargets().orElseThrow().length);
        }
      }
    }
  }

  /** Each concurrent request reports only changes made under its own tag locks. */
  @TestTemplate
  public void testConcurrentAssignmentChangeAttribution() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "delta_catalog");
    TagEntity first = createAssignmentModeTag("delta_first", false);
    TagEntity second = createAssignmentModeTag("delta_second", false);
    installAssignmentProbe();
    CountDownLatch beforeInsert = new CountDownLatch(1);
    CountDownLatch continueInsert = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<RelationUpdateResult<TagEntity>> a =
          executor.submit(
              () -> {
                AssignmentProbe.BEFORE.set(
                    id -> {
                      if (id.endsWith(".batchInsertTagMetadataObjectRels")) {
                        beforeInsert.countDown();
                        await(continueInsert);
                      }
                    });
                try {
                  return TagMetaService.getInstance()
                      .associateTagValuesWithMetadataObjectWithResult(
                          catalog.nameIdentifier(),
                          catalog.type(),
                          new TagValue[] {TagValue.of(first.name(), "a")},
                          null,
                          null);
                } finally {
                  AssignmentProbe.BEFORE.remove();
                }
              });
      Assertions.assertTrue(beforeInsert.await(30, TimeUnit.SECONDS));
      Future<RelationUpdateResult<TagEntity>> b =
          executor.submit(
              () ->
                  TagMetaService.getInstance()
                      .associateTagValuesWithMetadataObjectWithResult(
                          catalog.nameIdentifier(),
                          catalog.type(),
                          new TagValue[] {TagValue.of(second.name(), "b")},
                          null,
                          null));
      RelationUpdateResult<TagEntity> bResult = null;
      if ("h2".equals(backendType)) {
        try {
          bResult = b.get(500, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ignored) {
          // H2 can serialize endpoint share locks; MySQL/PostgreSQL must exercise the overlap.
        }
      } else {
        bResult = b.get(30, TimeUnit.SECONDS);
      }
      continueInsert.countDown();
      RelationUpdateResult<TagEntity> aResult = a.get(30, TimeUnit.SECONDS);
      if (bResult == null) {
        bResult = b.get(30, TimeUnit.SECONDS);
      }
      assertChangedValues(bResult.addedTargets().orElseThrow(), "b");
      Assertions.assertEquals(
          second.nameIdentifier(), bResult.addedTargets().orElseThrow()[0].nameIdentifier());
      assertChangedValues(aResult.addedTargets().orElseThrow(), "a");
      Assertions.assertEquals(
          first.nameIdentifier(), aResult.addedTargets().orElseThrow()[0].nameIdentifier());
      Assertions.assertEquals(0, aResult.removedTargets().orElseThrow().length);
      Assertions.assertEquals(0, bResult.removedTargets().orElseThrow().length);
      TagMetaService service = TagMetaService.getInstance();
      assertAssignmentValues(
          service.getTagForMetadataObject(
              catalog.nameIdentifier(), catalog.type(), first.nameIdentifier()),
          "a");
      assertAssignmentValues(
          service.getTagForMetadataObject(
              catalog.nameIdentifier(), catalog.type(), second.nameIdentifier()),
          "b");
      if (!"h2".equals(backendType)) {
        Assertions.assertEquals(2, aResult.entities().size());
      }
    } finally {
      continueInsert.countDown();
      executor.shutdownNow();
    }
  }

  /** Retirement times remain unique when tag or object deletion follows a restored assignment. */
  @TestTemplate
  public void testReplacementThenCascadeInOneTransaction() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    for (boolean deleteTag : new boolean[] {true, false}) {
      CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "cascade_" + deleteTag);
      TagEntity tag = createAssignmentModeTag("cascade_tag_" + deleteTag, false);
      TagMetaService service = TagMetaService.getInstance();
      service.associateTagValuesWithMetadataObject(
          catalog.nameIdentifier(),
          catalog.type(),
          new TagValue[] {TagValue.of(tag.name(), "A")},
          null);
      SessionUtils.doMultipleWithCommit(
          () -> {
            try {
              for (String value : new String[] {"B", "A"}) {
                service.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new TagValue[] {TagValue.of(tag.name(), value)},
                    null);
              }
              Assertions.assertTrue(
                  deleteTag
                      ? service.deleteTag(tag.nameIdentifier())
                      : backend.delete(catalog.nameIdentifier(), catalog.type(), true));
            } catch (IOException e) {
              throw new UncheckedIOException(e);
            }
          });
      Assertions.assertEquals(0, countActiveTagRel(tag.id()));
      if (deleteTag) {
        Assertions.assertThrows(
            NoSuchEntityException.class, () -> service.getTagByIdentifier(tag.nameIdentifier()));
      } else {
        Assertions.assertEquals(tag.id(), service.getTagByIdentifier(tag.nameIdentifier()).id());
      }
    }
  }

  /**
   * Pins the upgrade rule: valued replay above the cap fails, but singleton replacement repairs it.
   */
  @TestTemplate
  public void testLegacySingleValueOverLimitReplacement() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "over_limit_catalog");
    TagEntity tag = createAssignmentModeTag("over_limit_single", false);
    List<TagMetadataObjectRelPO> rows = new ArrayList<>();
    for (int i = 0; i < 11; i++) {
      rows.add(
          POConverters.initializeTagMetadataObjectRelPOWithVersion(
              tag.id(), catalog.id(), catalog.type().toString(), "old_" + i, AUDIT_INFO));
    }
    SessionUtils.doWithCommit(
        TagMetadataObjectRelMapper.class, mapper -> mapper.batchInsertTagMetadataObjectRels(rows));
    TagMetaService service = TagMetaService.getInstance();
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.associateTagValuesWithMetadataObject(
                catalog.nameIdentifier(),
                catalog.type(),
                new TagValue[] {TagValue.of(tag.name(), "old_0")},
                null));
    Assertions.assertEquals(11, countActiveTagRel(tag.id()));
    for (int attempt = 0; attempt < 2; attempt++) {
      service.associateTagValuesWithMetadataObject(
          catalog.nameIdentifier(),
          catalog.type(),
          new TagValue[] {TagValue.of(tag.name(), "replacement")},
          null);
      assertAssignmentValues(
          service.getTagForMetadataObject(
              catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
          "replacement");
    }
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
  }

  /** Ordinary edits avoid the mode-transition lock while in-place updates remain validated. */
  @TestTemplate
  public void testOrdinaryTagEditAvoidsModeLock() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagEntity tag = createAssignmentModeTag("ordinary_edit", false);
    installAssignmentProbe();
    List<String> queries = new ArrayList<>();
    AssignmentProbe.BEFORE.set(queries::add);
    try {
      TagMetaService.getInstance()
          .updateTag(
              tag.nameIdentifier(),
              (TagEntity old) -> {
                old.properties().put("owner", "team");
                return old;
              });
      Assertions.assertTrue(
          queries.stream().noneMatch(id -> id.endsWith(".selectTagByTagIdForUpdate")));
      queries.clear();
      TagMetaService.getInstance()
          .updateTag(
              tag.nameIdentifier(),
              (TagEntity old) -> {
                old.properties().put(Tag.PROPERTY_MULTI_VALUE, "true");
                return old;
              });
      Assertions.assertEquals(
          1, queries.stream().filter(id -> id.endsWith(".selectTagByTagIdForUpdate")).count());
    } finally {
      AssignmentProbe.BEFORE.remove();
    }
    Assertions.assertEquals(
        "team",
        TagMetaService.getInstance()
            .getTagByIdentifier(tag.nameIdentifier())
            .properties()
            .get("owner"));
  }

  /** Preserves upgrade replays and requires excess historical values to be removed first. */
  @TestTemplate
  public void testLegacyAssignmentModeUpgrade() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "legacy_catalog");
    TagMetaService service = TagMetaService.getInstance();
    for (int count : new int[] {2, 11}) {
      TagEntity tag =
          TagEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName("legacy_" + count)
              .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
              .withProperties(props)
              .withAuditInfo(AUDIT_INFO)
              .build();
      service.insertTag(tag, false);
      List<TagMetadataObjectRelPO> rows = new ArrayList<>();
      String[] values = new String[count];
      for (int i = 0; i < count; i++) {
        values[i] = "value_" + i;
        rows.add(
            POConverters.initializeTagMetadataObjectRelPOWithVersion(
                tag.id(), catalog.id(), catalog.type().toString(), values[i], AUDIT_INFO));
      }
      SessionUtils.doWithCommit(
          TagMetadataObjectRelMapper.class,
          mapper -> mapper.batchInsertTagMetadataObjectRels(rows));
      TagValue[] replay = {TagValue.of(tag.name(), values[0])};
      if (count <= Tag.MAX_ASSIGNMENT_VALUES) {
        assertAssignmentValues(
            service
                .associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(), catalog.type(), replay, null)
                .stream()
                .filter(t -> t.name().equals(tag.name()))
                .findFirst()
                .orElseThrow(),
            values);
        TagValue[] allReplays =
            Arrays.stream(values)
                .map(value -> TagValue.of(tag.name(), value))
                .toArray(TagValue[]::new);
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), allReplays, null);
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            values);
        TagValue[] mixed = {TagValue.of(tag.name(), "new"), replay[0]};
        for (int attempt = 0; attempt < 2; attempt++) {
          Assertions.assertThrows(
              IllegalArgumentException.class,
              () ->
                  service.associateTagValuesWithMetadataObject(
                      catalog.nameIdentifier(), catalog.type(), mixed, null));
          assertAssignmentValues(
              service.getTagForMetadataObject(
                  catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
              values);
        }
        TagValue[] replacement = {TagValue.of(tag.name(), "new")};
        for (int attempt = 0; attempt < 2; attempt++) {
          service.associateTagValuesWithMetadataObject(
              catalog.nameIdentifier(), catalog.type(), replacement, null);
        }
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            "new");
      } else {
        service.associateTagsWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new NameIdentifier[] {tag.nameIdentifier()},
            null);
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            values);
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.noValue(tag.name())},
            null);
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            values);
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                service.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(), catalog.type(), replay, null));
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                service.updateTag(
                    tag.nameIdentifier(),
                    (TagEntity old) -> {
                      old.properties().put(Tag.PROPERTY_MULTI_VALUE, "true");
                      return old;
                    }));
        Assertions.assertEquals(count, countActiveTagRel(tag.id()));
        Assertions.assertFalse(
            service
                .getTagByIdentifier(tag.nameIdentifier())
                .properties()
                .containsKey(Tag.PROPERTY_MULTI_VALUE));
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            null,
            new TagValue[] {TagValue.of(tag.name(), values[10])});
        service.updateTag(
            tag.nameIdentifier(),
            (TagEntity old) -> {
              old.properties().put(Tag.PROPERTY_MULTI_VALUE, "true");
              return old;
            });
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), replay, null);
        Assertions.assertEquals(10, countActiveTagRel(tag.id()));
      }
    }
  }

  /** Replacing the same pair repeatedly in one outer transaction preserves soft-delete history. */
  @TestTemplate
  public void testRepeatedReplacementInOneTransaction() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "repeated_catalog");
    TagEntity tag = createAssignmentModeTag("repeated_tag", false);
    TagMetaService service = TagMetaService.getInstance();
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(tag.name(), "A")},
        null);
    SessionUtils.doMultipleWithCommit(
        () -> {
          try {
            for (String value : new String[] {"B", "A", "B"}) {
              service.associateTagValuesWithMetadataObject(
                  catalog.nameIdentifier(),
                  catalog.type(),
                  new TagValue[] {TagValue.of(tag.name(), value)},
                  null);
            }
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        });
    assertAssignmentValues(
        service.getTagForMetadataObject(
            catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
        "B");
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
  }

  /** Verifies the cap is per object and checks final distinct values after removals atomically. */
  @TestTemplate
  public void testMultiValueAssignmentLimit() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "multi_catalog");
    TagEntity tag = createAssignmentModeTag("multi_tag", true);
    TagEntity other = createAssignmentModeTag("other_tag", false);
    TagMetaService service = TagMetaService.getInstance();
    TagValue[] initial = new TagValue[10];
    for (int i = 0; i < initial.length; i++) {
      initial[i] = TagValue.of(tag.name(), "value_" + i);
    }
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(), catalog.type(), initial, null);
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(other.name(), "keep")},
        null);
    Assertions.assertEquals(10, countActiveTagRel(tag.id()));
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {initial[0], initial[0], TagValue.noValue(tag.name())},
        null);
    Assertions.assertEquals(10, countActiveTagRel(tag.id()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.associateTagValuesWithMetadataObject(
                catalog.nameIdentifier(),
                catalog.type(),
                new TagValue[] {
                  TagValue.of(other.name(), "changed"), TagValue.of(tag.name(), "eleventh")
                },
                new TagValue[] {TagValue.of(other.name(), "keep")}));
    List<TagEntity> stored =
        service.listTagsForMetadataObject(catalog.nameIdentifier(), catalog.type());
    assertAssignmentValues(
        stored.stream().filter(t -> t.name().equals(other.name())).findFirst().orElseThrow(),
        "keep");
    Assertions.assertEquals(10, countActiveTagRel(tag.id()));
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.of(tag.name(), "replacement")},
        new TagValue[] {initial[0]});
    Assertions.assertEquals(10, countActiveTagRel(tag.id()));
    CatalogEntity second = createAndInsertCatalog(METALAKE_NAME, "another_catalog");
    service.associateTagValuesWithMetadataObject(
        second.nameIdentifier(), second.type(), initial, null);
    Assertions.assertEquals(20, countActiveTagRel(tag.id()));
  }

  /** Verifies two writers cannot take a nine-value assignment above the ten-value limit. */
  @TestTemplate
  public void testConcurrentMultiValueLimit() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "race_catalog");
    TagEntity tag = createAssignmentModeTag("race_tag", true);
    TagMetaService service = TagMetaService.getInstance();
    TagValue[] initial = new TagValue[9];
    for (int i = 0; i < initial.length; i++) {
      initial[i] = TagValue.of(tag.name(), "value_" + i);
    }
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(), catalog.type(), initial, null);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<Boolean>> results = new ArrayList<>();
      for (String value : new String[] {"one", "two"}) {
        results.add(
            pool.submit(
                () -> {
                  ready.countDown();
                  Assertions.assertTrue(start.await(30, TimeUnit.SECONDS));
                  try {
                    service.associateTagValuesWithMetadataObject(
                        catalog.nameIdentifier(),
                        catalog.type(),
                        new TagValue[] {TagValue.of(tag.name(), value)},
                        null);
                    return true;
                  } catch (IllegalArgumentException expected) {
                    return false;
                  }
                }));
      }
      Assertions.assertTrue(ready.await(30, TimeUnit.SECONDS));
      start.countDown();
      int successes = 0;
      for (Future<Boolean> result : results) {
        if (result.get(30, TimeUnit.SECONDS)) {
          successes++;
        }
      }
      Assertions.assertEquals(1, successes);
      Assertions.assertEquals(10, countActiveTagRel(tag.id()));
    } finally {
      start.countDown();
      pool.shutdownNow();
    }
  }

  /** Verifies direct storage overwrites and updates cannot disable an enabled tag mode. */
  @TestTemplate
  public void testAssignmentModeStorageValidation() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagEntity tag = createAssignmentModeTag("permanent_tag", true);
    TagEntity disabled =
        TagEntity.builder()
            .withId(tag.id())
            .withName(tag.name())
            .withNamespace(tag.namespace())
            .withProperties(ImmutableMap.of(Tag.PROPERTY_MULTI_VALUE, "false"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService service = TagMetaService.getInstance();
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> service.insertTag(disabled, true));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> service.updateTag(tag.nameIdentifier(), (TagEntity ignored) -> disabled));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.updateTag(
                tag.nameIdentifier(),
                (TagEntity mutable) -> {
                  mutable.properties().put(Tag.PROPERTY_MULTI_VALUE, "false");
                  return mutable;
                }));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            service.updateTag(
                tag.nameIdentifier(),
                (TagEntity mutable) -> {
                  mutable.properties().remove(Tag.PROPERTY_MULTI_VALUE);
                  return mutable;
                }));
    Assertions.assertEquals(
        "true",
        service
            .getTagByIdentifier(tag.nameIdentifier())
            .properties()
            .get(Tag.PROPERTY_MULTI_VALUE));
  }

  /** Removal matches exact stored strings, independently of database space-padding rules. */
  @TestTemplate
  public void testExactAssignmentRemovalAndDelta() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "exact_removal_catalog");
    TagMetaService service = TagMetaService.getInstance();
    for (boolean multiValue : new boolean[] {false, true}) {
      TagEntity tag = createAssignmentModeTag("exact_removal_" + multiValue, multiValue);
      service.associateTagValuesWithMetadataObject(
          catalog.nameIdentifier(),
          catalog.type(),
          new TagValue[] {TagValue.of(tag.name(), "risk")},
          null);
      for (String missing : new String[] {"risk ", "risk  ", "risk\t", "Risk"}) {
        RelationUpdateResult<TagEntity> result =
            service.associateTagValuesWithMetadataObjectWithResult(
                catalog.nameIdentifier(),
                catalog.type(),
                null,
                new TagValue[] {TagValue.of(tag.name(), missing)},
                null);
        Assertions.assertEquals(0, result.addedTargets().orElseThrow().length);
        Assertions.assertEquals(0, result.removedTargets().orElseThrow().length);
        assertAssignmentValues(result.entities().get(0), "risk");
        assertAssignmentValues(
            service.getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
            "risk");
        Assertions.assertEquals(1, countActiveTagRel(tag.id()));
      }
      RelationUpdateResult<TagEntity> removed =
          service.associateTagValuesWithMetadataObjectWithResult(
              catalog.nameIdentifier(),
              catalog.type(),
              null,
              new TagValue[] {TagValue.of(tag.name(), "risk")},
              null);
      assertChangedValues(removed.removedTargets().orElseThrow(), "risk");
      Assertions.assertTrue(removed.entities().isEmpty());
      Assertions.assertEquals(0, countActiveTagRel(tag.id()));

      // Legacy padded values remain readable and removable, but must match exactly too.
      SessionUtils.doWithCommit(
          TagMetadataObjectRelMapper.class,
          mapper ->
              mapper.batchInsertTagMetadataObjectRels(
                  List.of(
                      POConverters.initializeTagMetadataObjectRelPOWithVersion(
                          tag.id(),
                          catalog.id(),
                          catalog.type().toString(),
                          "risk ",
                          AUDIT_INFO))));
      RelationUpdateResult<TagEntity> noMatch =
          service.associateTagValuesWithMetadataObjectWithResult(
              catalog.nameIdentifier(),
              catalog.type(),
              null,
              new TagValue[] {TagValue.of(tag.name(), "risk")},
              null);
      Assertions.assertEquals(0, noMatch.removedTargets().orElseThrow().length);
      assertAssignmentValues(
          service.getTagForMetadataObject(
              catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
          "risk ");
      RelationUpdateResult<TagEntity> legacyRemoved =
          service.associateTagValuesWithMetadataObjectWithResult(
              catalog.nameIdentifier(),
              catalog.type(),
              null,
              new TagValue[] {TagValue.of(tag.name(), "risk ")},
              null);
      assertChangedValues(legacyRemoved.removedTargets().orElseThrow(), "risk ");
      Assertions.assertTrue(legacyRemoved.entities().isEmpty());
      Assertions.assertEquals(0, countActiveTagRel(tag.id()));
    }
  }

  /** Reads and removes a legacy stored assignment while rejecting the same value in new adds. */
  @TestTemplate
  public void testLegacyTagAssignmentCanBeRemoved() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "legacy_assignment");
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("legacy_stage")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService.getInstance().insertTag(tag, false);
    SessionUtils.doWithCommit(
        TagMetadataObjectRelMapper.class,
        mapper ->
            mapper.batchInsertTagMetadataObjectRels(
                List.of(
                    POConverters.initializeTagMetadataObjectRelPOWithVersion(
                        tag.id(), catalog.id(), catalog.type().toString(), "risk ", AUDIT_INFO))));
    assertAssignmentValues(
        TagMetaService.getInstance()
            .getTagForMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tag.nameIdentifier()),
        "risk ");

    RelationEdgeTarget legacy =
        RelationEdgeTarget.of(tag.nameIdentifier(), Entity.EntityType.TAG, "risk ");
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            backend.updateEntityRelations(
                RelationUpdate.of(
                    SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new RelationEdgeTarget[] {legacy},
                    new RelationEdgeTarget[0])));
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
    backend.updateEntityRelations(
        RelationUpdate.of(
            SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
            catalog.nameIdentifier(),
            catalog.type(),
            new RelationEdgeTarget[0],
            new RelationEdgeTarget[] {legacy}));
    Assertions.assertEquals(0, countActiveTagRel(tag.id()));
  }

  /** Verifies membership lookups against live stored tags and object lifecycles. */
  @TestTemplate
  public void testMetadataObjectLookupByStableTagId() throws IOException {
    BaseMetalake metalake =
        createBaseMakeLake(RandomIdGenerator.INSTANCE.nextId(), METALAKE_NAME, AUDIT_INFO);
    backend.insert(metalake, false);
    CatalogEntity catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME),
            "catalog",
            AUDIT_INFO);
    backend.insert(catalog, false);
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("dept")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withProperties(ImmutableMap.of(Tag.PROPERTY_MULTI_VALUE, "true"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(tag, false);
    TagMetaService service = TagMetaService.getInstance();
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        Entity.EntityType.CATALOG,
        new TagValue[] {TagValue.of("dept", "Finance"), TagValue.of("dept", "finance")},
        new TagValue[0]);
    assertEquals(
        1, service.listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), null).size());
    assertEquals(
        1,
        service.listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), "Finance").size());
    assertEquals(
        1,
        service.listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), "finance").size());
    assertTrue(
        service
            .listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), "FINANCE")
            .isEmpty());
    assertTrue(service.listAssociatedMetadataObjectsForTagId("other", tag.id(), null).isEmpty());
    List<GenericEntity> objects =
        backend.listEntitiesByRelation(RelationQuery.forTagId(METALAKE_NAME, tag.id(), null));
    assertEquals(catalog.id(), objects.get(0).id());
    // Put the live ID in the second batch alongside IDs that no longer resolve.
    List<Long> ids = new ArrayList<>();
    for (long missing = -500; missing < 0; missing++) {
      ids.add(missing);
    }
    ids.add(catalog.id());
    List<TagEntity> directTags =
        backend
            .listDirectTagsByObjectIds(METALAKE_NAME, MetadataObject.Type.CATALOG, ids)
            .get(catalog.id());
    assertEquals(1, directTags.size());
    assertEquals(tag.id(), directTags.get(0).id());
    assertEquals(
        Set.of("Finance", "finance"), Set.of(directTags.get(0).assignment().get().values()));
    assertTrue(
        backend.listDirectTagsByObjectIds("other", MetadataObject.Type.CATALOG, ids).isEmpty());
    assertTrue(
        backend.listDirectTagsByObjectIds(METALAKE_NAME, MetadataObject.Type.TABLE, ids).isEmpty());
    backend.delete(tag.nameIdentifier(), Entity.EntityType.TAG, false);
    TagEntity recreated =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("dept")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withProperties(ImmutableMap.of())
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(recreated, false);
    service.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        Entity.EntityType.CATALOG,
        new TagValue[] {TagValue.of("dept", "finance")},
        new TagValue[0]);
    assertTrue(
        service.listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), null).isEmpty());
    assertTrue(
        service
            .listAssociatedMetadataObjectsForTagId(METALAKE_NAME, tag.id(), "finance")
            .isEmpty());
    assertEquals(
        1,
        service.listAssociatedMetadataObjectsForTagId(METALAKE_NAME, recreated.id(), null).size());
  }

  /** Legacy dotted object names remain readable by single and batch relation queries. */
  @TestTemplate
  public void testReadTagsForLegacyDottedNames() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagEntity tag = createAndInsertTagEntity("legacy.tag", "", METALAKE_NAME);
    PolicyEntity policy =
        createPolicy(
            RandomIdGenerator.INSTANCE.nextId(),
            NamespaceUtil.ofPolicy(METALAKE_NAME),
            "legacy.policy",
            AUDIT_INFO);
    backend.insert(policy, false);
    TagMetaService service = TagMetaService.getInstance();
    Map<NameIdentifier, Entity.EntityType> objects =
        Map.of(
            tag.nameIdentifier(), Entity.EntityType.TAG,
            policy.nameIdentifier(), Entity.EntityType.POLICY);
    for (Map.Entry<NameIdentifier, Entity.EntityType> object : objects.entrySet()) {
      assertTrue(service.listTagsForMetadataObject(object.getKey(), object.getValue()).isEmpty());
      assertTrue(
          service
              .listTagsForMetadataObjects(List.of(object.getKey()), object.getValue())
              .isEmpty());
      Assertions.assertThrows(
          NoSuchEntityException.class,
          () ->
              service.getTagForMetadataObject(
                  object.getKey(), object.getValue(), tag.nameIdentifier()));
    }
  }

  /** Verifies a deleted ID is rejected permanently instead of producing a retryable conflict. */
  @TestTemplate
  public void testOverwriteRejectsDeletedTagId() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("deleted_tag_id")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService service = TagMetaService.getInstance();
    service.insertTag(tag, false);
    assertTrue(service.deleteTag(tag.nameIdentifier()));
    EntityAlreadyExistsException failure =
        Assertions.assertThrows(
            EntityAlreadyExistsException.class, () -> service.insertTag(tag, true));
    assertTrue(failure.getMessage().contains("use a new ID"));
    Assertions.assertThrows(
        NoSuchEntityException.class, () -> service.getTagByIdentifier(tag.nameIdentifier()));
    TagEntity replacement =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(tag.name())
            .withNamespace(tag.namespace())
            .withAuditInfo(AUDIT_INFO)
            .build();
    service.insertTag(replacement, true);
    assertEquals(replacement.id(), service.getTagByIdentifier(tag.nameIdentifier()).id());
  }

  /** Verifies an assignment ignores tags dropped or renamed after they were resolved by name. */
  @TestTemplate
  public void testAssignmentLockSkipsTagsDroppedOrRenamedAfterResolution() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService service = TagMetaService.getInstance();
    List<TagPO> observed = new ArrayList<>();
    for (String name : List.of("kept_tag", "dropped_tag", "renamed_tag")) {
      TagEntity tag =
          TagEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName(name)
              .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
              .withAuditInfo(AUDIT_INFO)
              .build();
      service.insertTag(tag, false);
      observed.add(
          SessionUtils.getWithoutCommit(
              TagMetaMapper.class, mapper -> mapper.selectTagByTagIdForUpdate(tag.id())));
    }

    // Both changes commit after the assignment resolved the names but before it locks the rows.
    assertTrue(service.deleteTag(NameIdentifierUtil.ofTag(METALAKE_NAME, "dropped_tag")));
    service.updateTag(
        NameIdentifierUtil.ofTag(METALAKE_NAME, "renamed_tag"),
        tag ->
            TagEntity.builder()
                .withId(tag.id())
                .withName("renamed_tag_new")
                .withNamespace(tag.namespace())
                .withAuditInfo(AUDIT_INFO)
                .build());

    List<TagPO> locked =
        SessionUtils.doWithCommitAndFetchResult(
            TagMetaMapper.class, ignored -> TagMetaService.lockTagsForAssignment(observed));
    assertEquals(
        List.of("kept_tag"), locked.stream().map(TagPO::getTagName).collect(Collectors.toList()));
  }

  /** Verifies first-time overwrites either serialize or report a retryable insert conflict. */
  @TestTemplate
  public void testConcurrentOverwriteOfMissingTag() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    TagEntity first =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_first_overwrite")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagEntity second =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(first.name())
            .withNamespace(first.namespace())
            .withComment("second overwrite")
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService service = TagMetaService.getInstance();
    CountDownLatch firstWritten = new CountDownLatch(1);
    CountDownLatch allowCommit = new CountDownLatch(1);
    CountDownLatch secondStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> firstResult =
        executor.submit(
            () -> {
              SessionUtils.beginTransaction();
              try {
                service.insertTag(first, true);
                firstWritten.countDown();
                await(allowCommit);
                SessionUtils.commitTransaction();
                return null;
              } catch (Throwable failure) {
                SessionUtils.rollbackTransaction();
                return failure;
              }
            });
    try {
      assertTrue(firstWritten.await(30, TimeUnit.SECONDS));
      Future<Throwable> secondResult =
          executor.submit(
              () -> {
                secondStarted.countDown();
                try {
                  service.insertTag(second, true);
                  return null;
                } catch (Throwable failure) {
                  return failure;
                }
              });
      assertTrue(secondStarted.await(30, TimeUnit.SECONDS));
      Assertions.assertThrows(
          TimeoutException.class, () -> secondResult.get(500, TimeUnit.MILLISECONDS));
      allowCommit.countDown();
      Assertions.assertNull(firstResult.get(30, TimeUnit.SECONDS));
      Throwable failure = secondResult.get(30, TimeUnit.SECONDS);
      if (failure != null) {
        assertTrue(
            failure instanceof OptimisticLockException, () -> "Unexpected failure: " + failure);
        assertEquals(first.id(), service.getTagByIdentifier(first.nameIdentifier()).id());
        Assertions.assertNull(
            SessionUtils.getWithoutCommit(
                TagMetaMapper.class, mapper -> mapper.selectTagByTagId(second.id())));
        service.insertTag(second, true);
      }
      TagEntity stored = service.getTagByIdentifier(first.nameIdentifier());
      assertEquals(first.id(), stored.id());
      assertEquals("second overwrite", stored.comment());
      TagPO storedPO =
          SessionUtils.getWithoutCommit(
              TagMetaMapper.class, mapper -> mapper.selectTagByTagId(first.id()));
      assertEquals(2L, storedPO.getCurrentVersion().longValue());
      Assertions.assertNull(
          SessionUtils.getWithoutCommit(
              TagMetaMapper.class, mapper -> mapper.selectTagByTagId(second.id())));
    } finally {
      allowCommit.countDown();
      executor.shutdownNow();
    }
  }

  @TestTemplate
  public void testMetaLifeCycleFromCreationToDeletion() throws IOException {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE_NAME);
    String anotherMetalakeName = METALAKE_NAME + "_another";
    BaseMetalake anotherMetaLake = createAndInsertMakeLake(anotherMetalakeName);

    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag")
            .withNamespace(NamespaceUtil.ofTag(metalake.name()))
            .withComment("tag comment")
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(tag, false);

    TagEntity anotherTagEntity =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("another-tag")
            .withNamespace(NamespaceUtil.ofTag(anotherMetaLake.name()))
            .withComment("another-tag comment")
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(anotherTagEntity, false);

    TagEntity tagEntity = backend.get(tag.nameIdentifier(), Entity.EntityType.TAG);
    assertEquals(tag, tagEntity);
    List<TagEntity> tags = backend.list(tag.namespace(), Entity.EntityType.TAG, true);
    assertTrue(tags.contains(tag));
    assertEquals(1, tags.size());

    // meta data soft delete
    backend.delete(metalake.nameIdentifier(), Entity.EntityType.METALAKE, true);

    // check existence after soft delete
    assertFalse(backend.exists(tag.nameIdentifier(), Entity.EntityType.TAG));
    assertTrue(backend.exists(anotherTagEntity.nameIdentifier(), Entity.EntityType.TAG));
    assertTrue(legacyRecordExistsInDB(tag.id(), Entity.EntityType.TAG));

    // meta data hard delete
    for (Entity.EntityType entityType : Entity.EntityType.values()) {
      backend.hardDeleteLegacyData(entityType, Instant.now().toEpochMilli() + 1000);
    }
    assertFalse(legacyRecordExistsInDB(tag.id(), Entity.EntityType.TAG));
  }

  @TestTemplate
  public void testInsertAndGetTagByIdentifier() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    // Test no tag entity.
    TagMetaService tagMetaService = TagMetaService.getInstance();
    Exception excep =
        Assertions.assertThrows(
            NoSuchEntityException.class,
            () ->
                tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1")));
    Assertions.assertEquals("No such tag entity: tag1", excep.getMessage());

    // Test get tag entity
    TagEntity tagEntity =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity, false);

    TagEntity resultTagEntity =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"));
    Assertions.assertEquals(tagEntity, resultTagEntity);

    // Test with null comment and properties.
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag2")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();

    tagMetaService.insertTag(tagEntity1, false);
    TagEntity resultTagEntity1 =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));
    Assertions.assertEquals(tagEntity1, resultTagEntity1);
    Assertions.assertNull(resultTagEntity1.comment());
    Assertions.assertNull(resultTagEntity1.properties());

    // Test insert with overwrite.
    TagEntity tagEntity2 =
        TagEntity.builder()
            .withId(tagEntity1.id())
            .withName("tag3")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();

    Assertions.assertThrows(Exception.class, () -> tagMetaService.insertTag(tagEntity2, false));

    tagMetaService.insertTag(tagEntity2, true);

    TagEntity resultTagEntity2 =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag3"));
    Assertions.assertEquals(tagEntity2, resultTagEntity2);
  }

  @TestTemplate
  public void testUpdateTagCommentFromNull() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_null_comment")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity, false);

    tagMetaService.updateTag(
        tagEntity.nameIdentifier(),
        entity -> {
          TagEntity tag = (TagEntity) entity;
          return TagEntity.builder()
              .withId(tag.id())
              .withName(tag.name())
              .withNamespace(tag.namespace())
              .withComment("updated tag comment")
              .withProperties(tag.properties())
              .withAuditInfo(tag.auditInfo())
              .build();
        });

    TagEntity updatedTag = tagMetaService.getTagByIdentifier(tagEntity.nameIdentifier());
    Assertions.assertEquals("updated tag comment", updatedTag.comment());
  }

  @TestTemplate
  public void testCreateAndListTags() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);

    TagEntity tagEntity2 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag2")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity2, false);

    List<TagEntity> tagEntities =
        tagMetaService.listTagsByNamespace(NamespaceUtil.ofTag(METALAKE_NAME));
    Assertions.assertEquals(2, tagEntities.size());
    Assertions.assertTrue(tagEntities.contains(tagEntity1));
    Assertions.assertTrue(tagEntities.contains(tagEntity2));
  }

  @TestTemplate
  public void testUpdateTag() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);

    // Update with no tag entity.
    Exception excep =
        Assertions.assertThrows(
            NoSuchEntityException.class,
            () ->
                tagMetaService.updateTag(
                    NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"), tagEntity -> tagEntity));
    Assertions.assertEquals("No such tag entity: tag2", excep.getMessage());

    // Update tag entity.
    TagEntity tagEntity2 =
        TagEntity.builder()
            .withId(tagEntity1.id())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment1")
            .withProperties(ImmutableMap.of("k2", "v2"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagEntity updatedTagEntity =
        tagMetaService.updateTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"), tagEntity -> tagEntity2);
    Assertions.assertEquals(tagEntity2, updatedTagEntity);

    TagEntity loadedTagEntity =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"));
    Assertions.assertEquals(tagEntity2, loadedTagEntity);

    // Update with different id.
    TagEntity tagEntity3 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment1")
            .withProperties(ImmutableMap.of("k2", "v2"))
            .withAuditInfo(AUDIT_INFO)
            .build();

    Exception excep1 =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tagMetaService.updateTag(
                    NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"), tagEntity -> tagEntity3));
    Assertions.assertEquals(
        "The updated tag entity id: "
            + tagEntity3.id()
            + " must have the same id as the old "
            + "entity id "
            + tagEntity2.id(),
        excep1.getMessage());

    TagEntity loadedTagEntity1 =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"));
    Assertions.assertEquals(tagEntity2, loadedTagEntity1);
  }

  @TestTemplate
  public void testTagAlterDeleteAndOverwriteUseMonotonicVersion() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_occ")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);

    TagPO initialPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.selectTagByTagId(tag.id()));
    TagEntity replacement =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(tag.name())
            .withNamespace(tag.namespace())
            .withComment("overwritten")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(replacement, true);
    TagPO overwrittenPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.selectTagByTagId(tag.id()));
    Assertions.assertEquals(tag.id(), overwrittenPO.getTagId().longValue());
    Assertions.assertEquals("overwritten", overwrittenPO.getComment());
    Assertions.assertEquals(
        initialPO.getCurrentVersion() + 1, overwrittenPO.getCurrentVersion().longValue());
    Assertions.assertEquals(overwrittenPO.getCurrentVersion(), overwrittenPO.getLastVersion());

    TagEntity updatedTag = copyTagWithComment(tag, "updated");
    TagPO nextPO = POConverters.updateTagPOWithVersion(overwrittenPO, updatedTag);
    Assertions.assertEquals(
        Integer.valueOf(1),
        SessionUtils.doWithCommitAndFetchResult(
            TagMetaMapper.class, mapper -> mapper.updateTagMeta(nextPO, overwrittenPO)));
    Assertions.assertEquals(
        Integer.valueOf(0),
        SessionUtils.doWithCommitAndFetchResult(
            TagMetaMapper.class, mapper -> mapper.updateTagMeta(nextPO, overwrittenPO)));
    Assertions.assertEquals(
        Integer.valueOf(0),
        SessionUtils.doWithCommitAndFetchResult(
            TagMetaMapper.class,
            mapper ->
                mapper.softDeleteTagMetaByIdAndVersion(
                    tag.id(), overwrittenPO.getCurrentVersion())));
    Assertions.assertEquals(
        Integer.valueOf(1),
        SessionUtils.doWithCommitAndFetchResult(
            TagMetaMapper.class,
            mapper ->
                mapper.softDeleteTagMetaByIdAndVersion(tag.id(), nextPO.getCurrentVersion())));
  }

  @TestTemplate
  public void testTagOverwriteByNameDoesNotRevertConcurrentRename() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity original =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_overwrite_rename_race")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(original, false);
    TagPO observedPO = getTagPO(original.nameIdentifier());
    TagEntity renamed = copyTag(original, "tag_overwrite_rename_winner", "rename winner");
    TagPO renamedPO = POConverters.updateTagPOWithVersion(observedPO, renamed);
    TagEntity replacement =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(original.name())
            .withNamespace(original.namespace())
            .withComment("replacement")
            .withAuditInfo(AUDIT_INFO)
            .build();

    CountDownLatch renameWritten = new CountDownLatch(1);
    CountDownLatch allowRenameCommit = new CountDownLatch(1);
    CountDownLatch overwriteStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> renameResult =
        executor.submit(
            () -> {
              try {
                SessionUtils.doMultipleWithCommit(
                    () ->
                        Assertions.assertEquals(
                            Integer.valueOf(1),
                            SessionUtils.getWithoutCommit(
                                TagMetaMapper.class,
                                mapper -> mapper.updateTagMeta(renamedPO, observedPO))),
                    () -> {
                      renameWritten.countDown();
                      await(allowRenameCommit);
                    });
                return null;
              } catch (Throwable throwable) {
                return throwable;
              }
            });

    try {
      assertTrue(renameWritten.await(30, TimeUnit.SECONDS));
      Future<Throwable> overwriteResult =
          executor.submit(
              () -> {
                overwriteStarted.countDown();
                try {
                  tagMetaService.insertTag(replacement, true);
                  return null;
                } catch (Throwable throwable) {
                  return throwable;
                }
              });
      assertTrue(overwriteStarted.await(30, TimeUnit.SECONDS));
      Assertions.assertThrows(
          TimeoutException.class, () -> overwriteResult.get(500, TimeUnit.MILLISECONDS));

      allowRenameCommit.countDown();
      Assertions.assertNull(renameResult.get(30, TimeUnit.SECONDS));
      Assertions.assertNull(overwriteResult.get(30, TimeUnit.SECONDS));
    } finally {
      allowRenameCommit.countDown();
      executor.shutdownNow();
    }

    Assertions.assertEquals(
        original.id(), tagMetaService.getTagByIdentifier(renamed.nameIdentifier()).id());
    Assertions.assertEquals(
        replacement.id(), tagMetaService.getTagByIdentifier(replacement.nameIdentifier()).id());
  }

  @TestTemplate
  public void testTagCreateWaitsForConcurrentParentDelete() throws Exception {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE_NAME);
    MetalakePO observedMetalakePO =
        SessionUtils.getWithoutCommit(
            MetalakeMetaMapper.class, mapper -> mapper.selectMetalakeMetaByName(metalake.name()));
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_parent_delete_race")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();

    CountDownLatch deleteWritten = new CountDownLatch(1);
    CountDownLatch allowDeleteCommit = new CountDownLatch(1);
    CountDownLatch createStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> deleteResult =
        executor.submit(
            () -> {
              try {
                SessionUtils.doMultipleWithCommit(
                    () ->
                        Assertions.assertEquals(
                            Integer.valueOf(1),
                            SessionUtils.getWithoutCommit(
                                MetalakeMetaMapper.class,
                                mapper ->
                                    mapper.softDeleteMetalakeMetaByMetalakeId(
                                        observedMetalakePO.getMetalakeId(),
                                        observedMetalakePO.getCurrentVersion()))),
                    () -> {
                      deleteWritten.countDown();
                      await(allowDeleteCommit);
                    });
                return null;
              } catch (Throwable throwable) {
                return throwable;
              }
            });

    try {
      assertTrue(deleteWritten.await(30, TimeUnit.SECONDS));
      Future<Throwable> createResult =
          executor.submit(
              () -> {
                createStarted.countDown();
                try {
                  TagMetaService.getInstance().insertTag(tag, false);
                  return null;
                } catch (Throwable throwable) {
                  return throwable;
                }
              });
      assertTrue(createStarted.await(30, TimeUnit.SECONDS));
      Assertions.assertThrows(
          TimeoutException.class, () -> createResult.get(500, TimeUnit.MILLISECONDS));

      allowDeleteCommit.countDown();
      Assertions.assertNull(deleteResult.get(30, TimeUnit.SECONDS));
      Throwable createFailure = createResult.get(30, TimeUnit.SECONDS);
      Assertions.assertTrue(
          createFailure instanceof NoSuchEntityException, String.valueOf(createFailure));
    } finally {
      allowDeleteCommit.countDown();
      executor.shutdownNow();
    }

    assertFalse(backend.exists(tag.nameIdentifier(), Entity.EntityType.TAG));
    Assertions.assertNull(
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.selectTagByTagId(tag.id())));
  }

  @TestTemplate
  public void testTagAssignmentWaitsForConcurrentRenameAndSkipsRenamedTag() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_tag_rename_race");
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_assignment_rename_race")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);
    TagPO observedPO = getTagPO(tag.nameIdentifier());
    TagEntity renamed = copyTag(tag, "tag_assignment_rename_winner", "renamed");
    TagPO renamedPO = POConverters.updateTagPOWithVersion(observedPO, renamed);

    CountDownLatch renameWritten = new CountDownLatch(1);
    CountDownLatch allowRenameCommit = new CountDownLatch(1);
    CountDownLatch assignmentStarted = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> renameResult =
        executor.submit(
            () -> {
              try {
                SessionUtils.doMultipleWithCommit(
                    () ->
                        Assertions.assertEquals(
                            Integer.valueOf(1),
                            SessionUtils.getWithoutCommit(
                                TagMetaMapper.class,
                                mapper -> mapper.updateTagMeta(renamedPO, observedPO))),
                    () -> {
                      renameWritten.countDown();
                      await(allowRenameCommit);
                    });
                return null;
              } catch (Throwable throwable) {
                return throwable;
              }
            });

    try {
      assertTrue(renameWritten.await(30, TimeUnit.SECONDS));
      Future<Throwable> assignmentResult =
          executor.submit(
              () -> {
                assignmentStarted.countDown();
                try {
                  tagMetaService.associateTagsWithMetadataObject(
                      catalog.nameIdentifier(),
                      catalog.type(),
                      new NameIdentifier[] {tag.nameIdentifier()},
                      new NameIdentifier[0]);
                  return null;
                } catch (Throwable throwable) {
                  return throwable;
                }
              });
      assertTrue(assignmentStarted.await(30, TimeUnit.SECONDS));
      Assertions.assertThrows(
          TimeoutException.class, () -> assignmentResult.get(500, TimeUnit.MILLISECONDS));

      allowRenameCommit.countDown();
      Assertions.assertNull(renameResult.get(30, TimeUnit.SECONDS));
      // The assignment waits for the rename, then reports the old name as a missing tag, and
      // nothing is written against the renamed tag.
      Assertions.assertInstanceOf(
          NoSuchTagException.class, assignmentResult.get(30, TimeUnit.SECONDS));
    } finally {
      allowRenameCommit.countDown();
      executor.shutdownNow();
    }

    assertEquals(0, countActiveTagRel(tag.id()));
    Assertions.assertEquals(
        tag.id(), tagMetaService.getTagByIdentifier(renamed.nameIdentifier()).id());
  }

  @TestTemplate
  public void testTagAssignmentRejectsConcurrentTargetDelete() throws Exception {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_tag_target_delete");
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_target_delete")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService.getInstance().insertTag(tag, false);
    CatalogPO observed =
        SessionUtils.getWithoutCommit(
            CatalogMetaMapper.class, mapper -> mapper.selectCatalogMetaById(catalog.id()));
    CountDownLatch deleteWritten = new CountDownLatch(1);
    CountDownLatch allowDeleteCommit = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    Future<Throwable> deletion =
        executor.submit(
            () -> {
              try {
                SessionUtils.doMultipleWithCommit(
                    () -> {
                      assertEquals(
                          Integer.valueOf(1),
                          SessionUtils.getWithoutCommit(
                              CatalogMetaMapper.class,
                              mapper ->
                                  mapper.softDeleteCatalogMetasByCatalogId(
                                      catalog.id(), observed.getCurrentVersion())));
                      deleteWritten.countDown();
                      await(allowDeleteCommit);
                    });
                return null;
              } catch (Throwable failure) {
                return failure;
              }
            });
    try {
      assertTrue(deleteWritten.await(30, TimeUnit.SECONDS));
      Future<Throwable> assignment =
          executor.submit(
              () -> {
                try {
                  TagMetaService.getInstance()
                      .associateTagsWithMetadataObject(
                          catalog.nameIdentifier(),
                          catalog.type(),
                          new NameIdentifier[] {tag.nameIdentifier()},
                          new NameIdentifier[0]);
                  return null;
                } catch (Throwable failure) {
                  return failure;
                }
              });
      Assertions.assertThrows(
          TimeoutException.class, () -> assignment.get(500, TimeUnit.MILLISECONDS));
      allowDeleteCommit.countDown();
      Assertions.assertNull(deletion.get(30, TimeUnit.SECONDS));
      Assertions.assertInstanceOf(
          NoSuchEntityException.class, assignment.get(30, TimeUnit.SECONDS));
    } finally {
      allowDeleteCommit.countDown();
      executor.shutdownNow();
    }
    assertEquals(0, countActiveTagRel(tag.id()));
  }

  @TestTemplate
  public void testTagAlterReportsOptimisticLockConflict() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_alter_conflict")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);

    Assertions.assertThrows(
        OptimisticLockException.class,
        () ->
            tagMetaService.updateTag(
                tag.nameIdentifier(),
                entity -> {
                  TagEntity current = (TagEntity) entity;
                  TagPO currentPO =
                      SessionUtils.getWithoutCommit(
                          TagMetaMapper.class, mapper -> mapper.selectTagByTagId(current.id()));
                  TagPO competingPO =
                      POConverters.updateTagPOWithVersion(
                          currentPO, copyTagWithComment(current, "competing"));
                  SessionUtils.doWithCommitAndFetchResult(
                      TagMetaMapper.class, mapper -> mapper.updateTagMeta(competingPO, currentPO));
                  return copyTagWithComment(current, "requested");
                }));
  }

  @TestTemplate
  public void testStaleTagDeleteRollsBackRelationshipCleanup() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_tag_delete_occ");
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_delete_occ")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);
    tagMetaService.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new NameIdentifier[] {tag.nameIdentifier()},
        new NameIdentifier[0]);
    TagPO stalePO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.selectTagByTagId(tag.id()));
    tagMetaService.updateTag(
        tag.nameIdentifier(), entity -> copyTagWithComment((TagEntity) entity, "updated"));

    Assertions.assertThrows(
        OptimisticLockException.class,
        () -> tagMetaService.deleteTag(tag.nameIdentifier(), stalePO));
    Assertions.assertEquals(1, countActiveTagRel(tag.id()));
    Assertions.assertTrue(backend.exists(tag.nameIdentifier(), Entity.EntityType.TAG));

    Assertions.assertTrue(tagMetaService.deleteTag(tag.nameIdentifier()));
    Assertions.assertEquals(0, countActiveTagRel(tag.id()));
  }

  @TestTemplate
  public void testTagCreateIsFencedByParentMetalake() {
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_without_metalake")
            .withNamespace(NamespaceUtil.ofTag("metalake_that_does_not_exist"))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();

    Assertions.assertThrows(
        NoSuchEntityException.class, () -> tagMetaService.insertTag(tag, false));
    Assertions.assertThrows(NoSuchEntityException.class, () -> tagMetaService.insertTag(tag, true));
  }

  @TestTemplate
  public void testTagOverwriteAndAlterKeepAllowedValues() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_allowed_values_occ")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAllowedValues(new String[] {"dev", "prod"})
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);

    tagMetaService.insertTag(copyTagWithComment(tag, "overwritten"), true);
    TagEntity overwritten = tagMetaService.getTagByIdentifier(tag.nameIdentifier());
    Assertions.assertArrayEquals(
        new String[] {"dev", "prod"}, overwritten.valueConstraint().allowedValues());

    tagMetaService.updateTag(
        tag.nameIdentifier(), entity -> copyTagWithComment((TagEntity) entity, "updated"));
    TagEntity updated = tagMetaService.getTagByIdentifier(tag.nameIdentifier());
    Assertions.assertEquals("updated", updated.comment());
    Assertions.assertArrayEquals(
        new String[] {"dev", "prod"}, updated.valueConstraint().allowedValues());
  }

  @TestTemplate
  public void testDeleteTagCleansEveryDependentRelation() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_tag_cascade");
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_cascade_occ")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);
    tagMetaService.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new NameIdentifier[] {tag.nameIdentifier()},
        new NameIdentifier[0]);

    PolicyEntity policy =
        createAndInsertPolicyEntity(
            "policy_tag_cascade",
            "policy comment",
            PolicyContents.custom(
                ImmutableMap.of("k", "v"), ImmutableSet.of(MetadataObject.Type.TAG), null),
            METALAKE_NAME);
    backend.updateEntityRelations(
        RelationUpdate.of(
            SupportsRelationOperations.Type.POLICY_TAG_REL,
            tag.nameIdentifier(),
            Entity.EntityType.TAG,
            new RelationEdgeTarget[] {
              RelationEdgeTarget.of(
                  policy.nameIdentifier(),
                  Entity.EntityType.POLICY,
                  "{\"type\":\"TAG_VALUE\",\"value\":\"finance\"}")
            },
            new RelationEdgeTarget[0]));
    UserEntity user =
        createUserEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            AuthorizationUtils.ofUserNamespace(METALAKE_NAME),
            "user_tag_cascade",
            AUDIT_INFO);
    backend.insert(user, false);
    OwnerMetaService.getInstance()
        .setOwner(tag.nameIdentifier(), Entity.EntityType.TAG, user.nameIdentifier(), user.type());

    RoleEntity role =
        createRoleEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            AuthorizationUtils.ofRoleNamespace(METALAKE_NAME),
            "role_tag_cascade",
            AUDIT_INFO,
            Lists.newArrayList(
                SecurableObjects.ofTag(
                    tag.name(), Lists.newArrayList(Privileges.ApplyTag.allow()))),
            null);
    backend.insert(role, false);

    String tagAsMetadataObject =
        String.format("metadata_object_id = %d AND metadata_object_type = 'TAG'", tag.id());
    String tagAsSecurableObject =
        String.format("metadata_object_id = %d AND type = 'TAG'", tag.id());
    assertEquals(1, countActiveTagRel(tag.id()));
    assertEquals(1, countActiveRows("policy_tag_relation_meta", "tag_id = " + tag.id()));
    assertEquals(1, countActiveRows("owner_meta", tagAsMetadataObject));
    assertEquals(1, countActiveRows("role_meta_securable_object", tagAsSecurableObject));

    assertTrue(tagMetaService.deleteTag(tag.nameIdentifier()));

    assertEquals(0, countActiveTagRel(tag.id()));
    assertEquals(0, countActiveRows("policy_tag_relation_meta", "tag_id = " + tag.id()));
    assertEquals(0, countActiveRows("owner_meta", tagAsMetadataObject));
    assertEquals(0, countActiveRows("role_meta_securable_object", tagAsSecurableObject));
  }

  @TestTemplate
  public void testDeleteOfAlreadyDeletedTagReportsMissingTagNotConflict() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag_gone_occ")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("initial")
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);
    TagPO observedPO =
        SessionUtils.getWithoutCommit(
            TagMetaMapper.class, mapper -> mapper.selectTagByTagId(tag.id()));
    Assertions.assertTrue(tagMetaService.deleteTag(tag.nameIdentifier()));

    // The row the caller observed is gone rather than merely moved on, so the idempotent delete
    // contract reports false instead of turning a concurrent delete into an exception.
    Assertions.assertFalse(tagMetaService.deleteTag(tag.nameIdentifier(), observedPO));
    Assertions.assertFalse(tagMetaService.deleteTag(tag.nameIdentifier()));
  }

  @TestTemplate
  public void testDeleteTag() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);

    boolean deleted = tagMetaService.deleteTag(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"));
    Assertions.assertTrue(deleted);

    deleted = tagMetaService.deleteTag(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"));
    Assertions.assertFalse(deleted);

    Exception excep =
        Assertions.assertThrows(
            NoSuchEntityException.class,
            () ->
                tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1")));
    Assertions.assertEquals("No such tag entity: tag1", excep.getMessage());
  }

  @TestTemplate
  public void testDeleteMetalake() throws IOException {
    BaseMetalake metalake = createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);

    Assertions.assertTrue(
        MetalakeMetaService.getInstance().deleteMetalake(metalake.nameIdentifier(), false));
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1")));

    // Test delete metalake with cascade.
    BaseMetalake metalake1 =
        createBaseMakeLake(RandomIdGenerator.INSTANCE.nextId(), METALAKE_NAME + "1", AUDIT_INFO);
    backend.insert(metalake1, false);

    TagEntity tagEntity2 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag2")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME + "1"))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();

    tagMetaService.insertTag(tagEntity2, false);
    Assertions.assertTrue(
        MetalakeMetaService.getInstance().deleteMetalake(metalake1.nameIdentifier(), true));
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.getTagByIdentifier(
                NameIdentifierUtil.ofTag(METALAKE_NAME + "1", "tag2")));
  }

  @TestTemplate
  public void testAssociateAndDisassociateTagsWithMetadataObject() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    String catalogName = "catalog1";
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, catalogName);
    String schemaName = "schema1";
    SchemaEntity schema = createAndInsertSchema(METALAKE_NAME, catalogName, schemaName);

    TableEntity table =
        createTableEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "table1",
            AUDIT_INFO);
    backend.insert(table, false);

    // Create tags to associate
    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);

    TagEntity tagEntity2 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag2")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity2, false);

    TagEntity tagEntity3 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag3")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity3, false);

    // Test associate tags with metadata object
    NameIdentifier[] tagsToAdd =
        new NameIdentifier[] {
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1"),
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"),
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag3")
        };

    List<TagEntity> tagEntities =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), tagsToAdd, new NameIdentifier[0]);
    Assertions.assertEquals(3, tagEntities.size());
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities, tagEntity1));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities, tagEntity3));

    // Test disassociate tags with metadata object
    NameIdentifier[] tagsToRemove =
        new NameIdentifier[] {NameIdentifierUtil.ofTag(METALAKE_NAME, "tag1")};

    List<TagEntity> tagEntities1 =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), new NameIdentifier[0], tagsToRemove);

    Assertions.assertEquals(2, tagEntities1.size());
    Assertions.assertFalse(containsValuelessTagAssignment(tagEntities1, tagEntity1));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities1, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities1, tagEntity3));

    // Test no tags to associate and disassociate
    List<TagEntity> tagEntities2 =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), new NameIdentifier[0], new NameIdentifier[0]);
    Assertions.assertEquals(2, tagEntities2.size());
    Assertions.assertFalse(containsValuelessTagAssignment(tagEntities2, tagEntity1));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities2, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities2, tagEntity3));

    // Test associate and disassociate same tags with metadata object
    List<TagEntity> tagEntities3 =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), tagsToRemove, tagsToRemove);

    Assertions.assertEquals(2, tagEntities3.size());
    Assertions.assertFalse(containsValuelessTagAssignment(tagEntities3, tagEntity1));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities3, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities3, tagEntity3));

    // Test associate and disassociate in-existent tags with metadata object
    NameIdentifier[] tagsToAdd1 =
        new NameIdentifier[] {
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag4"),
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag5")
        };

    NameIdentifier[] tagsToRemove1 =
        new NameIdentifier[] {
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag6"),
          NameIdentifierUtil.ofTag(METALAKE_NAME, "tag7")
        };

    Assertions.assertThrows(
        NoSuchTagException.class,
        () ->
            tagMetaService.associateTagsWithMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tagsToAdd1, tagsToRemove1));

    List<TagEntity> tagEntities4 =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), new NameIdentifier[0], tagsToRemove1);

    Assertions.assertEquals(2, tagEntities4.size());
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities4, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities4, tagEntity3));

    // Test associate already associated tags with metadata object
    Assertions.assertThrows(
        EntityAlreadyExistsException.class,
        () ->
            tagMetaService.associateTagsWithMetadataObject(
                catalog.nameIdentifier(), catalog.type(), tagsToAdd, new NameIdentifier[0]));

    // Test disassociate already disassociated tags with metadata object
    List<TagEntity> tagEntities5 =
        tagMetaService.associateTagsWithMetadataObject(
            catalog.nameIdentifier(), catalog.type(), new NameIdentifier[0], tagsToRemove);

    Assertions.assertEquals(2, tagEntities5.size());
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities5, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities5, tagEntity3));

    // Test associate and disassociate with invalid metadata object
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.associateTagsWithMetadataObject(
                NameIdentifier.of(METALAKE_NAME, "non-existent-catalog"),
                catalog.type(),
                tagsToAdd,
                tagsToRemove));

    // Test associate and disassociate to a schema
    List<TagEntity> tagEntities6 =
        tagMetaService.associateTagsWithMetadataObject(
            schema.nameIdentifier(), schema.type(), tagsToAdd, tagsToRemove);

    Assertions.assertEquals(2, tagEntities6.size());
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities6, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities6, tagEntity3));

    // Test associate and disassociate to a table
    List<TagEntity> tagEntities7 =
        tagMetaService.associateTagsWithMetadataObject(
            table.nameIdentifier(), table.type(), tagsToAdd, tagsToRemove);

    Assertions.assertEquals(2, tagEntities7.size());
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities7, tagEntity2));
    Assertions.assertTrue(containsValuelessTagAssignment(tagEntities7, tagEntity3));
  }

  /** Verifies a stored JSON null constraint permits valued and valueless tag assignments. */
  @TestTemplate
  public void testAssociateTagValuesWithNullJsonConstraint() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_null_constraint");
    TagMetaService service = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("stage")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    service.insertTag(tag, false);
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(false);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement("UPDATE tag_meta SET allowed_values = ? WHERE tag_id = ?")) {
      statement.setString(1, "null");
      statement.setLong(2, tag.id());
      Assertions.assertEquals(1, statement.executeUpdate());
      session.commit(true);
    } catch (SQLException e) {
      throw new IOException(e);
    }

    List<TagEntity> valued =
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.of(tag.name(), "dev")},
            new TagValue[0]);
    Assertions.assertEquals(1, valued.size());
    assertAssignmentValues(valued.get(0), "dev");

    List<TagEntity> valueless =
        service.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.noValue(tag.name())},
            new TagValue[] {TagValue.of(tag.name(), "dev")});
    Assertions.assertEquals(1, valueless.size());
    Assertions.assertTrue(containsValuelessTagAssignment(valueless, tag));
  }

  @TestTemplate
  public void testAssociateTagValuesWithMetadataObject() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_value");

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("stage")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("stage comment")
            .withProperties(ImmutableMap.of("k1", "v1", Tag.PROPERTY_MULTI_VALUE, "true"))
            .withAllowedValues(new String[] {"dev", "prod"})
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity, false);

    TagEntity storedTag =
        tagMetaService.getTagByIdentifier(NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"));
    Assertions.assertArrayEquals(
        new String[] {"dev", "prod"}, storedTag.valueConstraint().allowedValues());
    Assertions.assertFalse(storedTag.assignment().isPresent());

    IllegalArgumentException noValueException =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tagMetaService.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new TagValue[] {TagValue.noValue("stage")},
                    new TagValue[0]));
    Assertions.assertTrue(noValueException.getMessage().contains("requires assignment values"));
    Assertions.assertEquals(0, countActiveTagRel(tagEntity.id()));

    List<TagEntity> tagEntities =
        backend.updateEntityRelations(
            RelationUpdate.of(
                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                catalog.nameIdentifier(),
                catalog.type(),
                new RelationEdgeTarget[] {
                  RelationEdgeTarget.of(
                      NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"),
                      Entity.EntityType.TAG,
                      "dev"),
                  RelationEdgeTarget.of(
                      NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"),
                      Entity.EntityType.TAG,
                      "prod")
                },
                new RelationEdgeTarget[0]));

    Assertions.assertEquals(1, tagEntities.size());
    Assertions.assertEquals("stage", tagEntities.get(0).name());
    assertAssignmentValues(tagEntities.get(0), "dev", "prod");
    Assertions.assertEquals(2, countActiveTagRel(tagEntity.id()));

    TagEntity tagForMetadataObject =
        tagMetaService.getTagForMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"));
    assertAssignmentValues(tagForMetadataObject, "dev", "prod");

    List<GenericEntity> devMetadataObjects =
        backend.listEntitiesByRelation(
            RelationQuery.of(
                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"),
                Entity.EntityType.TAG,
                true,
                "dev"));
    Assertions.assertEquals(1, devMetadataObjects.size());
    Assertions.assertTrue(
        containsGenericEntity(devMetadataObjects, "catalog_value", Entity.EntityType.CATALOG));

    List<GenericEntity> missingMetadataObjects =
        backend.listEntitiesByRelation(
            RelationQuery.of(
                SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
                NameIdentifierUtil.ofTag(METALAKE_NAME, "stage"),
                Entity.EntityType.TAG,
                true,
                "missing"));
    Assertions.assertEquals(0, missingMetadataObjects.size());

    List<TagEntity> tagEntitiesAfterRemove =
        tagMetaService.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[0],
            new TagValue[] {TagValue.of("stage", "dev")});
    Assertions.assertEquals(1, tagEntitiesAfterRemove.size());
    assertAssignmentValues(tagEntitiesAfterRemove.get(0), "prod");
    Assertions.assertEquals(1, countActiveTagRel(tagEntity.id()));

    List<TagEntity> tagEntitiesAfterDuplicateAdd =
        tagMetaService.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.of("stage", "prod")},
            new TagValue[0]);
    Assertions.assertEquals(1, tagEntitiesAfterDuplicateAdd.size());
    assertAssignmentValues(tagEntitiesAfterDuplicateAdd.get(0), "prod");
    Assertions.assertEquals(1, countActiveTagRel(tagEntity.id()));

    List<TagEntity> tagEntitiesAfterSameValueAddRemove =
        tagMetaService.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.of("stage", "prod")},
            new TagValue[] {TagValue.of("stage", "prod")});
    Assertions.assertEquals(1, tagEntitiesAfterSameValueAddRemove.size());
    assertAssignmentValues(tagEntitiesAfterSameValueAddRemove.get(0), "prod");
    Assertions.assertEquals(1, countActiveTagRel(tagEntity.id()));

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                tagMetaService.associateTagValuesWithMetadataObject(
                    catalog.nameIdentifier(),
                    catalog.type(),
                    new TagValue[] {TagValue.of("stage", "qa")},
                    new TagValue[0]));
    Assertions.assertTrue(exception.getMessage().contains("is not in allowed values"));

    List<TagEntity> unchanged =
        tagMetaService.associateTagValuesWithMetadataObject(
            catalog.nameIdentifier(),
            catalog.type(),
            new TagValue[] {TagValue.noValue("stage")},
            new TagValue[0]);
    assertAssignmentValues(unchanged.get(0), "prod");
  }

  @TestTemplate
  public void testRejectDuplicateValuelessTagAssignment() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    CatalogEntity catalog = createAndInsertCatalog(METALAKE_NAME, "catalog_unique_value");

    TagEntity tagEntity =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("unique_value")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("unique value comment")
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService tagMetaService = TagMetaService.getInstance();
    tagMetaService.insertTag(tagEntity, false);
    tagMetaService.associateTagValuesWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new TagValue[] {TagValue.noValue(tagEntity.name())},
        new TagValue[0]);

    Assertions.assertThrows(SQLException.class, () -> insertDuplicateActiveTagRel(tagEntity.id()));
  }

  /**
   * Verifies batch boundaries and per-source tag values, including columns from different tables.
   */
  @TestTemplate
  public void testBatchListTagsForMetadataObjects() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);
    createAndInsertCatalog(METALAKE_NAME, "catalog1");
    createAndInsertSchema(METALAKE_NAME, "catalog1", "schema1");
    List<ColumnEntity> columns = new ArrayList<>();
    for (int i = 0; i < 502; i++) {
      columns.add(newColumn("column_" + i, i));
    }
    TableEntity table =
        TableEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("table1")
            .withNamespace(Namespace.of(METALAKE_NAME, "catalog1", "schema1"))
            .withColumns(columns)
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(table, false);
    TableEntity otherTable =
        TableEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("table2")
            .withNamespace(table.namespace())
            .withColumns(Lists.newArrayList(newColumn("column_0", 0)))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(otherTable, false);
    TagMetaService service = TagMetaService.getInstance();
    for (String name : List.of("stage", "flag")) {
      service.insertTag(
          TagEntity.builder()
              .withId(RandomIdGenerator.INSTANCE.nextId())
              .withName(name)
              .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
              .withProperties(ImmutableMap.of(Tag.PROPERTY_MULTI_VALUE, "true"))
              .withAuditInfo(AUDIT_INFO)
              .build(),
          false);
    }
    List<NameIdentifier> identifiers = new ArrayList<>();
    Map<NameIdentifier, Map<String, Set<String>>> expected = new LinkedHashMap<>();
    for (int i = 0; i < 501; i++) {
      NameIdentifier identifier = columnIdent(table, columns.get(i).name());
      identifiers.add(identifier);
      service.associateTagValuesWithMetadataObject(
          identifier,
          Entity.EntityType.COLUMN,
          new TagValue[] {TagValue.of("stage", "common"), TagValue.of("stage", "value_" + i)},
          new TagValue[0]);
      expected.put(identifier, Map.of("stage", Set.of("common", "value_" + i)));
    }
    service.associateTagValuesWithMetadataObject(
        identifiers.get(0),
        Entity.EntityType.COLUMN,
        new TagValue[] {TagValue.noValue("flag")},
        new TagValue[0]);
    expected.put(
        identifiers.get(0), Map.of("stage", Set.of("common", "value_0"), "flag", Set.of()));
    for (int count : new int[] {0, 1, 499, 500, 501}) {
      List<NameIdentifier> requested = identifiers.subList(0, count);
      assertBatchTagAssignments(
          service,
          requested,
          Entity.EntityType.COLUMN,
          requested.stream().collect(Collectors.toMap(identifier -> identifier, expected::get)));
    }

    NameIdentifier otherColumn = columnIdent(otherTable, "column_0");
    service.associateTagValuesWithMetadataObject(
        otherColumn,
        Entity.EntityType.COLUMN,
        new TagValue[] {TagValue.of("stage", "other_table")},
        new TagValue[0]);
    expected.put(otherColumn, Map.of("stage", Set.of("other_table")));
    identifiers.add(otherColumn);
    identifiers.add(columnIdent(table, "column_501")); // An existing column without tags.
    identifiers.add(identifiers.get(0)); // Duplicate requests must not duplicate relation edges.
    assertBatchTagAssignments(service, identifiers, Entity.EntityType.COLUMN, expected);

    service.associateTagValuesWithMetadataObject(
        table.nameIdentifier(),
        Entity.EntityType.TABLE,
        new TagValue[] {TagValue.of("stage", "table_value")},
        new TagValue[0]);
    assertBatchTagAssignments(
        service,
        List.of(table.nameIdentifier(), otherTable.nameIdentifier()),
        Entity.EntityType.TABLE,
        Map.of(table.nameIdentifier(), Map.of("stage", Set.of("table_value"))));
    identifiers.add(columnIdent(table, "missing"));
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> service.listTagsForMetadataObjects(identifiers, Entity.EntityType.COLUMN));
  }

  @TestTemplate
  public void testListTagsForMetadataObject() throws IOException {
    testAssociateAndDisassociateTagsWithMetadataObject();

    TagMetaService tagMetaService = TagMetaService.getInstance();

    // Test list tags for catalog
    List<TagEntity> tagEntities =
        tagMetaService.listTagsForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1"), Entity.EntityType.CATALOG);
    Assertions.assertEquals(2, tagEntities.size());
    Assertions.assertTrue(
        tagEntities.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag2")));
    Assertions.assertTrue(
        tagEntities.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag3")));

    // Test list tags for schema
    List<TagEntity> tagEntities1 =
        tagMetaService.listTagsForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1"), Entity.EntityType.SCHEMA);

    Assertions.assertEquals(2, tagEntities1.size());
    Assertions.assertTrue(
        tagEntities1.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag2")));
    Assertions.assertTrue(
        tagEntities1.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag3")));

    // Test list tags for table
    List<TagEntity> tagEntities2 =
        tagMetaService.listTagsForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table1"),
            Entity.EntityType.TABLE);

    Assertions.assertEquals(2, tagEntities2.size());
    Assertions.assertTrue(
        tagEntities2.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag2")));
    Assertions.assertTrue(
        tagEntities2.stream().anyMatch(tagEntity -> tagEntity.name().equals("tag3")));

    // Test list tags for non-existent metadata object
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.listTagsForMetadataObject(
                NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table2"),
                Entity.EntityType.TABLE));
  }

  @TestTemplate
  public void testGetTagForMetadataObject() throws IOException {
    testAssociateAndDisassociateTagsWithMetadataObject();

    TagMetaService tagMetaService = TagMetaService.getInstance();

    // Test get tag for catalog
    TagEntity tagEntity =
        tagMetaService.getTagForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1"),
            Entity.EntityType.CATALOG,
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));
    Assertions.assertEquals("tag2", tagEntity.name());

    // Test get tag for schema
    TagEntity tagEntity1 =
        tagMetaService.getTagForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1"),
            Entity.EntityType.SCHEMA,
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag3"));
    Assertions.assertEquals("tag3", tagEntity1.name());

    // Test get tag for table
    TagEntity tagEntity2 =
        tagMetaService.getTagForMetadataObject(
            NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table1"),
            Entity.EntityType.TABLE,
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));
    Assertions.assertEquals("tag2", tagEntity2.name());

    // Test get tag for non-existent metadata object
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.getTagForMetadataObject(
                NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table2"),
                Entity.EntityType.TABLE,
                NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2")));

    // Test get tag for non-existent tag
    Throwable e =
        Assertions.assertThrows(
            NoSuchEntityException.class,
            () ->
                tagMetaService.getTagForMetadataObject(
                    NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table1"),
                    Entity.EntityType.TABLE,
                    NameIdentifierUtil.ofTag(METALAKE_NAME, "tag4")));
    Assertions.assertTrue(e.getMessage().contains("No such tag entity: tag4"));
  }

  @TestTemplate
  public void testListAssociatedMetadataObjectsForTag() throws IOException {
    testAssociateAndDisassociateTagsWithMetadataObject();

    TagMetaService tagMetaService = TagMetaService.getInstance();

    // Test list associated metadata objects for tag2
    List<GenericEntity> metadataObjects =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));

    Assertions.assertEquals(3, metadataObjects.size());
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects, "catalog1", Entity.EntityType.CATALOG));
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects, "catalog1.schema1", Entity.EntityType.SCHEMA));
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects, "catalog1.schema1.table1", Entity.EntityType.TABLE));

    // Test list associated metadata objects for tag3
    List<GenericEntity> metadataObjects1 =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag3"));

    Assertions.assertEquals(3, metadataObjects1.size());

    Assertions.assertTrue(
        containsGenericEntity(metadataObjects1, "catalog1", Entity.EntityType.CATALOG));
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects1, "catalog1.schema1", Entity.EntityType.SCHEMA));
    Assertions.assertTrue(
        containsGenericEntity(
            metadataObjects1, "catalog1.schema1.table1", Entity.EntityType.TABLE));

    // Test list associated metadata objects for non-existent tag
    List<GenericEntity> metadataObjects2 =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag4"));
    Assertions.assertEquals(0, metadataObjects2.size());

    // Test metadata object non-exist scenario.
    backend.delete(
        NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1", "table1"),
        Entity.EntityType.TABLE,
        false);

    List<GenericEntity> metadataObjects3 =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));

    Assertions.assertEquals(2, metadataObjects3.size());

    Assertions.assertTrue(
        containsGenericEntity(metadataObjects3, "catalog1", Entity.EntityType.CATALOG));
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects3, "catalog1.schema1", Entity.EntityType.SCHEMA));

    backend.delete(
        NameIdentifier.of(METALAKE_NAME, "catalog1", "schema1"), Entity.EntityType.SCHEMA, false);

    List<GenericEntity> metadataObjects4 =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));

    Assertions.assertEquals(1, metadataObjects4.size());
    Assertions.assertTrue(
        containsGenericEntity(metadataObjects4, "catalog1", Entity.EntityType.CATALOG));

    backend.delete(NameIdentifier.of(METALAKE_NAME, "catalog1"), Entity.EntityType.CATALOG, false);

    List<GenericEntity> metadataObjects5 =
        tagMetaService.listAssociatedMetadataObjectsForTag(
            NameIdentifierUtil.ofTag(METALAKE_NAME, "tag2"));

    Assertions.assertEquals(0, metadataObjects5.size());
  }

  @TestTemplate
  public void testDeleteMetadataObjectForTag() throws IOException {
    BaseMetalake metalake =
        createBaseMakeLake(RandomIdGenerator.INSTANCE.nextId(), METALAKE_NAME, AUDIT_INFO);
    backend.insert(metalake, false);

    CatalogEntity catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME),
            "catalog1",
            AUDIT_INFO);
    backend.insert(catalog, false);

    SchemaEntity schema =
        createSchemaEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name()),
            "schema1",
            AUDIT_INFO);
    backend.insert(schema, false);

    ColumnEntity column =
        ColumnEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("column1")
            .withPosition(0)
            .withAutoIncrement(false)
            .withNullable(false)
            .withDataType(Types.IntegerType.get())
            .withAuditInfo(AUDIT_INFO)
            .build();

    List<ColumnEntity> columns = Lists.newArrayList();
    columns.add(column);

    TableEntity table =
        TableEntity.builder()
            .withName("table")
            .withNamespace(Namespace.of(METALAKE_NAME, catalog.name(), schema.name()))
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withColumns(columns)
            .withAuditInfo(AUDIT_INFO)
            .build();

    backend.insert(table, false);

    TopicEntity topic =
        createTopicEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "topic1",
            AUDIT_INFO);
    backend.insert(topic, false);

    FilesetEntity fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "fileset1",
            AUDIT_INFO);
    backend.insert(fileset, false);

    ModelEntity model =
        createModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "model1",
            "comment",
            1,
            null,
            AUDIT_INFO);
    backend.insert(model, false);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tagEntity1 =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withComment("comment")
            .withProperties(props)
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tagEntity1, false);
    tagMetaService.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        schema.nameIdentifier(),
        schema.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        table.nameIdentifier(),
        table.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        topic.nameIdentifier(),
        topic.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        fileset.nameIdentifier(),
        fileset.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    NameIdentifier columnIdentifier =
        NameIdentifier.of(Namespace.fromString(table.nameIdentifier().toString()), column.name());
    tagMetaService.associateTagsWithMetadataObject(
        columnIdentifier,
        column.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        model.nameIdentifier(),
        model.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);

    Assertions.assertEquals(7, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to delete a model
    ModelMetaService.getInstance().deleteModel(model.nameIdentifier());
    Assertions.assertEquals(6, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a table
    TableMetaService.getInstance().deleteTable(table.nameIdentifier());
    Assertions.assertEquals(4, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a topic
    TopicMetaService.getInstance().deleteTopic(topic.nameIdentifier());
    Assertions.assertEquals(3, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a fileset
    FilesetMetaService.getInstance().deleteFileset(fileset.nameIdentifier());
    Assertions.assertEquals(2, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a schema
    SchemaMetaService.getInstance().deleteSchema(schema.nameIdentifier(), false);
    Assertions.assertEquals(1, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a catalog
    CatalogMetaService.getInstance().deleteCatalog(catalog.nameIdentifier(), false);
    Assertions.assertEquals(0, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(7, countAllTagRel(tagEntity1.id()));

    // Test to drop a catalog using cascade mode
    catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME),
            "catalog1",
            AUDIT_INFO);
    backend.insert(catalog, false);

    schema =
        createSchemaEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name()),
            "schema1",
            AUDIT_INFO);
    backend.insert(schema, false);

    column =
        ColumnEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("column1")
            .withPosition(0)
            .withAutoIncrement(false)
            .withNullable(false)
            .withDataType(Types.IntegerType.get())
            .withAuditInfo(AUDIT_INFO)
            .build();

    columns = Lists.newArrayList();
    columns.add(column);

    table =
        TableEntity.builder()
            .withName("table")
            .withNamespace(Namespace.of(METALAKE_NAME, catalog.name(), schema.name()))
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withColumns(columns)
            .withAuditInfo(AUDIT_INFO)
            .build();

    backend.insert(table, false);

    topic =
        createTopicEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "topic1",
            AUDIT_INFO);
    backend.insert(topic, false);

    fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "fileset1",
            AUDIT_INFO);
    backend.insert(fileset, false);

    model =
        createModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "model1",
            "comment",
            1,
            null,
            AUDIT_INFO);
    backend.insert(model, false);

    tagMetaService.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        schema.nameIdentifier(),
        schema.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        table.nameIdentifier(),
        table.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        topic.nameIdentifier(),
        topic.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        fileset.nameIdentifier(),
        fileset.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    columnIdentifier =
        NameIdentifier.of(Namespace.fromString(table.nameIdentifier().toString()), column.name());
    tagMetaService.associateTagsWithMetadataObject(
        columnIdentifier,
        column.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        model.nameIdentifier(),
        model.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);

    CatalogMetaService.getInstance().deleteCatalog(catalog.nameIdentifier(), true);
    Assertions.assertEquals(0, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(14, countAllTagRel(tagEntity1.id()));

    // Test to drop a schema using cascade mode
    catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME),
            "catalog1",
            AUDIT_INFO);
    backend.insert(catalog, false);

    schema =
        createSchemaEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name()),
            "schema1",
            AUDIT_INFO);
    backend.insert(schema, false);

    column =
        ColumnEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("column1")
            .withPosition(0)
            .withAutoIncrement(false)
            .withNullable(false)
            .withDataType(Types.IntegerType.get())
            .withAuditInfo(AUDIT_INFO)
            .build();

    columns = Lists.newArrayList();
    columns.add(column);

    table =
        TableEntity.builder()
            .withName("table")
            .withNamespace(Namespace.of(METALAKE_NAME, catalog.name(), schema.name()))
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withColumns(columns)
            .withAuditInfo(AUDIT_INFO)
            .build();

    backend.insert(table, false);

    topic =
        createTopicEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "topic1",
            AUDIT_INFO);
    backend.insert(topic, false);

    fileset =
        createFilesetEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "fileset1",
            AUDIT_INFO);
    backend.insert(fileset, false);

    model =
        createModelEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name(), schema.name()),
            "model1",
            "comment",
            1,
            null,
            AUDIT_INFO);
    backend.insert(model, false);

    tagMetaService.associateTagsWithMetadataObject(
        catalog.nameIdentifier(),
        catalog.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        schema.nameIdentifier(),
        schema.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        table.nameIdentifier(),
        table.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        topic.nameIdentifier(),
        topic.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        fileset.nameIdentifier(),
        fileset.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    columnIdentifier =
        NameIdentifier.of(Namespace.fromString(table.nameIdentifier().toString()), column.name());
    tagMetaService.associateTagsWithMetadataObject(
        columnIdentifier,
        column.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);
    tagMetaService.associateTagsWithMetadataObject(
        model.nameIdentifier(),
        model.type(),
        new NameIdentifier[] {tagEntity1.nameIdentifier()},
        new NameIdentifier[0]);

    // Test to drop a schema
    SchemaMetaService.getInstance().deleteSchema(schema.nameIdentifier(), true);
    Assertions.assertEquals(1, countActiveTagRel(tagEntity1.id()));
    Assertions.assertEquals(21, countAllTagRel(tagEntity1.id()));
  }

  @TestTemplate
  public void testTagRelationsFollowColumnDropAndRename() throws IOException {
    BaseMetalake metalake =
        createBaseMakeLake(RandomIdGenerator.INSTANCE.nextId(), METALAKE_NAME, AUDIT_INFO);
    backend.insert(metalake, false);
    CatalogEntity catalog =
        createCatalog(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME),
            "catalog1",
            AUDIT_INFO);
    backend.insert(catalog, false);
    SchemaEntity schema =
        createSchemaEntity(
            RandomIdGenerator.INSTANCE.nextId(),
            Namespace.of(METALAKE_NAME, catalog.name()),
            "schema1",
            AUDIT_INFO);
    backend.insert(schema, false);

    ColumnEntity dropped = newColumn("c1", 0);
    ColumnEntity renamed = newColumn("c2", 1);
    ColumnEntity kept = newColumn("c3", 2);
    TableEntity table =
        TableEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("table1")
            .withNamespace(Namespace.of(METALAKE_NAME, catalog.name(), schema.name()))
            .withColumns(Lists.newArrayList(dropped, renamed, kept))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(table, false);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("tag1")
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withAuditInfo(AUDIT_INFO)
            .build();
    tagMetaService.insertTag(tag, false);
    for (ColumnEntity column : Lists.newArrayList(dropped, renamed, kept)) {
      tagMetaService.associateTagsWithMetadataObject(
          columnIdent(table, column.name()),
          Entity.EntityType.COLUMN,
          new NameIdentifier[] {tag.nameIdentifier()},
          new NameIdentifier[0]);
    }

    // Drop c1 and rename c2 to c2_new in one update. A rename keeps the column id.
    ColumnEntity renamedColumn = copyColumn(renamed, "c2_new", renamed.id());
    TableMetaService.getInstance()
        .updateTable(
            table.nameIdentifier(), (TableEntity old) -> withColumns(old, renamedColumn, kept));

    List<GenericEntity> objects =
        tagMetaService.listAssociatedMetadataObjectsForTag(tag.nameIdentifier());
    Assertions.assertEquals(2, objects.size());
    Assertions.assertTrue(
        containsGenericEntity(objects, "catalog1.schema1.table1.c2_new", Entity.EntityType.COLUMN));
    Assertions.assertTrue(
        containsGenericEntity(objects, "catalog1.schema1.table1.c3", Entity.EntityType.COLUMN));
    // The dropped column's relation row is removed, not just hidden.
    Assertions.assertEquals(2, countActiveTagRel(tag.id()));

    assertBatchTagAssignments(
        tagMetaService,
        List.of(columnIdent(table, "c2_new"), columnIdent(table, "c3")),
        Entity.EntityType.COLUMN,
        Map.of(
            columnIdent(table, "c2_new"), Map.of(tag.name(), Set.of()),
            columnIdent(table, "c3"), Map.of(tag.name(), Set.of())));
    for (String missing : List.of("c1", "c2", "missing")) {
      Assertions.assertThrows(
          NoSuchEntityException.class,
          () ->
              tagMetaService.listTagsForMetadataObjects(
                  List.of(columnIdent(table, "c3"), columnIdent(table, missing)),
                  Entity.EntityType.COLUMN));
    }

    Assertions.assertEquals(
        1,
        tagMetaService
            .listTagsForMetadataObject(columnIdent(table, "c2_new"), Entity.EntityType.COLUMN)
            .size());
    // Neither the old name of the renamed column nor the dropped column resolves any more.
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.listTagsForMetadataObject(
                columnIdent(table, "c2"), Entity.EntityType.COLUMN));
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () ->
            tagMetaService.listTagsForMetadataObject(
                columnIdent(table, "c1"), Entity.EntityType.COLUMN));

    // A new column that reuses the dropped column's name does not inherit its tag.
    ColumnEntity readded = copyColumn(dropped, "c1", RandomIdGenerator.INSTANCE.nextId());
    TableMetaService.getInstance()
        .updateTable(
            table.nameIdentifier(),
            (TableEntity old) -> withColumns(old, renamedColumn, kept, readded));
    Assertions.assertTrue(
        tagMetaService
            .listTagsForMetadataObject(columnIdent(table, "c1"), Entity.EntityType.COLUMN)
            .isEmpty());
    Assertions.assertEquals(
        2, tagMetaService.listAssociatedMetadataObjectsForTag(tag.nameIdentifier()).size());
    assertBatchTagAssignments(
        tagMetaService,
        List.of(columnIdent(table, "c1"), columnIdent(table, "c2_new"), columnIdent(table, "c3")),
        Entity.EntityType.COLUMN,
        Map.of(
            columnIdent(table, "c2_new"), Map.of(tag.name(), Set.of()),
            columnIdent(table, "c3"), Map.of(tag.name(), Set.of())));
  }

  private static ColumnEntity newColumn(String name, int position) {
    return ColumnEntity.builder()
        .withId(RandomIdGenerator.INSTANCE.nextId())
        .withName(name)
        .withPosition(position)
        .withAutoIncrement(false)
        .withNullable(true)
        .withDataType(Types.IntegerType.get())
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private static ColumnEntity copyColumn(ColumnEntity column, String name, long id) {
    return ColumnEntity.builder()
        .withId(id)
        .withName(name)
        .withPosition(column.position())
        .withAutoIncrement(column.autoIncrement())
        .withNullable(column.nullable())
        .withDataType(column.dataType())
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private static TableEntity withColumns(TableEntity table, ColumnEntity... columns) {
    return TableEntity.builder()
        .withId(table.id())
        .withName(table.name())
        .withNamespace(table.namespace())
        .withColumns(Lists.newArrayList(columns))
        .withAuditInfo(table.auditInfo())
        .build();
  }

  private static NameIdentifier columnIdent(TableEntity table, String columnName) {
    return NameIdentifier.of(Namespace.fromString(table.nameIdentifier().toString()), columnName);
  }

  @TestTemplate
  public void testGetTagIdByTagNameWhenTagNotFound() throws IOException {
    createAndInsertMakeLake(METALAKE_NAME);

    TagMetaService tagMetaService = TagMetaService.getInstance();
    long metalakeId = MetalakeMetaService.getInstance().getMetalakeIdByName(METALAKE_NAME);

    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> tagMetaService.getTagIdByTagName(metalakeId, "missing_tag"));
  }

  private void assertBatchTagAssignments(
      TagMetaService service,
      List<NameIdentifier> identifiers,
      Entity.EntityType objectType,
      Map<NameIdentifier, Map<String, Set<String>>> expected) {
    List<RelationalEntity<?>> relations =
        service.listTagsForMetadataObjects(identifiers, objectType);
    relations.forEach(
        relation -> {
          assertEquals(SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL, relation.type());
          assertEquals(objectType, relation.sourceType());
          assertEquals(NamespaceUtil.ofTag(METALAKE_NAME), relation.targetEntity().namespace());
        });
    Map<NameIdentifier, Map<String, Set<String>>> actual =
        relations.stream()
            .collect(
                Collectors.groupingBy(
                    RelationalEntity::source,
                    Collectors.toMap(
                        relation -> relation.targetEntity().name(),
                        relation -> {
                          TagEntity tag = (TagEntity) relation.targetEntity();
                          assertTrue(tag.assignment().isPresent());
                          return new LinkedHashSet<>(
                              Arrays.asList(tag.assignment().get().values()));
                        })));
    assertEquals(expected, actual);
  }

  private TagEntity copyTagWithComment(TagEntity tag, String comment) {
    return copyTag(tag, tag.name(), comment);
  }

  private TagEntity copyTag(TagEntity tag, String name, String comment) {
    TagEntity.Builder builder =
        TagEntity.builder()
            .withId(tag.id())
            .withName(name)
            .withNamespace(tag.namespace())
            .withComment(comment)
            .withProperties(tag.properties())
            .withAuditInfo(tag.auditInfo());
    if (tag.valueConstraint().type() != TagValueConstraint.Type.ANY_VALUE) {
      builder.withAllowedValues(tag.valueConstraint().allowedValues());
    }
    return builder.build();
  }

  private TagPO getTagPO(NameIdentifier identifier) {
    return SessionUtils.getWithoutCommit(
        TagMetaMapper.class,
        mapper ->
            mapper.selectTagMetaByMetalakeAndName(
                identifier.namespace().level(0), identifier.name()));
  }

  private void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  private boolean containsValuelessTagAssignment(
      List<TagEntity> tagEntities, TagEntity expectedTagEntity) {
    return tagEntities.stream()
        .anyMatch(
            tagEntity ->
                tagEntity.id().equals(expectedTagEntity.id())
                    && tagEntity.name().equals(expectedTagEntity.name())
                    && tagEntity.assignment().isPresent()
                    && !tagEntity.assignment().get().hasValues());
  }

  private void assertAssignmentValues(TagEntity tagEntity, String... expectedValues) {
    assertTrue(tagEntity.assignment().isPresent());
    assertEquals(
        new LinkedHashSet<>(Arrays.asList(expectedValues)),
        new LinkedHashSet<>(Arrays.asList(tagEntity.assignment().get().values())));
  }

  private boolean containsGenericEntity(
      List<GenericEntity> genericEntities, String name, Entity.EntityType entityType) {
    return genericEntities.stream().anyMatch(e -> e.name().equals(name) && e.type() == entityType);
  }

  private int countActiveRows(String table, String whereClause) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                String.format(
                    "SELECT count(*) FROM %s WHERE %s AND deleted_at = 0", table, whereClause))) {
      if (rs.next()) {
        return rs.getInt(1);
      }
      throw new RuntimeException("Doesn't contain data");
    } catch (SQLException se) {
      throw new RuntimeException("SQL execution failed", se);
    }
  }

  private Integer countAllTagRel(Long tagId) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement1 = connection.createStatement();
        ResultSet rs1 =
            statement1.executeQuery(
                String.format("SELECT count(*) FROM tag_relation_meta WHERE tag_id = %d", tagId))) {
      if (rs1.next()) {
        return rs1.getInt(1);
      } else {
        throw new RuntimeException("Doesn't contain data");
      }
    } catch (SQLException se) {
      throw new RuntimeException("SQL execution failed", se);
    }
  }

  private void insertDuplicateActiveTagRel(Long tagId) throws SQLException {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          String.format(
              "INSERT INTO tag_relation_meta (tag_id, metadata_object_id, metadata_object_type, tag_value, audit_info, current_version, last_version, deleted_at) "
                  + "SELECT tag_id, metadata_object_id, metadata_object_type, tag_value, audit_info, current_version, last_version, deleted_at "
                  + "FROM tag_relation_meta WHERE tag_id = %d AND deleted_at = 0",
              tagId));
    }
  }

  private void installAssignmentProbe() {
    var configuration =
        SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().getConfiguration();
    if (configuration.getInterceptors().stream().noneMatch(i -> i instanceof AssignmentProbe)) {
      configuration.addInterceptor(new AssignmentProbe());
    }
  }

  /** Provides deterministic two-connection interleavings without changing production mappers. */
  @Intercepts({
    @Signature(
        type = Executor.class,
        method = "update",
        args = {MappedStatement.class, Object.class}),
    @Signature(
        type = Executor.class,
        method = "query",
        args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class})
  })
  public static class AssignmentProbe implements Interceptor {
    private static final ThreadLocal<Consumer<String>> BEFORE = new ThreadLocal<>();

    /** Creates an inactive probe. */
    public AssignmentProbe() {}

    /** {@inheritDoc} */
    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      Consumer<String> before = BEFORE.get();
      if (before != null) {
        before.accept(((MappedStatement) invocation.getArgs()[0]).getId());
      }
      return invocation.proceed();
    }
  }

  private void assertChangedValues(RelationEdgeTarget[] changes, String... expected) {
    Assertions.assertArrayEquals(
        expected,
        Arrays.stream(changes)
            .map(change -> change.relationValue().orElse(null))
            .toArray(String[]::new));
  }

  private Integer countActiveTagRel(Long tagId) {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement1 = connection.createStatement();
        ResultSet rs1 =
            statement1.executeQuery(
                String.format(
                    "SELECT count(*) FROM tag_relation_meta WHERE tag_id = %d AND deleted_at = 0",
                    tagId))) {
      if (rs1.next()) {
        return rs1.getInt(1);
      } else {
        throw new RuntimeException("Doesn't contain data");
      }
    } catch (SQLException se) {
      throw new RuntimeException("SQL execution failed", se);
    }
  }

  private TagEntity createAssignmentModeTag(String name, boolean multiValue) throws IOException {
    TagEntity tag =
        TagEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName(name)
            .withNamespace(NamespaceUtil.ofTag(METALAKE_NAME))
            .withProperties(ImmutableMap.of(Tag.PROPERTY_MULTI_VALUE, Boolean.toString(multiValue)))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TagMetaService.getInstance().insertTag(tag, false);
    return tag;
  }
}
