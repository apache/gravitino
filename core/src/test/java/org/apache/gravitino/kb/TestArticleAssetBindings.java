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

package org.apache.gravitino.kb;

import static org.apache.gravitino.storage.relational.service.GlossaryDomainFixtures.insertDomain;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.UnapprovedTermException;
import org.apache.gravitino.glossary.GlossaryManager;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermSpec;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.SemanticModelEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.KnowledgeBaseArticleMapper;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.TableMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.ThrowableFunction;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.apache.ibatis.session.RowBounds;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

class TestArticleAssetBindings extends TestJDBCBackend {
  private static final String LAKE = "lake";
  private static final Namespace NS = Namespace.of(LAKE, "cat", "sales");
  private final AtomicLong ids = new AtomicLong(100);
  private final ArticleManager articles = new ArticleManager(ids::incrementAndGet, 1024);

  private final BaseCatalog<?> catalog = Mockito.mock(BaseCatalog.class);
  private CatalogManager previousCatalogs;

  @BeforeEach
  void installCatalog() throws Exception {
    var env = GravitinoEnv.getInstance();
    previousCatalogs = (CatalogManager) FieldUtils.readField(env, "catalogManager", true);
    var catalogs = Mockito.mock(CatalogManager.class);
    Mockito.when(catalog.capability()).thenReturn(Capability.DEFAULT);
    Mockito.when(catalogs.doWithCatalog(Mockito.any(), Mockito.any()))
        .thenAnswer(
            call -> {
              ThrowableFunction<BaseCatalog<?>, Object> operation = call.getArgument(1);
              return operation.apply(catalog);
            });
    FieldUtils.writeField(env, "catalogManager", catalogs, true);
  }

  @AfterEach
  void restoreCatalog() throws Exception {
    FieldUtils.writeField(GravitinoEnv.getInstance(), "catalogManager", previousCatalogs, true);
  }

  @TestTemplate
  void catalogRulesApplyToEditsAndReverseLookup() throws Exception {
    Mockito.when(catalog.capability())
        .thenReturn(
            new Capability() {
              @Override
              public CapabilityResult caseSensitiveOnName(Scope scope) {
                return CapabilityResult.unsupported("case insensitive");
              }
            });
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    backend.insert(table(10, "orders", 11), false);
    var created =
        articles.createArticle(
            LAKE, request("guide").addObjects(object("TABLE", "ORDERS"), column("ORDERS")).build());
    assertEquals(
        Set.of(object("TABLE", "orders"), column("orders")),
        Set.copyOf(created.article().objects()));
    for (var name : List.of("orders", "ORDERS")) {
      for (var target : List.of(object("TABLE", name), column(name))) {
        assertEquals(
            "guide",
            articles.listArticlesForObject(LAKE, target, false, 1, 0).articles().get(0).name());
      }
    }
    var removed =
        articles.alterArticle(
            LAKE,
            "guide",
            created.revisionToken(),
            KnowledgeBaseArticleChange.removeObjects(column("ORDERS")));
    assertEquals(List.of(object("TABLE", "orders")), removed.article().objects());
    var missing =
        assertThrows(
            NoSuchMetadataObjectException.class,
            () -> articles.listArticlesForObject(LAKE, object("TABLE", "missing"), false, 1, 0));
    assertTrue(missing.getMessage().contains("missing"));
    assertTrue(missing.getCause() instanceof NoSuchEntityException);
  }

  @TestTemplate
  void columnNamesMustMatchExactlyBeforeAndAfterLocking() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    var original = table(10, "orders", 11);
    backend.insert(original, false);
    var exact = column("orders");
    var padded = ArticleObjectIdentifier.of(exact.type(), exact.namespace(), exact.name() + " ");
    var guide = articles.createArticle(LAKE, request("guide").addObjects(exact).build());

    assertThrows(
        NoSuchMetadataObjectException.class,
        () ->
            articles.alterArticle(
                LAKE,
                "guide",
                guide.revisionToken(),
                KnowledgeBaseArticleChange.removeObjects(padded)));
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> articles.listArticlesForObject(LAKE, padded, false, 1, 0));
    assertEquals(guide.revisionToken(), articles.loadArticle(LAKE, "guide").revisionToken());
    assertEquals(List.of(exact), articles.listAssetBindings(LAKE, "guide", 1, 0).objects());

    var assets = new ArticleAssets(LAKE, false);
    var plan = assets.plan(List.of(new ArticleAssets.Edit(false, List.of(exact))));
    long lakeId = plan.targets().get(exact).ids().namespaceIds()[0];
    backend.update(
        original.nameIdentifier(), EntityType.TABLE, old -> table(10, "orders", 11, padded.name()));
    assertEquals(List.of(padded), articles.listAssetBindings(LAKE, "guide", 1, 0).objects());
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> SessionUtils.doMultipleWithCommit(() -> assets.lock(lakeId, plan)));

    // Restoring the original name with a new ID must also invalidate the plan.
    backend.update(
        original.nameIdentifier(), EntityType.TABLE, old -> table(10, "orders", 12, exact.name()));
    assertTrue(articles.listAssetBindings(LAKE, "guide", 1, 0).objects().isEmpty());
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> SessionUtils.doMultipleWithCommit(() -> assets.lock(lakeId, plan)));
  }

  @TestTemplate
  void listedTableIdentifiersRoundTripAcrossCaseCollisions() throws Exception {
    useQuotedNames(Capability.Scope.TABLE);
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    backend.insert(table(10, "Orders", 11), false);
    backend.insert(table(20, "ORDERS", 21), false);
    var mixed = object("TABLE", "\"Orders\"");
    var upper = object("TABLE", "ORDERS");
    articles.createArticle(LAKE, request("both").addObjects(mixed, upper).build());
    articles.createArticle(LAKE, request("mixed").addObjects(mixed).build());
    articles.createArticle(LAKE, request("upper").addObjects(upper).build());
    var page = articles.listAssetBindings(LAKE, "both", 2, 0);
    assertEquals(List.of(mixed, upper), page.objects());
    assertEquals(
        List.of("both", "mixed"),
        articles.listArticlesForObject(LAKE, page.objects().get(0), false, 2, 0).articles().stream()
            .map(ArticleSummary::name)
            .toList());
    articles.alterArticle(
        LAKE, "both", null, KnowledgeBaseArticleChange.removeObjects(page.objects().get(0)));
    assertEquals(List.of(upper), articles.listAssetBindings(LAKE, "both", 2, 0).objects());

    var mixedColumn = column(mixed.name());
    var upperColumn = column(upper.name());
    articles.createArticle(LAKE, request("columns").addObjects(mixedColumn, upperColumn).build());
    var listed = articles.listAssetBindings(LAKE, "columns", 2, 0).objects();
    assertEquals(List.of(mixedColumn, upperColumn), listed);
    articles.alterArticle(
        LAKE, "columns", null, KnowledgeBaseArticleChange.removeObjects(listed.get(0)));
    assertEquals(List.of(upperColumn), articles.listAssetBindings(LAKE, "columns", 2, 0).objects());
  }

  @TestTemplate
  void editorNormalizesBoundSchemaInsideCatalogCallback() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "Sales");
    var stored = ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "Sales");
    articles.createArticle(LAKE, request("guide").addObjects(stored).build());

    var insideCatalog = new AtomicBoolean();
    var catalogs = GravitinoEnv.getInstance().catalogManager();
    Mockito.doAnswer(
            call -> {
              insideCatalog.set(true);
              try {
                ThrowableFunction<BaseCatalog<?>, Object> operation = call.getArgument(1);
                return operation.apply(catalog);
              } finally {
                insideCatalog.set(false);
              }
            })
        .when(catalogs)
        .doWithCatalog(Mockito.eq(NameIdentifier.of(LAKE, "cat")), Mockito.any());
    Mockito.when(catalog.capability())
        .thenReturn(
            new Capability() {
              @Override
              public String normalizeName(Scope scope, String name) {
                assertTrue(
                    insideCatalog.get(),
                    "Schema normalization must run inside the catalog callback");
                return name.startsWith("\"")
                    ? name.substring(1, name.length() - 1)
                    : name.toUpperCase(Locale.ROOT);
              }
            });

    var quoted =
        ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "\"Sales\"");
    assertEquals(
        List.of(quoted), articles.listAssetIdentifiersForEdit(LAKE, "guide", 1, 0).objects());
  }

  @TestTemplate
  void ordinaryReadsReturnBoundSchemaWhenCatalogCannotLoad() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    var schema = ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "sales");
    articles.createArticle(LAKE, request("guide").addObjects(schema).build());

    CatalogManager catalogs = GravitinoEnv.getInstance().catalogManager();
    Mockito.doThrow(new IllegalStateException("Catalog unavailable"))
        .when(catalogs)
        .doWithCatalog(Mockito.any(), Mockito.any());
    assertEquals(List.of(schema), articles.loadArticle(LAKE, "guide").article().objects());
    assertEquals(List.of(schema), articles.listAssetBindings(LAKE, "guide", 1, 0).objects());
  }

  @TestTemplate
  void editorCanRemoveOneOfTwoSchemasWithCaseCollidingNames() throws Exception {
    useQuotedNames(Capability.Scope.SCHEMA);
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "Sales");
    createAndInsertSchema(LAKE, "cat", "SALES");
    var mixed = ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "\"Sales\"");
    var upper = ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "SALES");
    articles.createArticle(LAKE, request("guide").addObjects(mixed, upper).build());

    var page = articles.listAssetIdentifiersForEdit(LAKE, "guide", 2, 0);
    assertEquals(Set.of(mixed, upper), Set.copyOf(page.objects()));
    var listed = page.objects().stream().filter(mixed::equals).findFirst().orElseThrow();
    articles.alterArticle(LAKE, "guide", null, KnowledgeBaseArticleChange.removeObjects(listed));
    assertEquals(
        List.of(upper), articles.listAssetIdentifiersForEdit(LAKE, "guide", 2, 0).objects());
  }

  @TestTemplate
  void retiredBatchesDoNotRemainInTheCallerSnapshotCache() throws Exception {
    var lake = createAndInsertMakeLake(LAKE);
    var created = articles.createArticle(LAKE, request("guide").build()).article();
    Set<KnowledgeBaseArticleEntity.Binding> retired = new HashSet<>();
    for (int id = 1; id <= 512; id++) {
      retired.add(new KnowledgeBaseArticleEntity.Binding("TABLE", id));
    }
    KnowledgeBaseArticleMetaService.getInstance()
        .update(
            created.nameIdentifier(),
            null,
            old -> old.toBuilder().withBindings(retired).build(),
            (before, after) -> {});
    SqlSessions.readSnapshot(
        () -> {
          var session = SqlSessions.getSqlSession();
          try {
            var executor = (Executor) SystemMetaObject.forObject(session).getValue("executor");
            var statement =
                session
                    .getConfiguration()
                    .getMappedStatement(
                        KnowledgeBaseArticleMapper.class.getName() + ".boundAssets");
            var connection = session.getConnection();
            var page = articles.listAssetBindings(LAKE, "guide", 1, 0);
            assertTrue(page.objects().isEmpty());
            assertFalse(page.hasMore());
            assertSame(connection, session.getConnection());
            Map<String, Object> parameters = new HashMap<>();
            parameters.put("lake", lake.id());
            parameters.put("article", created.id());
            parameters.put("limit", 128);
            for (int id = 0; id <= 512; id += 128) {
              parameters.put(
                  "after", id == 0 ? null : new KnowledgeBaseArticleEntity.Binding("TABLE", id));
              var key =
                  executor.createCacheKey(
                      statement, parameters, RowBounds.DEFAULT, statement.getBoundSql(parameters));
              assertFalse(executor.isCached(statement, key), "Retained binding batch after " + id);
            }
          } finally {
            SqlSessions.closeSqlSession();
          }
          return null;
        });
  }

  @TestTemplate
  void nineTypesResolveAndRoundTripInBoundedPages() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    backend.insert(table(10, "orders", 17), false);
    backend.insert(createViewEntity(11L, NS, "asset"), false);
    backend.insert(createTopicEntity(12L, NS, "asset", AUDIT_INFO), false);
    backend.insert(createFilesetEntity(13L, NS, "asset", AUDIT_INFO), false);
    backend.insert(createModelEntity(14L, NS, "asset", "", 0, Map.of(), AUDIT_INFO), false);
    backend.insert(
        SemanticModelEntity.builder()
            .withId(15L)
            .withName("asset")
            .withNamespace(NS)
            .withAuditInfo(AUDIT_INFO)
            .withProperties(Map.of())
            .withDefinition(
                SemanticModelDefinition.builder()
                    .withDatasets(
                        new Dataset[] {
                          Dataset.builder()
                              .withName("orders")
                              .withSource(NameIdentifier.of("sales", "orders"))
                              .build()
                        })
                    .build())
            .build(),
        false);
    var targets =
        List.of(
            object("TABLE", "orders"),
            object("VIEW", "asset"),
            object("TOPIC", "asset"),
            object("FILESET", "asset"),
            object("MODEL", "asset"),
            object("SEMANTIC_MODEL", "asset"),
            column("orders"),
            ArticleObjectIdentifier.of(MetadataObject.Type.CATALOG, List.of(), "cat"),
            ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "sales"));
    var initial =
        articles.createArticle(
            LAKE,
            request("guide").addObjects(targets.toArray(ArticleObjectIdentifier[]::new)).build());
    assertEquals(Set.copyOf(targets), new HashSet<>(initial.article().objects()));
    for (int i = 0; i < targets.size(); i++) {
      var page = articles.listAssetBindings(LAKE, "guide", 1, i);
      assertEquals(initial.article().objects().subList(i, i + 1), page.objects());
      assertEquals(i + 1 < targets.size(), page.hasMore());
      var loaded = articles.loadArticle(LAKE, "guide", 1, i).article();
      assertEquals(page.objects(), loaded.objects());
      assertEquals(page.hasMore(), loaded.objectsHasMore());
      assertEquals(
          "guide",
          articles
              .listArticlesForObject(LAKE, targets.get(i), false, 1, 0)
              .articles()
              .get(0)
              .name());
    }
    assertTrue(articles.listAssetBindings(LAKE, "guide", 1, Integer.MAX_VALUE).objects().isEmpty());
    assertThrows(
        IllegalArgumentException.class, () -> articles.listAssetBindings(LAKE, "guide", 0, 0));
    assertEquals(
        initial.revisionToken(),
        articles
            .alterArticle(
                LAKE, "guide", null, KnowledgeBaseArticleChange.addObjects(column("orders")))
            .revisionToken());
  }

  @TestTemplate
  void nestedSchemaBindingsReturnLogicalNames() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales:retail");
    createAndInsertTableEntity(Namespace.of(LAKE, "cat", "sales:retail"), "orders");
    var schema =
        ArticleObjectIdentifier.of(MetadataObject.Type.SCHEMA, List.of("cat"), "sales:retail");
    var table =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.TABLE, List.of("cat", "sales:retail"), "orders");
    var created = articles.createArticle(LAKE, request("guide").addObjects(schema, table).build());
    assertEquals(Set.of(schema, table), Set.copyOf(created.article().objects()));
    var page = articles.listAssetBindings(LAKE, "guide", 2, 0);
    assertEquals(created.article().objects(), page.objects());
    for (var object : page.objects()) {
      var reverse = articles.listArticlesForObject(LAKE, object, false, 1, 0);
      assertEquals("guide", reverse.articles().get(0).name());
    }
  }

  @TestTemplate
  void columnFollowsTableRenameAndNeverRebindsToReplacement() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    var table = table(10, "orders", 11);
    backend.insert(table, false);
    var initial =
        articles.createArticle(LAKE, request("guide").addObjects(column("orders")).build());
    assertThrows(
        NoSuchMetadataObjectException.class,
        () ->
            articles.alterArticle(
                LAKE,
                "guide",
                null,
                KnowledgeBaseArticleChange.updateTitle("Changed"),
                KnowledgeBaseArticleChange.removeObjects(column("orders")),
                KnowledgeBaseArticleChange.addObjects(object("TABLE", "missing"))));
    assertEquals(initial.revisionToken(), articles.loadArticle(LAKE, "guide").revisionToken());
    backend.update(table.nameIdentifier(), EntityType.TABLE, old -> table(10, "renamed", 11));
    assertEquals(
        List.of(column("renamed")), articles.loadArticle(LAKE, "guide").article().objects());
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> articles.listArticlesForObject(LAKE, column("orders"), false, 1, 0));
    backend.delete(NameIdentifier.of(NS, "renamed"), EntityType.TABLE, false);
    backend.insert(table(20, "renamed", 21), false);
    assertTrue(
        articles.listArticlesForObject(LAKE, column("renamed"), true, 2, 0).articles().isEmpty());
    var page = articles.listAssetBindings(LAKE, "guide", 1, 0);
    assertTrue(page.objects().isEmpty());
    assertFalse(page.hasMore());
    assertEquals(
        initial.revisionToken(),
        articles
            .alterArticle(
                LAKE, "guide", null, KnowledgeBaseArticleChange.removeObjects(column("renamed")))
            .revisionToken());
    var changed =
        articles.alterArticle(
            LAKE,
            "guide",
            initial.revisionToken(),
            KnowledgeBaseArticleChange.updateTitle("Changed"),
            KnowledgeBaseArticleChange.addObjects(column("renamed")));
    assertEquals(2, changed.article().revision());
    assertEquals(List.of(column("renamed")), changed.article().objects());
    assertTrue(
        articles
            .alterArticle(
                LAKE,
                "guide",
                changed.revisionToken(),
                KnowledgeBaseArticleChange.removeObjects(column("renamed")))
            .article()
            .objects()
            .isEmpty());
  }

  @TestTemplate
  void mixedEditsAndReadsAcrossRetiredBindings() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    backend.insert(table(500, "orders", 501), false);
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    var glossary = new GlossaryManager(ids::incrementAndGet, false);
    glossary.createTerm(LAKE, TermSpec.builder("Cost").build());
    glossary.createTerm(
        LAKE, TermSpec.builder("Draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    var initial = articles.createArticle(LAKE, request("guide").build());
    var domain = KnowledgeBaseArticleChange.updateDomains(new String[] {"Sales"});
    var body =
        KnowledgeBaseArticleChange.updateBody(
            ArticleBody.of(ArticleBody.Format.MARKDOWN, "changed"));
    var asset = KnowledgeBaseArticleChange.addObjects(column("orders"));
    assertThrows(
        UnapprovedTermException.class,
        () ->
            articles.alterArticle(
                LAKE,
                "guide",
                initial.revisionToken(),
                domain,
                asset,
                body,
                KnowledgeBaseArticleChange.addTerms("Draft")));
    assertEquals(initial.revisionToken(), articles.loadArticle(LAKE, "guide").revisionToken());
    assertEquals("body", articles.getArticleContent(LAKE, "guide").body().content());
    var mixed =
        articles.alterArticle(
            LAKE,
            "guide",
            initial.revisionToken(),
            domain,
            asset,
            body,
            KnowledgeBaseArticleChange.addTerms("Cost"));
    assertEquals(2, mixed.article().revision());
    assertEquals(List.of("Sales"), mixed.article().domains());
    assertEquals("Cost", mixed.article().terms().get(0).name());
    assertEquals(List.of(column("orders")), mixed.article().objects());
    var stored = KnowledgeBaseArticleMetaService.getInstance();
    stored.update(
        mixed.article().nameIdentifier(),
        null,
        article -> {
          var bindings = new HashSet<>(article.bindings());
          for (int id = 1; id <= 130; id++) {
            bindings.add(new KnowledgeBaseArticleEntity.Binding("TABLE", id));
          }
          return article.toBuilder().withBindings(bindings).build();
        },
        (before, after) -> {});
    var page = articles.listAssetBindings(LAKE, "guide", 1, 0);
    assertEquals(List.of(column("orders")), page.objects());
    assertFalse(page.hasMore());
    assertTrue(articles.listAssetBindings(LAKE, "guide", 1, 1).objects().isEmpty());
  }

  @TestTemplate
  void replacementBetweenPlanningAndLockRollsBackTheEdit() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    var original = table(10, "orders", 11);
    backend.insert(original, false);
    var guide = articles.createArticle(LAKE, request("guide").build());
    var service = TableMetaService.getInstance();
    var intercepted = Mockito.mock(TableMetaService.class, AdditionalAnswers.delegatesTo(service));
    var peer = Executors.newSingleThreadExecutor();
    try {
      Mockito.doAnswer(
              call -> {
                Long observed = service.getTableIdBySchemaIdAndName(call.getArgument(0), "orders");
                peer.submit(
                        () -> {
                          backend.delete(original.nameIdentifier(), EntityType.TABLE, false);
                          backend.insert(table(20, "orders", 21), false);
                          return null;
                        })
                    .get(20, TimeUnit.SECONDS);
                return observed;
              })
          .when(intercepted)
          .getTableIdBySchemaIdAndName(Mockito.anyLong(), Mockito.eq("orders"));
      try (var services = Mockito.mockStatic(TableMetaService.class)) {
        services.when(TableMetaService::getInstance).thenReturn(intercepted);
        var failure =
            assertThrows(
                NoSuchMetadataObjectException.class,
                () ->
                    articles.alterArticle(
                        LAKE,
                        "guide",
                        guide.revisionToken(),
                        KnowledgeBaseArticleChange.updateTitle("Changed"),
                        KnowledgeBaseArticleChange.addObjects(object("TABLE", "orders"))));
        assertTrue(failure.getMessage().contains(original.nameIdentifier().toString()));
        assertTrue(failure.getCause() instanceof NoSuchEntityException);
      }
      assertEquals(guide.revisionToken(), articles.loadArticle(LAKE, "guide").revisionToken());
      assertTrue(articles.listAssetBindings(LAKE, "guide", 1, 0).objects().isEmpty());
    } finally {
      peer.shutdownNow();
    }
  }

  @TestTemplate
  void latestColumnDeleteHidesOlderVersionsAndSameNameReadd() throws Exception {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "cat");
    createAndInsertSchema(LAKE, "cat", "sales");
    var original = table(10, "orders", 11);
    backend.insert(original, false);
    var guide = articles.createArticle(LAKE, request("guide").addObjects(column("orders")).build());
    var empty =
        TableEntity.builder()
            .withId(10L)
            .withName("orders")
            .withNamespace(NS)
            .withColumns(List.of())
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.update(original.nameIdentifier(), EntityType.TABLE, old -> empty);
    assertTrue(articles.listAssetBindings(LAKE, "guide", 1, 0).objects().isEmpty());
    assertThrows(
        NoSuchMetadataObjectException.class,
        () -> articles.listArticlesForObject(LAKE, column("orders"), true, 1, 0));
    backend.update(original.nameIdentifier(), EntityType.TABLE, old -> table(10, "orders", 21));
    assertEquals(guide.revisionToken(), articles.loadArticle(LAKE, "guide").revisionToken());
    assertTrue(
        articles.listArticlesForObject(LAKE, column("orders"), true, 1, 0).articles().isEmpty());
    assertTrue(articles.listAssetBindings(LAKE, "guide", 1, 0).objects().isEmpty());
  }

  private static ArticleCreate.Builder request(String name) {
    return ArticleCreate.builder()
        .withName(name)
        .withTitle(name)
        .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"));
  }

  private static TableEntity table(long id, String name, long columnId) {
    return table(id, name, columnId, "total.amount");
  }

  private static TableEntity table(long id, String name, long columnId, String columnName) {
    var column =
        ColumnEntity.builder()
            .withId(columnId)
            .withName(columnName)
            .withPosition(0)
            .withDataType(Types.IntegerType.get())
            .withNullable(true)
            .withAutoIncrement(false)
            .withAuditInfo(AUDIT_INFO)
            .build();
    return TableEntity.builder()
        .withId(id)
        .withName(name)
        .withNamespace(NS)
        .withColumns(List.of(column))
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private static ArticleObjectIdentifier column(String table) {
    return ArticleObjectIdentifier.of(
        MetadataObject.Type.COLUMN, List.of("cat", "sales", table), "total.amount");
  }

  private void useQuotedNames(Capability.Scope quotedScope) {
    Mockito.when(catalog.capability())
        .thenReturn(
            new Capability() {
              @Override
              public String normalizeName(Scope scope, String name) {
                if (scope != quotedScope) {
                  return name;
                }
                return name.startsWith("\"") && name.endsWith("\"")
                    ? name.substring(1, name.length() - 1).replace("\"\"", "\"")
                    : name.toUpperCase(Locale.ROOT);
              }
            });
  }

  private static ArticleObjectIdentifier object(String type, String name) {
    return ArticleObjectIdentifier.of(
        MetadataObject.Type.valueOf(type), List.of("cat", "sales"), name);
  }
}
