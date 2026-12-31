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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.UserGroup;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.authorization.OwnerManager;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.apache.gravitino.authorization.SecurableObject;
import org.apache.gravitino.authorization.SecurableObjects;
import org.apache.gravitino.catalog.CatalogManager;
import org.apache.gravitino.connector.BaseCatalog;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.connector.capability.CapabilityResult;
import org.apache.gravitino.domain.DefinitionMember;
import org.apache.gravitino.domain.DefinitionMemberPage;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.DomainManager;
import org.apache.gravitino.exceptions.ArticleRevisionConflictException;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchKnowledgeBaseArticleException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.UnapprovedTermException;
import org.apache.gravitino.glossary.GlossaryManager;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermChange;
import org.apache.gravitino.glossary.TermSpec;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.RoleEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.policy.PolicyManager;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.server.authorization.DomainAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.server.authorization.jcasbin.JcasbinAuthorizer;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.DomainMemberMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.service.DomainMetaService;
import org.apache.gravitino.storage.relational.service.DomainRelService;
import org.apache.gravitino.storage.relational.service.GlossaryDomainFixtures;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.TransactionHook;
import org.apache.gravitino.storage.relational.service.OrphanedMetadataObjectRelationService;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.TagManager;
import org.apache.gravitino.utils.MetadataObjectUtil;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.gravitino.utils.ThrowableFunction;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.ResultHandler;
import org.apache.ibatis.session.RowBounds;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/** Exercises Article operations against real role, principal and owner rows. */
class TestArticleAuthorization extends TestJDBCBackend {
  private static final String LAKE = "articles";
  private final AtomicLong ids = new AtomicLong(100);
  private final ArticleManager manager = new ArticleManager(ids::incrementAndGet, 1024, true);
  private final GravitinoEnv env = GravitinoEnv.getInstance();
  private GravitinoAuthorizer previous;
  private EntityStore previousStore;
  private CatalogManager previousCatalogs;
  private final CatalogManager catalogs = Mockito.mock(CatalogManager.class);
  private JcasbinAuthorizer nodeA;
  private OwnerManager owners;

  @BeforeEach
  void setUpAuthorization() throws Exception {
    previous = env.gravitinoAuthorizer();
    previousStore = (EntityStore) FieldUtils.readField(env, "entityStore", true);
    previousCatalogs = (CatalogManager) FieldUtils.readField(env, "catalogManager", true);
    FieldUtils.writeField(env, "catalogManager", catalogs, true);
    Config config = env.config();
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS))
        .thenReturn(3600L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE)).thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE)).thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE))
        .thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS))
        .thenReturn(3600L);
    RelationalEntityStore store = RelationalEntityStore.forOfflineMigration(backend, config);
    // The fixture owns the database lifecycle. Expose only EntityStore to avoid registering an
    // entity-change listener on the offline store, which has no background workers.
    FieldUtils.writeField(
        env,
        "entityStore",
        Mockito.mock(EntityStore.class, AdditionalAnswers.delegatesTo(store)),
        true);
    owners = new OwnerManager(store);
    createAndInsertMakeLake(LAKE);
    role("view", Privileges.allow("VIEW_DEFINITION"));
    role("create", Privileges.allow("CREATE_DEFINITION"));
    role("manage", Privileges.allow("MANAGE_DEFINITIONS"));
    role("denyView", Privileges.deny("VIEW_DEFINITION"));
    role("denyCreate", Privileges.deny("CREATE_DEFINITION"));
    role("denyManage", Privileges.deny("MANAGE_DEFINITIONS"));
    user("viewer", "view");
    user("writer", "create");
    user("writer2", "create");
    user("admin", "manage");
    user("denied", "manage", "denyView");
    user("noCreate", "manage", "denyCreate");
    user("noManage", "manage", "denyManage");
    user("outsider");
    user("lakeOwner");
    OwnerMetaService.getInstance()
        .setOwner(
            NameIdentifier.of(LAKE),
            Entity.EntityType.METALAKE,
            NameIdentifierUtil.ofUser(LAKE, "lakeOwner"),
            Entity.EntityType.USER);
    nodeA = new JcasbinAuthorizer();
    nodeA.initialize();
    env.setGravitinoAuthorizer(nodeA);
  }

  @AfterEach
  void tearDownAuthorization() throws Exception {
    try {
      if (nodeA != null) {
        nodeA.close();
      }
    } finally {
      env.setGravitinoAuthorizer(previous);
      FieldUtils.writeField(env, "entityStore", previousStore, true);
      FieldUtils.writeField(env, "catalogManager", previousCatalogs, true);
      Mockito.verifyNoInteractions(catalogs);
    }
  }

  @TestTemplate
  void revisionReadsRequireCurrentArticleVisibilityEvenForAnEmptyPage() throws Exception {
    as("writer", () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("viewer", () -> manager.listArticleRevisions(LAKE, "draft", 1, 1)));
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("viewer", () -> manager.getArticleRevision(LAKE, "draft", 1)));
    assertEquals(
        1L, as("writer", () -> manager.getArticleRevision(LAKE, "draft", 1)).article().revision());
  }

  @TestTemplate
  void summaryPagesApplyDraftVisibilityAndTypedOwnershipBeforeOffset() throws Exception {
    var publicArticle =
        as("writer", () -> manager.createArticle(LAKE, article("a", ArticleStatus.PUBLISHED)));
    var draft = as("writer", () -> manager.createArticle(LAKE, article("b", ArticleStatus.DRAFT)));
    as("writer2", () -> manager.createArticle(LAKE, article("c", ArticleStatus.DEPRECATED)));
    as("writer", () -> manager.createArticle(LAKE, article("d", ArticleStatus.DRAFT)));
    var page = ArticleListFilter.builder().withLimit(1);
    assertTrue(as("viewer", () -> manager.listArticleSummaries(LAKE, page.build())).hasMore());
    var last = as("viewer", () -> manager.listArticleSummaries(LAKE, page.withOffset(1).build()));
    assertEquals(List.of("c"), summaryNames(last));
    assertFalse(last.hasMore());
    assertTrue(
        as("denied", () -> manager.listArticleSummaries(LAKE, page.withOffset(0).build()))
            .articles()
            .isEmpty());

    var drafts = ArticleListFilter.builder().withStatus(ArticleStatus.DRAFT);
    assertEquals(
        List.of("b", "d"),
        summaryNames(as("admin", () -> manager.listArticleSummaries(LAKE, drafts.build()))));
    backend.insert(
        createGroupEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "writer",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    as(
        "writer",
        () -> {
          owners.setOwner(
              LAKE,
              MetadataObjects.of(null, "b", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE),
              "writer",
              Owner.Type.GROUP);
          return null;
        });
    var userOwner = publicArticle.article().owner();
    assertEquals(
        List.of("d"),
        summaryNames(
            as(
                "writer",
                () -> manager.listArticleSummaries(LAKE, drafts.withOwner(userOwner).build()))));
    var group = as("admin", () -> manager.loadArticle(LAKE, "b")).article().owner();
    assertEquals("writer", group.name());
    assertEquals(Owner.Type.GROUP, group.type());
    assertTrue(
        as("writer2", () -> manager.listArticleSummaries(LAKE, drafts.withOwner(group).build()))
            .articles()
            .isEmpty());
    var member = new UserPrincipal("writer2", List.of(new UserGroup(Optional.empty(), "writer")));
    var memberDrafts =
        PrincipalUtils.doAs(member, () -> manager.listArticleSummaries(LAKE, drafts.build()));
    assertEquals(List.of("b"), summaryNames(memberDrafts));
    assertEquals(group.type(), memberDrafts.articles().get(0).owner().type());
    assertEquals(draft.article().auditInfo(), memberDrafts.articles().get(0).auditInfo());
    assertTrue(
        PrincipalUtils.doAs(
                member,
                () -> manager.listArticleSummaries(LAKE, drafts.withOwner(userOwner).build()))
            .articles()
            .isEmpty());
  }

  @TestTemplate
  void summaryUsesTheNewestLiveOwnerForBothFilteringAndDisplay() throws Exception {
    var guide =
        as("writer", () -> manager.createArticle(LAKE, article("guide", ArticleStatus.DRAFT)));
    long oldGroup = ids.incrementAndGet();
    backend.insert(
        createGroupEntity(
            oldGroup,
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "former",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    // Older stores can contain two live owner rows for one object. The later timestamp wins,
    // even when the stale row has the higher relation ID.
    try (var session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        var statement =
            session
                .getConnection()
                .prepareStatement(
                    "INSERT INTO owner_meta (metalake_id, owner_id, owner_type, metadata_object_id, metadata_object_type,"
                        + " audit_info, current_version, last_version, deleted_at, updated_at)"
                        + " SELECT metalake_id, ?, 'GROUP', metadata_object_id, metadata_object_type,"
                        + " audit_info, current_version, last_version, 0, 0 FROM owner_meta"
                        + " WHERE metadata_object_id=? AND metadata_object_type='KNOWLEDGE_BASE_ARTICLE' AND deleted_at=0")) {
      statement.setLong(1, oldGroup);
      statement.setLong(2, guide.article().id());
      assertEquals(1, statement.executeUpdate());
    }
    var page =
        as(
            "writer",
            () ->
                manager.listArticleSummaries(
                    LAKE, ArticleListFilter.builder().withOwner(guide.article().owner()).build()));
    assertEquals(List.of("guide"), summaryNames(page));
    assertEquals("writer", page.articles().get(0).owner().name());
    assertEquals(Owner.Type.USER, page.articles().get(0).owner().type());
    var former = new UserPrincipal("writer2", List.of(new UserGroup(Optional.empty(), "former")));
    assertTrue(
        PrincipalUtils.doAs(
                former,
                () -> manager.listArticleSummaries(LAKE, ArticleListFilter.builder().build()))
            .articles()
            .isEmpty());
  }

  @TestTemplate
  void domainAndTermSearchProjectsOnlyReadableMembershipsAndChecksHiddenTargets() throws Exception {
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    insertDomain(LAKE, "Billing", Domain.Status.PUBLISHED, "Finance", AUDIT_INFO);
    insertDomain(LAKE, "Private", Domain.Status.DRAFT, "Finance", AUDIT_INFO);
    role(
        "financeReader",
        SecurableObjects.parse(
            "Finance", MetadataObject.Type.DOMAIN, List.of(Privileges.allow("USE_DOMAIN"))));
    user("analyst", "view", "financeReader");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as("writer", () -> glossary.createTerm(LAKE, TermSpec.builder("Revenue").build()));
    as("writer", () -> glossary.createTerm(LAKE, TermSpec.builder("Internal").build()));
    as(
        "lakeOwner",
        () -> {
          Supplier<ArticleCreate.Builder> refund =
              () ->
                  ArticleCreate.builder()
                      .withTitle("Refund")
                      .addTerms("Revenue", "Internal")
                      .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"));
          manager.createArticle(
              LAKE, refund.get().addDomains("Private").withName("hidden-domain").build());
          manager.createArticle(
              LAKE, refund.get().withName("visible").addDomains("Billing").build());
          manager.createArticle(
              LAKE,
              refund
                  .get()
                  .addDomains("Private")
                  .withName("draft")
                  .withStatus(ArticleStatus.DRAFT)
                  .build());
          return glossary.alterTerm(
              LAKE, "Internal", TermChange.setStatus(GlossaryTerm.Status.DRAFT));
        });

    var filter =
        ArticleListFilter.builder()
            .withDomain("Finance")
            .withTerm("Revenue")
            .withQuery("REFUND")
            .withLimit(1);
    var page = as("analyst", () -> manager.listArticleSummaries(LAKE, filter.build()));
    assertEquals(List.of("visible"), summaryNames(page));
    assertFalse(page.hasMore());
    var summary = page.articles().get(0);
    assertEquals(List.of("Billing"), List.of(summary.domains()));
    assertEquals(1, summary.terms().length);
    assertEquals("Revenue", summary.terms()[0].name());
    assertFalse(summary.termsHasMore());
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "analyst",
                () ->
                    manager.listArticleSummaries(
                        LAKE, filter.withTerm("Internal").withQuery("absent").build())));
    assertThrows(
        NoSuchDomainException.class,
        () ->
            as(
                "analyst",
                () ->
                    manager.listArticleSummaries(
                        LAKE, filter.withTerm("Revenue").withDomain("Private").build())));
    createAndInsertCatalog(LAKE, "warehouse");
    var hiddenAsset =
        ArticleObjectIdentifier.of(MetadataObject.Type.CATALOG, List.of(), "warehouse");
    assertThrows(
        NoSuchMetadataObjectException.class,
        () ->
            as(
                "analyst",
                () ->
                    manager.listArticleSummaries(
                        LAKE, filter.withDomain("Finance").withObject(hiddenAsset).build())));
  }

  @TestTemplate
  void testReadEditAndDelete() throws Exception {
    var draft =
        as("writer", () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    as("writer", () -> manager.createArticle(LAKE, article("published", ArticleStatus.PUBLISHED)));
    as(
        "writer",
        () -> manager.createArticle(LAKE, article("deprecated", ArticleStatus.DEPRECATED)));
    for (String viewer : List.of("viewer", "writer2", "noManage", "denied", "outsider")) {
      as(
          viewer,
          () -> {
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.loadArticle(LAKE, "draft"));
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.getArticleContent(LAKE, "draft"));
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.alterArticle(LAKE, "draft", "malformed"));
            assertFalse(manager.deleteArticle(LAKE, "draft"));
            return null;
          });
    }
    assertEquals(
        List.of("published", "deprecated"),
        as(
            "viewer",
            () ->
                manager.listArticles(LAKE).stream()
                    .map(KnowledgeBaseArticleEntity::name)
                    .toList()));
    assertTrue(as("denied", () -> manager.listArticles(LAKE)).isEmpty());
    assertEquals(
        "body", as("viewer", () -> manager.getArticleContent(LAKE, "deprecated")).body().content());
    for (String actor : List.of("viewer", "writer2", "noManage")) {
      as(
          actor,
          () -> {
            assertThrows(
                ForbiddenException.class,
                () -> manager.alterArticle(LAKE, "published", "malformed"));
            assertThrows(ForbiddenException.class, () -> manager.deleteArticle(LAKE, "published"));
            return null;
          });
    }
    for (String actor : List.of("writer", "admin", "noCreate")) {
      assertEquals(draft, as(actor, () -> manager.loadArticle(LAKE, "draft")));
    }
    for (String actor : List.of("viewer", "denied", "noCreate")) {
      assertThrows(
          ForbiddenException.class,
          () ->
              as(
                  actor,
                  () -> manager.createArticle(LAKE, article(actor, ArticleStatus.PUBLISHED))));
    }
    assertEquals(
        2,
        as(
                "admin",
                () ->
                    manager.alterArticle(
                        LAKE,
                        "draft",
                        draft.revisionToken(),
                        KnowledgeBaseArticleChange.updateComment("ok")))
            .article()
            .revision());
    assertTrue(as("writer", () -> manager.deleteArticle(LAKE, "draft")));
    assertTrue(as("admin", () -> manager.deleteArticle(LAKE, "published")));
  }

  @TestTemplate
  void listsMixedDraftOwnersWithOneBatchLookup() throws Exception {
    var published =
        as(
            "writer2",
            () -> manager.createArticle(LAKE, article("public", ArticleStatus.PUBLISHED)));
    var mine =
        as("writer", () -> manager.createArticle(LAKE, article("mine", ArticleStatus.DRAFT)));
    var theirs =
        as("writer", () -> manager.createArticle(LAKE, article("theirs", ArticleStatus.DRAFT)));
    var shared =
        as("writer2", () -> manager.createArticle(LAKE, article("shared", ArticleStatus.DRAFT)));
    backend.insert(
        createGroupEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "authors",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    as(
        "writer2",
        () -> {
          owners.setOwner(
              LAKE,
              MetadataObjects.of(null, "shared", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE),
              "authors",
              Owner.Type.GROUP);
          return null;
        });
    // A second live assignment must supersede the earlier one just as it does on a single read.
    var newer =
        POConverters.initializeOwnerRelPOsWithVersion(
            backend.get(NameIdentifier.of(LAKE), Entity.EntityType.METALAKE).id(),
            "USER",
            backend.get(NameIdentifierUtil.ofUser(LAKE, "writer2"), Entity.EntityType.USER).id(),
            "KNOWLEDGE_BASE_ARTICLE",
            theirs.article().id());
    SessionUtils.doWithCommit(OwnerMetaMapper.class, m -> m.insertOwnerRel(newer));
    var member = new UserPrincipal("writer", List.of(new UserGroup(Optional.empty(), "authors")));
    PrincipalUtils.doAs(
        member,
        () -> {
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class, () -> manager.loadArticle(LAKE, "theirs"));
          try (var queries = ArticleQueries.record()) {
            assertEquals(
                List.of(published.article().id(), mine.article().id(), shared.article().id()),
                manager.listArticles(LAKE).stream().map(KnowledgeBaseArticleEntity::id).toList());
            assertEquals(1, queries.count("listCurrentOwnerAssignments"));
            assertEquals(
                0, queries.count("selectOwnerByMetadataObjectIdAndType.KNOWLEDGE_BASE_ARTICLE"));
          }
          return null;
        });
  }

  @TestTemplate
  void getAndTransferUseNewestLiveAssignment() throws Exception {
    long groupId = ids.incrementAndGet();
    backend.insert(
        createGroupEntity(
            groupId,
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "authors",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    long writer2 =
        backend.get(NameIdentifierUtil.ofUser(LAKE, "writer2"), Entity.EntityType.USER).id();
    for (Owner.Type ownerType : List.of(Owner.Type.USER, Owner.Type.GROUP)) {
      String name = ownerType == Owner.Type.USER ? "two-users" : "user-and-group";
      long id =
          as("writer", () -> manager.createArticle(LAKE, article(name, ArticleStatus.PUBLISHED)))
              .article()
              .id();
      MetadataObject object =
          MetadataObjects.of(null, name, MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
      // The two user assignments share a timestamp, so the later row ID decides the owner.
      try (var session =
              SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
          var insert =
              session
                  .getConnection()
                  .prepareStatement(
                      """
              INSERT INTO owner_meta (metalake_id, metadata_object_id, metadata_object_type, owner_id,
                  owner_type, audit_info, current_version, last_version, deleted_at, updated_at)
              SELECT metalake_id, metadata_object_id, metadata_object_type, ?, ?, audit_info,
                  current_version, last_version, deleted_at, updated_at + ?
              FROM owner_meta WHERE metadata_object_id = ? AND metadata_object_type = 'KNOWLEDGE_BASE_ARTICLE'
                  AND deleted_at = 0
              """)) {
        insert.setLong(1, ownerType == Owner.Type.USER ? writer2 : groupId);
        insert.setString(2, ownerType.name());
        insert.setLong(3, ownerType == Owner.Type.USER ? 0 : 1);
        insert.setLong(4, id);
        assertEquals(1, insert.executeUpdate());
      }
      as(
          "lakeOwner",
          () -> {
            Owner current = owners.getOwner(LAKE, object).orElseThrow();
            assertEquals(ownerType, current.type());
            assertEquals(ownerType == Owner.Type.USER ? "writer2" : "authors", current.name());
            try (var queries = ArticleQueries.record()) {
              owners.setOwner(LAKE, object, "viewer", Owner.Type.USER);
              assertEquals(1, queries.count("lockArticleId"));
              assertEquals(0, queries.count("lock"));
              assertEquals(0, queries.count("joined"));
            }
            assertEquals("viewer", owners.getOwner(LAKE, object).orElseThrow().name());
            return null;
          });
    }
  }

  @TestTemplate
  void preparesHtmlOnceAcrossAuthorizedNameRetries() throws Exception {
    as("writer", () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED)));
    ArticleCreate request =
        Mockito.spy(
            ArticleCreate.builder()
                .withTitle("Guide")
                .withBody(
                    ArticleBody.of(ArticleBody.Format.HTML, "<p onclick='ignored()'>hello</p>"))
                .build());
    assertThrows(
        ForbiddenException.class, () -> as("viewer", () -> manager.createArticle(LAKE, request)));
    Mockito.verify(request, Mockito.never()).body();
    var result = as("writer", () -> manager.createArticle(LAKE, request));
    assertEquals("guide-2", result.article().name());
    Mockito.verify(request).body();
    assertEquals(
        "<p>hello</p>",
        as("writer", () -> manager.getArticleContent(LAKE, "guide-2")).body().content());
  }

  @TestTemplate
  void ownerReadsCheckVisibilityWithoutMaterializingRelations() throws Exception {
    as("writer", () -> manager.createArticle(LAKE, article("published", ArticleStatus.PUBLISHED)));
    MetadataObject object =
        MetadataObjects.of(null, "published", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
    var names =
        NameIdentifierUtil.splitNameIdentifier(
            LAKE,
            Entity.EntityType.KNOWLEDGE_BASE_ARTICLE,
            MetadataObjectUtil.toEntityIdent(LAKE, object));
    as(
        "viewer",
        () -> {
          var evaluator =
              new AuthorizationExpressionEvaluator(
                  AuthorizationExpressionConstants.CAN_ACCESS_METADATA, nodeA);
          try (var queries = ArticleQueries.record()) {
            assertTrue(
                evaluator.evaluate(
                    names,
                    new AuthorizationRequestContext(),
                    PrincipalUtils.getCurrentPrincipal(),
                    Optional.of(object.type().name())));
            assertEquals(1, queries.count("ids"));
            assertEquals("writer", owners.getOwner(LAKE, object).orElseThrow().name());
            assertTrue(queries.count("ids") >= 2);
            assertEquals(0, queries.count("joined"));
          }
          return null;
        });
  }

  @TestTemplate
  void customProviderDefaultsDenyArticleAccessAndHonorSingleOwnerOverride() throws Exception {
    var provider = Mockito.mock(GravitinoAuthorizer.class, Mockito.CALLS_REAL_METHODS);
    for (var privilege :
        List.of(Privilege.Name.VIEW_DEFINITION, Privilege.Name.CREATE_DEFINITION)) {
      Mockito.when(
              provider.authorize(
                  Mockito.any(),
                  Mockito.eq(LAKE),
                  Mockito.any(),
                  Mockito.eq(privilege),
                  Mockito.any()))
          .thenReturn(true);
    }
    env.setGravitinoAuthorizer(provider);
    as(
        "writer",
        () -> {
          var draft = manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT));
          var published =
              manager.createArticle(LAKE, article("published", ArticleStatus.PUBLISHED));
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class, () -> manager.loadArticle(LAKE, "draft"));
          assertEquals(List.of(published.article()), manager.listArticles(LAKE));
          assertThrows(
              ForbiddenException.class,
              () ->
                  owners.getOwner(
                      LAKE,
                      MetadataObjects.of(
                          null, "published", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE)));
          Mockito.when(
                  provider.isArticleOwner(
                      Mockito.any(),
                      Mockito.eq(LAKE),
                      Mockito.eq(draft.article().id()),
                      Mockito.any()))
              .thenReturn(true);
          assertEquals(draft, manager.loadArticle(LAKE, "draft"));
          assertEquals(List.of(draft.article(), published.article()), manager.listArticles(LAKE));
          owners.setOwner(
              LAKE,
              MetadataObjects.of(null, "draft", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE),
              "writer2",
              Owner.Type.USER);
          long writerId =
              backend.get(NameIdentifierUtil.ofUser(LAKE, "writer"), Entity.EntityType.USER).id();
          Mockito.verify(provider)
              .handleMetadataOwnerChange(
                  LAKE,
                  writerId,
                  draft.article().nameIdentifier(),
                  Entity.EntityType.KNOWLEDGE_BASE_ARTICLE);
          return null;
        });
  }

  @TestTemplate
  void metadataProjectsTheCurrentOwnerOnCreateLoadAndEdit() throws Exception {
    var created =
        as("writer", () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED)));
    assertEquals("writer", created.article().owner().name());
    assertEquals(Owner.Type.USER, created.article().owner().type());
    backend.insert(
        createGroupEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "editors",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    as(
        "writer",
        () -> {
          owners.setOwner(
              LAKE,
              MetadataObjects.of(null, "guide", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE),
              "editors",
              Owner.Type.GROUP);
          return null;
        });
    var loaded = as("viewer", () -> manager.loadArticle(LAKE, "guide"));
    assertEquals("editors", loaded.article().owner().name());
    assertEquals(Owner.Type.GROUP, loaded.article().owner().type());
    assertEquals(created.revisionToken(), loaded.revisionToken());
    var edited =
        as(
            "admin",
            () ->
                manager.alterArticle(
                    LAKE,
                    "guide",
                    loaded.revisionToken(),
                    KnowledgeBaseArticleChange.updateTitle("Updated guide")));
    assertEquals("editors", edited.article().owner().name());
    assertEquals(Owner.Type.GROUP, edited.article().owner().type());
  }

  @TestTemplate
  void transferUsesCurrentUserOrGroupAndPreservesRevision() throws Exception {
    var draft =
        as("writer", () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    MetadataObject object =
        MetadataObjects.of(null, "draft", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
    backend.insert(
        createGroupEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofGroupNamespace(LAKE),
            "authors",
            AUDIT_INFO,
            List.of(),
            List.of()),
        false);
    as(
        "writer",
        () -> {
          assertEquals("writer", owners.getOwner(LAKE, object).orElseThrow().name());
          assertTrue(
              nodeA.hasSetOwnerPermission(
                  LAKE, object.type().name(), object.name(), new AuthorizationRequestContext()));
          owners.setOwners(LAKE, List.of(object, object), "authors", Owner.Type.GROUP);
          return null;
        });
    as(
        "admin",
        () -> {
          assertFalse(
              nodeA.hasSetOwnerPermission(
                  LAKE, object.type().name(), object.name(), new AuthorizationRequestContext()));
          assertThrows(
              ForbiddenException.class,
              () -> owners.setOwner(LAKE, object, "writer", Owner.Type.USER));
          return null;
        });
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("writer", () -> manager.loadArticle(LAKE, "draft")));
    assertThrows(ForbiddenException.class, () -> as("writer", () -> owners.getOwner(LAKE, object)));
    UserPrincipal member =
        new UserPrincipal("writer2", List.of(new UserGroup(Optional.empty(), "authors")));
    PrincipalUtils.doAs(
        member,
        () -> {
          assertEquals(
              draft.revisionToken(), manager.getArticleContent(LAKE, "draft").revisionToken());
          assertEquals("authors", owners.getOwner(LAKE, object).orElseThrow().name());
          var evaluator =
              new AuthorizationExpressionEvaluator(
                  AuthorizationExpressionConstants.CAN_ACCESS_METADATA, nodeA);
          var names =
              NameIdentifierUtil.splitNameIdentifier(
                  LAKE,
                  Entity.EntityType.KNOWLEDGE_BASE_ARTICLE,
                  MetadataObjectUtil.toEntityIdent(LAKE, object));
          assertTrue(
              evaluator.evaluate(
                  names,
                  new AuthorizationRequestContext(),
                  member,
                  Optional.of(object.type().name())));
          assertTrue(
              nodeA.hasSetOwnerPermission(
                  LAKE, object.type().name(), object.name(), new AuthorizationRequestContext()));
          owners.setOwner(LAKE, object, "viewer", Owner.Type.USER);
          return null;
        });
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("viewer", () -> manager.loadArticle(LAKE, "draft")));
    as(
        "lakeOwner",
        () -> {
          owners.setOwner(LAKE, object, "writer", Owner.Type.USER);
          return null;
        });
    assertEquals(
        draft.revisionToken(),
        as("writer", () -> manager.getArticleContent(LAKE, "draft")).revisionToken());
  }

  @TestTemplate
  void explicitViewDenyAlsoAppliesToTheMetalakeOwner() throws Exception {
    OwnerMetaService.getInstance()
        .setOwner(
            NameIdentifier.of(LAKE),
            Entity.EntityType.METALAKE,
            NameIdentifierUtil.ofUser(LAKE, "denied"),
            Entity.EntityType.USER);
    as("writer", () -> manager.createArticle(LAKE, article("public", ArticleStatus.PUBLISHED)));
    assertTrue(
        as(
            "denied",
            () ->
                nodeA.isOwner(
                    PrincipalUtils.getCurrentPrincipal(),
                    LAKE,
                    MetadataObjects.of(null, LAKE, MetadataObject.Type.METALAKE),
                    new AuthorizationRequestContext())));
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("denied", () -> manager.loadArticle(LAKE, "public")));
    assertFalse(as("denied", () -> manager.deleteArticle(LAKE, "public")));
  }

  @TestTemplate
  void disabledAuthorizationAllowsAnUnregisteredCreatorAndSkipsOwnership() throws Exception {
    ArticleManager unrestricted = new ArticleManager(ids::incrementAndGet, 1024, false);
    var draft =
        as(
            "unregistered",
            () -> unrestricted.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    assertEquals(draft, as("outsider", () -> unrestricted.loadArticle(LAKE, "draft")));
    assertTrue(
        OwnerMetaService.getInstance()
            .getOwner(draft.article().nameIdentifier(), Entity.EntityType.KNOWLEDGE_BASE_ARTICLE)
            .isEmpty());
  }

  @TestTemplate
  void authorizationAndWritePolicyApplyTogether() throws Exception {
    TransactionHook policy = Mockito.mock(TransactionHook.class);
    ArticleManager guarded = new ArticleManager(ids::incrementAndGet, 1024, true, policy);
    var request = article("draft", ArticleStatus.DRAFT);
    assertThrows(
        ForbiddenException.class, () -> as("viewer", () -> guarded.createArticle(LAKE, request)));
    var draft = as("writer", () -> guarded.createArticle(LAKE, request));
    Mockito.verify(policy)
        .onChange(
            Mockito.isNull(),
            Mockito.argThat(
                article ->
                    article.id().equals(draft.article().id()) && article.domainIds().size() == 1),
            Mockito.eq(true));
    var object = MetadataObjects.of(null, "draft", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
    assertEquals("writer", as("writer", () -> owners.getOwner(LAKE, object)).orElseThrow().name());
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("viewer", () -> guarded.loadArticle(LAKE, "draft")));
    Mockito.verifyNoMoreInteractions(policy);
  }

  @TestTemplate
  void authorizedReadsShareTheCallersSnapshot() throws Exception {
    var published =
        as("writer", () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED)));
    Callable<ArticleManager.Result> unpublish =
        () ->
            as(
                "writer",
                () ->
                    manager.alterArticle(
                        LAKE,
                        "guide",
                        published.revisionToken(),
                        KnowledgeBaseArticleChange.updateStatus(ArticleStatus.DRAFT)));
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try {
      as(
          "viewer",
          () ->
              SqlSessions.readSnapshot(
                  () -> {
                    assertEquals(published, manager.loadArticle(LAKE, "guide"));
                    assertDoesNotThrow(() -> writer.submit(unpublish).get(30, TimeUnit.SECONDS));
                    assertEquals(
                        published.revisionToken(),
                        manager.getArticleContent(LAKE, "guide").revisionToken());
                    assertEquals(List.of(published.article()), manager.listArticles(LAKE));
                    return null;
                  }));
    } finally {
      writer.shutdownNow();
    }
    assertTrue(as("viewer", () -> manager.listArticles(LAKE)).isEmpty());
  }

  @TestTemplate
  void authorizedReadsRejectAnOrdinaryTransaction() throws Exception {
    as(
        "writer",
        () -> {
          SqlSessions.getSqlSession();
          try {
            assertThrows(IllegalStateException.class, () -> manager.loadArticle(LAKE, "guide"));
            assertThrows(
                IllegalStateException.class, () -> manager.getArticleContent(LAKE, "guide"));
            assertThrows(IllegalStateException.class, () -> manager.listArticles(LAKE));
            assertTrue(SqlSessions.hasActiveSession());
          } finally {
            SqlSessions.closeSqlSession();
          }
          return null;
        });
  }

  @TestTemplate
  void contentVisibilityUsesTheSameSnapshotAsTheBody() throws Exception {
    var draft =
        as("writer", () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    MetadataObject object =
        MetadataObjects.of(null, "draft", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(nodeA));
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      // Redact the body and transfer the draft between the content read and its owner check.
      Mockito.doAnswer(
              invocation -> {
                worker
                    .submit(
                        () ->
                            as(
                                "writer",
                                () -> {
                                  manager.alterArticle(
                                      LAKE,
                                      "draft",
                                      draft.revisionToken(),
                                      KnowledgeBaseArticleChange.updateBody(
                                          ArticleBody.of(ArticleBody.Format.MARKDOWN, "revised")));
                                  owners.setOwner(LAKE, object, "writer2", Owner.Type.USER);
                                  return null;
                                }))
                    .get(30, TimeUnit.SECONDS);
                return nodeA.isArticleOwner(
                    invocation.getArgument(0),
                    LAKE,
                    draft.article().id(),
                    invocation.getArgument(3));
              })
          .when(observed)
          .isArticleOwner(
              Mockito.argThat(principal -> principal.getName().equals("writer2")),
              Mockito.eq(LAKE),
              Mockito.eq(draft.article().id()),
              Mockito.any());
      env.setGravitinoAuthorizer(observed);
      assertThrows(
          NoSuchKnowledgeBaseArticleException.class,
          () -> as("writer2", () -> manager.getArticleContent(LAKE, "draft")));
    } finally {
      env.setGravitinoAuthorizer(nodeA);
      worker.shutdownNow();
    }
    assertEquals(
        "revised", as("writer2", () -> manager.getArticleContent(LAKE, "draft")).body().content());
  }

  @TestTemplate
  void genericGrantsAndAssociationsRejectArticleTargets() {
    MetadataObject.Type type = MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE;
    MetadataObject object = MetadataObjects.of(null, "draft", type);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SecurableObjects.parse(
                object.name(), type, List.of(Privileges.allow("VIEW_DEFINITION"))));
    SecurableObject supplied = Mockito.mock(SecurableObject.class);
    Mockito.when(supplied.type()).thenReturn(type);
    assertThrows(
        IllegalArgumentException.class,
        () -> RoleEntity.builder().withSecurableObjects(List.of(supplied)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new TagManager(ids::incrementAndGet, owners.getStore())
                .associateTagsForMetadataObject(LAKE, object, new String[] {"tag"}, new String[0]));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new PolicyManager(ids::incrementAndGet, owners.getStore())
                .addPolicyToObject(LAKE, "policy", object, AUDIT_INFO));
  }

  @TestTemplate
  void createChecksTheMetalakeAndReauthorizesNameRetries() throws Exception {
    as("writer", () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED)));
    GravitinoAuthorizer grants = Mockito.mock(GravitinoAuthorizer.class);
    env.setGravitinoAuthorizer(grants);
    assertThrows(
        NoSuchMetalakeException.class,
        () ->
            as(
                "writer",
                () -> manager.createArticle("absent", article("guide", ArticleStatus.DRAFT))));
    assertThrows(
        NoSuchMetalakeException.class, () -> as("writer", () -> manager.listArticles("absent")));
    Mockito.verifyNoInteractions(grants);

    Mockito.when(
            grants.authorize(
                Mockito.any(),
                Mockito.eq(LAKE),
                Mockito.any(),
                Mockito.eq(Privilege.Name.VIEW_DEFINITION),
                Mockito.any()))
        .thenReturn(true);
    AtomicLong checks = new AtomicLong();
    Mockito.when(
            grants.authorize(
                Mockito.any(),
                Mockito.eq(LAKE),
                Mockito.eq(MetadataObjects.of(null, Domain.GENERAL, MetadataObject.Type.DOMAIN)),
                Mockito.eq(Privilege.Name.CREATE_DEFINITION),
                Mockito.any()))
        .thenAnswer(
            invocation -> {
              assertTrue(SqlSessions.hasActiveSession());
              return checks.incrementAndGet() == 1;
            });
    ArticleCreate generated =
        ArticleCreate.builder()
            .withTitle("guide")
            .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
            .build();
    assertThrows(
        ForbiddenException.class, () -> as("writer", () -> manager.createArticle(LAKE, generated)));
    assertEquals(2, checks.get());
    env.setGravitinoAuthorizer(nodeA);
    assertEquals(
        List.of("guide"),
        as("writer", () -> manager.listArticles(LAKE)).stream()
            .map(KnowledgeBaseArticleEntity::name)
            .toList());
  }

  @TestTemplate
  void readChecksViewBeforeFetchingAndPreservesAuthorizationFailures() throws Exception {
    var storage = Mockito.mock(KnowledgeBaseArticleMetaService.class);
    ArticleManager reader;
    try (var services = Mockito.mockStatic(KnowledgeBaseArticleMetaService.class)) {
      services.when(KnowledgeBaseArticleMetaService::getInstance).thenReturn(storage);
      reader = new ArticleManager(ids::incrementAndGet, 1024, true);
    }
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("denied", () -> reader.loadArticle(LAKE, "guide")));
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("denied", () -> reader.getArticleContent(LAKE, "guide")));
    assertTrue(as("denied", () -> reader.listArticles(LAKE)).isEmpty());
    Mockito.verifyNoInteractions(storage);

    NoSuchEntityException failure = new NoSuchEntityException("Owner lookup failed");
    var unavailable = Mockito.mock(GravitinoAuthorizer.class);
    Mockito.when(unavailable.isOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.any(), Mockito.any()))
        .thenThrow(failure);
    env.setGravitinoAuthorizer(unavailable);
    assertSame(failure, assertThrows(NoSuchEntityException.class, () -> reader.listArticles(LAKE)));
    assertSame(
        failure,
        assertThrows(NoSuchEntityException.class, () -> reader.loadArticle(LAKE, "guide")));
    assertSame(
        failure,
        assertThrows(NoSuchEntityException.class, () -> reader.getArticleContent(LAKE, "guide")));
    Mockito.verifyNoInteractions(storage);
  }

  @TestTemplate
  void ownerCanTransferAfterCreateIsRevoked() throws Exception {
    var draft =
        as("writer", () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT)));
    List<String> remainingRoles = List.of("view");
    List<Long> remainingIds = roleIds(remainingRoles);
    backend.update(
        NameIdentifierUtil.ofUser(LAKE, "writer"),
        Entity.EntityType.USER,
        (UserEntity old) ->
            createUserEntity(
                old.id(),
                old.namespace(),
                old.name(),
                old.auditInfo(),
                remainingRoles,
                remainingIds));
    nodeA.handleUserRoleRelChange(LAKE, "writer");

    MetadataObject object =
        MetadataObjects.of(null, "draft", MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE);
    as(
        "writer",
        () -> {
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class, () -> manager.loadArticle(LAKE, "draft"));
          assertTrue(
              nodeA.hasSetOwnerPermission(
                  LAKE, object.type().name(), object.name(), new AuthorizationRequestContext()));
          owners.setOwner(LAKE, object, "writer2", Owner.Type.USER);
          return null;
        });
    assertEquals(draft, as("writer2", () -> manager.loadArticle(LAKE, "draft")));
    assertEquals(
        "writer2", as("writer2", () -> owners.getOwner(LAKE, object)).orElseThrow().name());
  }

  @TestTemplate
  void creationRollsBackIfOwnerAssignmentFails() throws Exception {
    // A grant through a group can allow creation before the user has been registered locally.
    GravitinoAuthorizer allowed = Mockito.mock(GravitinoAuthorizer.class);
    Mockito.when(
            allowed.authorize(
                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
        .thenReturn(true);
    env.setGravitinoAuthorizer(allowed);
    assertThrows(
        NoSuchEntityException.class,
        () ->
            as(
                "unregistered",
                () -> manager.createArticle(LAKE, article("retry", ArticleStatus.DRAFT))));
    env.setGravitinoAuthorizer(nodeA);
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("admin", () -> manager.loadArticle(LAKE, "retry")));
    assertEquals(
        "retry",
        as("writer", () -> manager.createArticle(LAKE, article("retry", ArticleStatus.DRAFT)))
            .article()
            .name());
  }

  @TestTemplate
  void createChecksDomainPermissionBeforeTermApproval() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "salesReader",
        SecurableObjects.parse(
            "Sales",
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.allow("USE_DOMAIN"), Privileges.deny("CREATE_DEFINITION"))));
    user("author", "create", "salesReader");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as(
        "lakeOwner",
        () ->
            glossary.createTerm(
                LAKE, TermSpec.builder("Old").withStatus(GlossaryTerm.Status.DEPRECATED).build()));
    var request =
        ArticleCreate.builder()
            .withTitle("Guide")
            .withName("guide")
            .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
            .addTerms("Old")
            .addDomains("Sales")
            .build();
    as(
        "author",
        () -> assertThrows(ForbiddenException.class, () -> manager.createArticle(LAKE, request)));
    as(
        "lakeOwner",
        () ->
            assertThrows(
                UnapprovedTermException.class, () -> manager.createArticle(LAKE, request)));
    as(
        "lakeOwner",
        () ->
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.loadArticle(LAKE, "guide")));
  }

  @TestTemplate
  void readersSeeFilteredBindingsAndEditorsCanListTheirNames() throws Exception {
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as("writer2", () -> glossary.createTerm(LAKE, TermSpec.builder("First").build()));
    as("writer2", () -> glossary.createTerm(LAKE, TermSpec.builder("Second").build()));
    as(
        "writer",
        () ->
            manager.createArticle(
                LAKE,
                ArticleCreate.builder()
                    .withTitle("Guide")
                    .withName("guide")
                    .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                    .addTerms("First", "Second")
                    .build()));
    var token = as("viewer", () -> manager.loadArticle(LAKE, "guide")).revisionToken();
    as(
        "writer2",
        () -> glossary.alterTerm(LAKE, "First", TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    as(
        "writer",
        () -> {
          var page = manager.listTermBindings(LAKE, "guide", 1, 0);
          assertEquals("Second", page.terms().get(0).name());
          assertFalse(page.hasMore());
          var loaded = manager.loadArticle(LAKE, "guide", 1, 0);
          assertEquals(1, loaded.article().bindings().size());
          assertFalse(loaded.article().termsHasMore());
          assertTrue(manager.listTermBindings(LAKE, "guide", 1, 1).terms().isEmpty());
          var first = manager.listTermNamesForEdit(LAKE, "guide", 1, 0);
          assertEquals(List.of("First"), first.names());
          assertTrue(first.hasMore());
          assertEquals(
              new ArticleManager.TermNamePage(List.of("Second"), false),
              manager.listTermNamesForEdit(LAKE, "guide", 1, 1));
          assertEquals(
              new ArticleManager.TermNamePage(List.of(), false),
              manager.listTermNamesForEdit(LAKE, "guide", 1, 2));
          assertThrows(
              IllegalArgumentException.class,
              () -> manager.listTermNamesForEdit(LAKE, "guide", 1, -1));
          assertEquals(
              token,
              manager
                  .alterArticle(LAKE, "guide", token, KnowledgeBaseArticleChange.addTerms("First"))
                  .revisionToken());
          assertThrows(
              NoSuchTermException.class,
              () -> manager.listArticlesForTerm(LAKE, "First", true, 1, 0));
          var summary = manager.listArticlesForTerm(LAKE, "Second", false, 10, 0).articles().get(0);
          assertEquals("writer", summary.owner().name());
          assertEquals("Second", summary.terms()[0].name());
          assertEquals(1, summary.terms().length);
          return null;
        });
    as(
        "viewer",
        () ->
            assertThrows(
                ForbiddenException.class, () -> manager.listTermNamesForEdit(LAKE, "guide", 1, 0)));
    as(
        "writer2",
        () -> {
          assertEquals(
              ArticleTermBinding.Status.DRAFT,
              manager.listTermBindings(LAKE, "guide", 1, 0).terms().get(0).status());
          assertThrows(
              UnapprovedTermException.class,
              () ->
                  manager.createArticle(
                      LAKE,
                      ArticleCreate.builder()
                          .withTitle("Other")
                          .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                          .addTerms("First")
                          .build()));
          return null;
        });
    as(
        "outsider",
        () -> {
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class,
              () -> manager.listTermBindings(LAKE, "guide", 1, 0));
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class,
              () -> manager.listTermNamesForEdit(LAKE, "guide", 1, 0));
          assertThrows(
              NoSuchTermException.class,
              () -> manager.listArticlesForTerm(LAKE, "Second", false, 1, 0));
          return null;
        });
  }

  @TestTemplate
  void articleTermEditsRecheckRequiredReadAfterDomainMove() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    long retail = insertDomain(LAKE, "Retail", Domain.Status.PUBLISHED, "Sales", AUDIT_INFO);
    for (String domain : List.of("Sales", "Finance")) {
      role(
          "view" + domain,
          SecurableObjects.parse(
              domain, MetadataObject.Type.DOMAIN, List.of(Privileges.ViewDefinition.allow())));
    }
    role(
        "editGeneral",
        SecurableObjects.parse(
            Domain.GENERAL,
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.ManageDefinitions.allow())));
    user("oldEditor", "editGeneral", "viewSales");
    user("newEditor", "editGeneral", "viewFinance");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    var before =
        as(
            "lakeOwner",
            () -> {
              glossary.createTerm(LAKE, TermSpec.builder("Moving").withDomains("Retail").build());
              glossary.createTerm(LAKE, TermSpec.builder("Stable").build());
              return manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED));
            });
    // Removing an unbound term requires read access. Combine it with a real binding change.
    KnowledgeBaseArticleChange[] changes = {
      KnowledgeBaseArticleChange.addTerms("Stable"),
      KnowledgeBaseArticleChange.removeTerms("Moving")
    };
    as("oldEditor", () -> glossary.getTerm(LAKE, "Moving"));
    try (var ignored =
        GlossaryDomainFixtures.moveBeforeSharedLock(
            retail,
            backendType,
            () -> GlossaryDomainFixtures.moveDomain(LAKE, "Retail", "Finance", AUDIT_INFO))) {
      assertThrows(
          NoSuchTermException.class,
          () ->
              as(
                  "oldEditor",
                  () -> manager.alterArticle(LAKE, "guide", before.revisionToken(), changes)));
    }
    assertEquals(
        before.revisionToken(),
        as("lakeOwner", () -> manager.loadArticle(LAKE, "guide")).revisionToken());
    assertEquals(
        List.of(),
        as("lakeOwner", () -> manager.listTermNamesForEdit(LAKE, "guide", 10, 0)).names());
    GlossaryDomainFixtures.moveDomain(LAKE, "Retail", "Finance", AUDIT_INFO);
    as("newEditor", () -> manager.alterArticle(LAKE, "guide", before.revisionToken(), changes));
    assertEquals(
        List.of("Stable"),
        as("lakeOwner", () -> manager.listTermNamesForEdit(LAKE, "guide", 10, 0)).names());
  }

  @TestTemplate
  void articleEditorManagesBindingsAcrossTermReadScopes() throws Exception {
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    insertDomain(LAKE, "Payroll", Domain.Status.PUBLISHED, "Finance", AUDIT_INFO);
    role(
        "denyFinance",
        SecurableObjects.parse(
            "Finance", MetadataObject.Type.DOMAIN, List.of(Privileges.deny("VIEW_DEFINITION"))));
    user("editor", "manage", "denyFinance");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as(
        "lakeOwner",
        () -> {
          glossary.createTerm(LAKE, TermSpec.builder("Salary").withDomains("Payroll").build());
          glossary.createTerm(LAKE, TermSpec.builder("Hours").build());
          manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED));
          return manager.alterArticle(
              LAKE, "guide", null, KnowledgeBaseArticleChange.addTerms("Salary", "Hours"));
        });
    as(
        "editor",
        () -> {
          var page = manager.listTermBindings(LAKE, "guide", 1, 0);
          assertEquals(
              List.of("Hours"), page.terms().stream().map(ArticleTermBinding::name).toList());
          assertFalse(page.hasMore());
          assertThrows(
              NoSuchTermException.class,
              () -> manager.listArticlesForTerm(LAKE, "Salary", false, 1, 0));
          var summary = manager.listArticlesForTerm(LAKE, "Hours", false, 1, 0).articles().get(0);
          assertEquals(
              List.of("Hours"),
              Arrays.stream(summary.terms()).map(ArticleTermBinding::name).toList());
          assertThrows(NoSuchTermException.class, () -> glossary.getTerm(LAKE, "Salary"));
          var first = manager.listTermNamesForEdit(LAKE, "guide", 1, 0);
          assertEquals(List.of("Salary"), first.names());
          assertTrue(first.hasMore());
          manager.alterArticle(
              LAKE, "guide", null, KnowledgeBaseArticleChange.removeTerms("Salary"));
          try (var queries = ArticleQueries.record()) {
            assertEquals(
                new ArticleManager.TermNamePage(List.of("Hours"), false),
                manager.listTermNamesForEdit(LAKE, "guide", 1, 0));
            assertEquals(1, queries.count("ids"));
            assertEquals(0, queries.count("joined"));
          }
          manager.alterArticle(LAKE, "guide", null, KnowledgeBaseArticleChange.addTerms("Salary"));
          assertEquals(
              List.of("Salary", "Hours"),
              manager.listTermNamesForEdit(LAKE, "guide", 20, 0).names());
          assertThrows(NoSuchTermException.class, () -> glossary.getTerm(LAKE, "Salary"));
          return null;
        });
  }

  @TestTemplate
  void unboundTermsOutsideTheEditorsReadScopeGetTheMissingTermError() throws Exception {
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "denyFinance",
        SecurableObjects.parse(
            "Finance", MetadataObject.Type.DOMAIN, List.of(Privileges.deny("VIEW_DEFINITION"))));
    user("editor", "manage", "denyFinance");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    var guide =
        as(
            "lakeOwner",
            () -> {
              glossary.createTerm(LAKE, TermSpec.builder("Hours").build());
              manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED));
              return manager.alterArticle(
                  LAKE, "guide", null, KnowledgeBaseArticleChange.addTerms("Hours"));
            });
    var remove = KnowledgeBaseArticleChange.removeTerms("Hours", "budget");
    var add = KnowledgeBaseArticleChange.addTerms("forecast");
    user("creator", "create", "denyFinance");
    var create =
        ArticleCreate.builder()
            .withName("new-guide")
            .withTitle("New guide")
            .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
            .addTerms("forecast")
            .build();
    var missingOnCreate =
        as(
            "creator",
            () ->
                assertThrows(NoSuchTermException.class, () -> manager.createArticle(LAKE, create)));
    var missingRemove =
        as(
            "editor",
            () ->
                assertThrows(
                    NoSuchTermException.class,
                    () -> manager.alterArticle(LAKE, "guide", guide.revisionToken(), remove)));
    var missingAdd =
        as(
            "editor",
            () ->
                assertThrows(
                    NoSuchTermException.class,
                    () -> manager.alterArticle(LAKE, "guide", guide.revisionToken(), add)));

    as(
        "lakeOwner",
        () -> {
          glossary.createTerm(LAKE, TermSpec.builder("Budget").withDomains("Finance").build());
          return glossary.createTerm(
              LAKE,
              TermSpec.builder("Forecast")
                  .withDomains("Finance")
                  .withStatus(GlossaryTerm.Status.DRAFT)
                  .build());
        });
    as(
        "creator",
        () -> {
          assertEquals(
              missingOnCreate.getMessage(),
              assertThrows(NoSuchTermException.class, () -> manager.createArticle(LAKE, create))
                  .getMessage());
          return assertThrows(
              NoSuchKnowledgeBaseArticleException.class,
              () -> manager.loadArticle(LAKE, "new-guide"));
        });
    as(
        "editor",
        () -> {
          assertEquals(
              missingRemove.getMessage(),
              assertThrows(
                      NoSuchTermException.class,
                      () -> manager.alterArticle(LAKE, "guide", guide.revisionToken(), remove))
                  .getMessage());
          assertEquals(
              missingAdd.getMessage(),
              assertThrows(
                      NoSuchTermException.class,
                      () -> manager.alterArticle(LAKE, "guide", guide.revisionToken(), add))
                  .getMessage());
          // The later removal requires a read check on Budget. Its earlier approved add does not.
          assertEquals(
              "Term Unknown does not exist",
              assertThrows(
                      NoSuchTermException.class,
                      () ->
                          manager.alterArticle(
                              LAKE,
                              "guide",
                              guide.revisionToken(),
                              KnowledgeBaseArticleChange.addTerms("Budget", "Unknown"),
                              KnowledgeBaseArticleChange.removeTerms("Budget")))
                  .getMessage());
          assertEquals(
              List.of("Hours"), manager.listTermNamesForEdit(LAKE, "guide", 20, 0).names());
          assertEquals(guide.revisionToken(), manager.loadArticle(LAKE, "guide").revisionToken());
          return null;
        });
  }

  @TestTemplate
  void splitTermRemovalsBatchDomainLookups() throws Exception {
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    String[] names = {"Budget", "Cost", "Forecast", "Revenue"};
    as(
        "lakeOwner",
        () -> {
          for (String name : names) {
            glossary.createTerm(LAKE, TermSpec.builder(name).build());
          }
          return manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED));
        });
    as(
        "admin",
        () -> {
          var revision = manager.loadArticle(LAKE, "guide").revisionToken();
          var grouped =
              new KnowledgeBaseArticleChange[] {KnowledgeBaseArticleChange.removeTerms(names)};
          var split =
              Arrays.stream(names)
                  .map(KnowledgeBaseArticleChange::removeTerms)
                  .toArray(KnowledgeBaseArticleChange[]::new);
          for (var changes : List.of(grouped, split)) {
            try (var queries = ArticleQueries.record()) {
              var result = manager.alterArticle(LAKE, "guide", revision, changes);
              assertEquals(revision, result.revisionToken());
              // One batch discovers lock IDs and one reads the current domain names under lock.
              assertEquals(2, queries.count("listDomainNames"));
            }
            assertTrue(manager.listTermNamesForEdit(LAKE, "guide", 20, 0).names().isEmpty());
          }
          return null;
        });
  }

  @TestTemplate
  void articlePreviewsShareTermMembershipsWithinEachReadSnapshot() throws Exception {
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "financeView",
        SecurableObjects.parse(
            "Finance", MetadataObject.Type.DOMAIN, List.of(Privileges.allow("VIEW_DEFINITION"))));
    user("financeReader", "financeView");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as(
        "lakeOwner",
        () -> {
          glossary.createTerm(LAKE, TermSpec.builder("Cost").withDomains("Finance").build());
          for (String article : List.of("budget", "forecast")) {
            manager.createArticle(LAKE, article(article, ArticleStatus.PUBLISHED));
            manager.alterArticle(LAKE, article, null, KnowledgeBaseArticleChange.addTerms("Cost"));
          }
          return null;
        });
    as(
        "viewer",
        () -> {
          try (var queries = ArticleQueries.record()) {
            var articles = manager.listArticles(LAKE);
            assertEquals(2, articles.size());
            for (var article : articles) {
              assertEquals(
                  List.of("Cost"), article.terms().stream().map(ArticleTermBinding::name).toList());
            }
            assertEquals(1, queries.count("listDomainNames"));
          }
          try (var queries = ArticleQueries.record()) {
            var articles = manager.listArticlesForTerm(LAKE, "Cost", false, 10, 0).articles();
            assertEquals(
                List.of("budget", "forecast"),
                articles.stream().map(ArticleSummary::name).toList());
            for (var article : articles) {
              assertEquals(
                  List.of("Cost"),
                  Arrays.stream(article.terms()).map(ArticleTermBinding::name).toList());
            }
            assertEquals(1, queries.count("listDomainNames"));
          }
          return null;
        });
    as(
        "financeReader",
        () -> {
          assertTrue(manager.listArticlesForTerm(LAKE, "Cost", false, 10, 0).articles().isEmpty());
          return null;
        });
    as(
        "denied",
        () -> {
          try (var queries = ArticleQueries.record()) {
            assertThrows(
                NoSuchTermException.class,
                () -> manager.listArticlesForTerm(LAKE, "Cost", false, 10, 0));
            assertEquals(0, queries.count("listDomainNames"));
          }
          return null;
        });
  }

  @TestTemplate
  void domainVisibilityAndOrderedReplacements() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    long retail = insertDomain(LAKE, "Retail", Domain.Status.PUBLISHED, "Sales", AUDIT_INFO);
    insertDomain(LAKE, "Secret", Domain.Status.DRAFT, "Sales", AUDIT_INFO);
    role(
        "salesReader",
        SecurableObjects.parse(
            "Sales", MetadataObject.Type.DOMAIN, List.of(Privileges.allow("USE_DOMAIN"))));
    role(
        "retailManage",
        SecurableObjects.parse(
            "Retail",
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.ManageDefinitions.allow(), Privileges.CreateDefinition.deny())));
    user("editor", "retailManage", "salesReader");
    var initial =
        as(
            "lakeOwner",
            () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED, "Retail")));
    as(
        "lakeOwner",
        () ->
            manager.createArticle(LAKE, article("secretOnly", ArticleStatus.PUBLISHED, "Secret")));
    assertEquals(List.of("Retail"), initial.article().domains());
    as(
        "editor",
        () -> {
          var guide = manager.loadArticle(LAKE, "guide");
          assertEquals(Set.of(retail), guide.article().domainIds());
          assertEquals(List.of("Retail"), guide.article().domains());
          assertEquals(List.of(guide.article()), manager.listArticles(LAKE, "Sales"));
          assertEquals(List.of(guide.article()), manager.listArticles(LAKE, "Retail"));
          assertThrows(NoSuchDomainException.class, () -> manager.listArticles(LAKE, "Secret"));
          assertThrows(NoSuchDomainException.class, () -> manager.listArticles(LAKE, "sales"));
          var roundtrip =
              manager.alterArticle(LAKE, "guide", guide.revisionToken(), domains("Retail"));
          assertEquals(guide.revisionToken(), roundtrip.revisionToken());
          assertEquals(List.of("Retail"), roundtrip.article().domains());
          assertThrows(
              ForbiddenException.class, () -> manager.alterArticle(LAKE, "guide", null, domains()));
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  manager.alterArticle(
                      LAKE, "guide", null, domains("Sales", "Retail"), domains("Retail")));
          assertThrows(
              ForbiddenException.class,
              () -> manager.createArticle(LAKE, article("denied", ArticleStatus.DRAFT, "Retail")));
          return null;
        });
    assertThrows(
        NoSuchDomainException.class,
        () -> as("outsider", () -> manager.listArticles(LAKE, "missing")));
    as(
        "lakeOwner",
        () -> {
          assertEquals(Set.of(retail), manager.loadArticle(LAKE, "guide").article().domainIds());
          assertEquals(
              initial.revisionToken(),
              manager
                  .alterArticle(LAKE, "guide", null, domains(), domains("Retail"))
                  .revisionToken());
          assertThrows(
              NoSuchDomainException.class,
              () -> manager.alterArticle(LAKE, "guide", null, domains("missing"), domains()));
          assertThrows(
              NoSuchDomainException.class,
              () -> manager.createArticle(LAKE, article("bad", ArticleStatus.DRAFT, "missing")));
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class, () -> manager.loadArticle(LAKE, "bad"));
          var changed =
              manager.alterArticle(
                  LAKE,
                  "guide",
                  initial.revisionToken(),
                  KnowledgeBaseArticleChange.updateComment("updated"),
                  domains("Retail"));
          assertEquals(2L, changed.article().revision());
          assertEquals(List.of("Retail"), changed.article().domains());
          assertThrows(
              ArticleRevisionConflictException.class,
              () -> manager.alterArticle(LAKE, "guide", initial.revisionToken(), domains()));
          DomainMetaService.getInstance()
              .updateDomain(
                  NameIdentifierUtil.ofDomain(LAKE, "Retail"),
                  (DomainEntity current) -> current.toBuilder().withName("Stores").build());
          insertDomain(LAKE, "Retail", Domain.Status.PUBLISHED, null, AUDIT_INFO);
          assertTrue(manager.listArticles(LAKE, "Retail").isEmpty());
          var renamed = manager.loadArticle(LAKE, "guide");
          assertEquals(changed.revisionToken(), renamed.revisionToken());
          assertEquals(List.of("Stores"), renamed.article().domains());
          assertEquals(Set.of(retail), renamed.article().domainIds());
          return null;
        });
  }

  @TestTemplate
  void domainStewardListsOnlyDirectDefinitionsWithInheritedManage() throws Exception {
    Mockito.when(env.config().get(Configs.ENABLE_AUTHORIZATION)).thenReturn(true);
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    insertDomain(LAKE, "Retail", Domain.Status.PUBLISHED, "Sales", AUDIT_INFO);
    insertDomain(LAKE, "Secret", Domain.Status.DRAFT, null, AUDIT_INFO);
    role(
        "salesAdmin",
        SecurableObjects.parse(
            "Sales", MetadataObject.Type.DOMAIN, List.of(Privileges.allow("MANAGE_DOMAIN"))));
    role(
        "retailDeny",
        SecurableObjects.parse(
            "Retail", MetadataObject.Type.DOMAIN, List.of(Privileges.deny("MANAGE_DOMAIN"))));
    role("domainReader", Privileges.allow("USE_DOMAIN"));
    user("steward", "salesAdmin");
    user("deniedSteward", "salesAdmin", "retailDeny");
    user("reader", "domainReader");
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as(
        "lakeOwner",
        () ->
            glossary.createTerm(LAKE, TermSpec.builder("Customer").withDomains("Retail").build()));
    as(
        "lakeOwner",
        () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT, "Retail")));
    DomainManager domains = new DomainManager(ids::incrementAndGet, env.entityStore());
    Consumer<DomainEntity> authorize = domain -> DomainAuthzHelper.requireManage(LAKE, domain);
    as(
        "steward",
        () -> {
          assertThrows(
              NoSuchKnowledgeBaseArticleException.class, () -> manager.loadArticle(LAKE, "draft"));
          assertTrue(
              domains.listDefinitionMembers(LAKE, "Sales", 10, 0, authorize).members().isEmpty());
          DefinitionMemberPage first =
              domains.listDefinitionMembers(LAKE, "Retail", 1, 0, authorize);
          assertEquals(1, first.members().size());
          assertEquals(DefinitionMember.Type.GLOSSARY_TERM, first.members().get(0).type());
          assertEquals("Customer", first.members().get(0).name());
          assertTrue(first.hasMore());
          DefinitionMemberPage second =
              domains.listDefinitionMembers(LAKE, "Retail", 1, 1, authorize);
          assertEquals(1, second.members().size());
          assertEquals(
              DefinitionMember.Type.KNOWLEDGE_BASE_ARTICLE, second.members().get(0).type());
          assertEquals("draft", second.members().get(0).name());
          assertFalse(second.hasMore());
          return null;
        });
    for (String caller : List.of("reader", "deniedSteward", "admin")) {
      as(
          caller,
          () -> {
            assertThrows(
                ForbiddenException.class,
                () -> domains.listDefinitionMembers(LAKE, "Retail", 10, 0, authorize));
            assertThrows(
                NoSuchDomainException.class,
                () -> domains.listDefinitionMembers(LAKE, "Secret", 10, 0, authorize));
            return null;
          });
    }
  }

  @TestTemplate
  void retainingAManagedDomainWithUseDeniedIsANoOp() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "salesSteward",
        SecurableObjects.parse(
            "Sales",
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.allow("MANAGE_DOMAIN"), Privileges.deny("USE_DOMAIN"))));
    user("steward", "manage", "salesSteward");
    as(
        "lakeOwner",
        () -> manager.createArticle(LAKE, article("guide", ArticleStatus.PUBLISHED, "Sales")));
    insertDomain(LAKE, "Hidden", Domain.Status.DRAFT, null, AUDIT_INFO);
    as(
        "steward",
        () -> {
          assertThrows(
              NoSuchDomainException.class, () -> manager.detachDomain(LAKE, "guide", "Hidden"));
          assertThrows(
              ForbiddenException.class,
              () -> manager.createArticle(LAKE, article("new", ArticleStatus.PUBLISHED, "Sales")));
          var added = manager.loadArticle(LAKE, "guide");
          var retained = manager.alterArticle(LAKE, "guide", null, domains("Sales"));
          assertEquals(added.revisionToken(), retained.revisionToken());
          assertTrue(added.article().domains().isEmpty());
          assertTrue(retained.article().domains().isEmpty());
          assertTrue(retained.article().domainIds().isEmpty());
          return null;
        });
    assertEquals(
        List.of("Sales"),
        as("lakeOwner", () -> manager.loadArticle(LAKE, "guide")).article().domains());
  }

  @TestTemplate
  void hiddenLegacyDestinationMustBeReadableWhenItBecomesSoleGovernor() throws Exception {
    long hidden = insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    var article =
        as("lakeOwner", () -> manager.createArticle(LAKE, article("legacy", ArticleStatus.DRAFT)));
    long lake = backend.get(NameIdentifier.of(LAKE), Entity.EntityType.METALAKE).id();
    SessionUtils.doWithCommit(
        DomainMemberMapper.class,
        mapper ->
            mapper.add(
                lake,
                DomainMemberMapper.MemberType.KNOWLEDGE_BASE_ARTICLE,
                article.article().id(),
                hidden,
                "{}"));
    assertThrows(
        ForbiddenException.class,
        () -> as("admin", () -> manager.alterArticle(LAKE, "legacy", null, domains("Sales"))));
    assertEquals(
        List.of(Domain.GENERAL, "Sales"),
        as("lakeOwner", () -> manager.loadArticle(LAKE, "legacy")).article().domains());
  }

  @TestTemplate
  void searchSkipsHiddenDraftsAcrossWindowsWithEqualTitles() throws Exception {
    as(
        "writer2",
        () -> {
          for (int n = 0; n < 66; n++) {
            manager.createArticle(
                LAKE,
                ArticleCreate.builder()
                    .withName("a-" + n)
                    .withTitle("Same")
                    .withStatus(ArticleStatus.DRAFT)
                    .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                    .build());
          }
          for (String name : List.of("b", "c", "d")) {
            manager.createArticle(
                LAKE,
                ArticleCreate.builder()
                    .withName(name)
                    .withTitle("Same")
                    .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                    .build());
          }
          return null;
        });
    var filter = ArticleListFilter.builder().withLimit(1).withOffset(1).build();
    var page = as("viewer", () -> manager.listArticleSummaries(LAKE, filter));
    assertEquals(List.of("c"), summaryNames(page));
    assertTrue(page.hasMore());
  }

  @TestTemplate
  void generalGovernsDefaultArticlesAndMovesWithoutMetalakeGrants() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "salesDefinition",
        SecurableObjects.parse(
            "Sales",
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.ManageDefinitions.allow(), Privileges.UseDomain.allow())));
    role(
        "generalDefinition",
        SecurableObjects.parse(
            Domain.GENERAL,
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.CreateDefinition.allow(), Privileges.UseDomain.allow())));
    user("salesOnly", "salesDefinition");
    user("both", "generalDefinition", "salesDefinition");
    user("generalOnly", "generalDefinition");
    as(
        "salesOnly",
        () -> manager.createArticle(LAKE, article("local", ArticleStatus.DRAFT, "Sales")));
    as(
        "salesOnly",
        () ->
            assertThrows(
                ForbiddenException.class, () -> manager.detachDomain(LAKE, "local", "Sales")));
    as(
        "both",
        () -> {
          manager.detachDomain(LAKE, "local", "Sales");
          return null;
        });
    assertEquals(
        List.of(Domain.GENERAL),
        as("lakeOwner", () -> manager.loadArticle(LAKE, "local")).article().domains());
    as(
        "generalOnly",
        () -> manager.createArticle(LAKE, article("global", ArticleStatus.PUBLISHED)));
    assertEquals(
        List.of("global"),
        summaryNames(
            as(
                "generalOnly",
                () ->
                    manager.listArticleSummaries(
                        LAKE, ArticleListFilter.builder().withDomain(Domain.GENERAL).build()))));
    assertThrows(
        NoSuchKnowledgeBaseArticleException.class,
        () -> as("salesOnly", () -> manager.loadArticle(LAKE, "global")));
  }

  @TestTemplate
  void domainAdminCannotDetachHiddenDraftWithoutArticlePrivileges() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.DRAFT, null, AUDIT_INFO);
    role("domainAdmin", Privileges.allow("MANAGE_DOMAIN"));
    user("steward", "domainAdmin");
    var draft =
        as(
            "lakeOwner",
            () -> manager.createArticle(LAKE, article("draft", ArticleStatus.DRAFT, "Sales")));
    for (String caller : List.of("outsider", "steward")) {
      as(
          caller,
          () -> {
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.detachDomain(LAKE, "missing", "Sales"));
            assertThrows(
                NoSuchKnowledgeBaseArticleException.class,
                () -> manager.detachDomain(LAKE, "draft", "Sales"));
            return null;
          });
    }
    assertEquals(
        draft.revisionToken(),
        as("lakeOwner", () -> manager.loadArticle(LAKE, "draft")).revisionToken());
    as(
        "lakeOwner",
        () -> {
          manager.detachDomain(LAKE, "draft", "Sales");
          return null;
        });
    var after = as("lakeOwner", () -> manager.loadArticle(LAKE, "draft"));
    assertEquals(draft.article().revision() + 1, after.article().revision());
    assertEquals(List.of(Domain.GENERAL), after.article().domains());
    assertTrue(
        DomainMetaService.getInstance().deleteDomain(NameIdentifierUtil.ofDomain(LAKE, "Sales")));
  }

  @TestTemplate
  void reparentRevokesInheritedAuthorityBeforeAlterAndDetach() throws Exception {
    insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    role(
        "salesAdmin",
        SecurableObjects.parse(
            "Sales",
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.allow("MANAGE_DEFINITIONS"), Privileges.UseDomain.allow())));
    role(
        "generalEdit",
        SecurableObjects.parse(
            Domain.GENERAL,
            MetadataObject.Type.DOMAIN,
            List.of(Privileges.ManageDefinitions.allow())));
    user("salesWriter", "generalEdit", "salesAdmin", "view");
    for (boolean detach : List.of(false, true)) {
      String name = detach ? "detach" : "alter";
      insertDomain(LAKE, name, Domain.Status.PUBLISHED, "Sales", AUDIT_INFO);
      var before =
          as(
              "lakeOwner",
              () ->
                  manager.createArticle(
                      LAKE,
                      article(
                          name,
                          ArticleStatus.PUBLISHED,
                          detach ? new String[] {name} : new String[0])));
      var observed = Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(nodeA));
      var moved = new AtomicBoolean();
      var worker = Executors.newSingleThreadExecutor();
      try {
        // Commit the move after the initial inherited grant, before the write takes endpoint locks.
        Mockito.doAnswer(
                call -> {
                  boolean granted =
                      nodeA.authorize(
                          call.getArgument(0),
                          LAKE,
                          call.getArgument(2),
                          (detach
                              ? Privilege.Name.MANAGE_DEFINITIONS
                              : Privilege.Name.CREATE_DEFINITION),
                          call.getArgument(4));
                  if (granted && moved.compareAndSet(false, true)) {
                    worker
                        .submit(
                            () ->
                                DomainRelService.getInstance()
                                    .setDomainParentAndGet(
                                        NameIdentifierUtil.ofDomain(LAKE, name),
                                        NameIdentifierUtil.ofDomain(LAKE, "Finance"),
                                        AUDIT_INFO,
                                        ignored -> {}))
                        .get(30, TimeUnit.SECONDS);
                  }
                  return granted;
                })
            .when(observed)
            .authorize(
                Mockito.any(),
                Mockito.eq(LAKE),
                Mockito.eq(MetadataObjects.of(null, "Sales", MetadataObject.Type.DOMAIN)),
                Mockito.eq(
                    (detach
                        ? Privilege.Name.MANAGE_DEFINITIONS
                        : Privilege.Name.CREATE_DEFINITION)),
                Mockito.any());
        env.setGravitinoAuthorizer(observed);
        as(
            "salesWriter",
            () -> {
              assertThrows(
                  ForbiddenException.class,
                  () -> {
                    if (detach) {
                      manager.detachDomain(LAKE, name, name);
                    } else {
                      manager.alterArticle(
                          LAKE,
                          name,
                          before.revisionToken(),
                          KnowledgeBaseArticleChange.updateBody(
                              ArticleBody.of(ArticleBody.Format.MARKDOWN, "changed")),
                          domains(name));
                    }
                  });
              return null;
            });
        assertTrue(moved.get());
      } finally {
        env.setGravitinoAuthorizer(nodeA);
        worker.shutdownNow();
      }
      var after = as("lakeOwner", () -> manager.loadArticle(LAKE, name));
      assertEquals(before.revisionToken(), after.revisionToken());
      assertEquals(before.article().domainIds(), after.article().domainIds());
      assertEquals(
          "body", as("lakeOwner", () -> manager.getArticleContent(LAKE, name)).body().content());
    }
  }

  @TestTemplate
  void columnEditsBatchResolutionAndLockedRevalidation() throws Exception {
    installAssetCatalog();
    createAndInsertCatalog(LAKE, "warehouse");
    createAndInsertSchema(LAKE, "warehouse", "sales");
    List<ColumnEntity> columns = new ArrayList<>();
    List<ArticleObjectIdentifier> targets = new ArrayList<>();
    for (int i = 0; i < 32; i++) {
      String name = "field." + i;
      columns.add(
          ColumnEntity.builder()
              .withId(ids.incrementAndGet())
              .withName(name)
              .withPosition(i)
              .withDataType(Types.IntegerType.get())
              .withNullable(true)
              .withAutoIncrement(false)
              .withAuditInfo(AUDIT_INFO)
              .build());
      targets.add(
          ArticleObjectIdentifier.of(
              MetadataObject.Type.COLUMN, List.of("warehouse", "sales", "orders"), name));
    }
    backend.insert(
        TableEntity.builder()
            .withId(ids.incrementAndGet())
            .withName("orders")
            .withNamespace(Namespace.of(LAKE, "warehouse", "sales"))
            .withColumns(columns)
            .withAuditInfo(AUDIT_INFO)
            .build(),
        false);
    var objects = targets.toArray(ArticleObjectIdentifier[]::new);
    as(
        "lakeOwner",
        () -> {
          try (var queries = ArticleQueries.record()) {
            manager.createArticle(
                LAKE,
                ArticleCreate.builder()
                    .withTitle("Guide")
                    .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                    .addObjects(objects)
                    .build());
            assertEquals(2, queries.count("selectColumnIdsByTableIdAndNames"));
            assertEquals(0, queries.count("selectColumnIdByTableIdAndName"));
          }
          assertEquals(targets, manager.listAssetBindings(LAKE, "guide", 32, 0).objects());
          try (var queries = ArticleQueries.record()) {
            manager.alterArticle(
                LAKE, "guide", null, KnowledgeBaseArticleChange.removeObjects(objects));
            assertEquals(2, queries.count("selectColumnIdsByTableIdAndNames"));
            assertEquals(0, queries.count("selectColumnIdByTableIdAndName"));
          }
          assertTrue(manager.listAssetBindings(LAKE, "guide", 32, 0).objects().isEmpty());
          return null;
        });
  }

  @TestTemplate
  void assetPreviewWithLegacyAuthorizerPreservesStoredBindings() throws Exception {
    installAssetCatalog();
    var glossary = new GlossaryManager(ids::incrementAndGet, true);
    as("lakeOwner", () -> glossary.createTerm(LAKE, TermSpec.builder("Cost").build()));
    createAndInsertCatalog(LAKE, "warehouse");
    createAndInsertSchema(LAKE, "warehouse", "sales");
    backend.insert(
        createTableEntity(
            ids.incrementAndGet(), Namespace.of(LAKE, "warehouse", "sales"), "orders", AUDIT_INFO),
        false);
    var table =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.TABLE, List.of("warehouse", "sales"), "orders");
    as(
        "lakeOwner",
        () -> {
          var created =
              manager.createArticle(
                  LAKE,
                  ArticleCreate.builder()
                      .withTitle("Guide")
                      .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "original"))
                      .addTerms("Cost")
                      .addObjects(table)
                      .build());
          var provider =
              Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(nodeA));
          Mockito.doReturn(false).when(provider).supportsResolvedTargetAuthorization();
          env.setGravitinoAuthorizer(provider);
          var loaded = manager.loadArticle(LAKE, "guide").article();
          assertTrue(loaded.objects().isEmpty());
          assertFalse(loaded.objectsHasMore());
          var body = ArticleBody.of(ArticleBody.Format.MARKDOWN, "edited");
          var edited =
              manager.alterArticle(
                  LAKE,
                  "guide",
                  created.revisionToken(),
                  KnowledgeBaseArticleChange.updateBody(body));
          assertTrue(edited.article().objects().isEmpty());
          assertEquals(created.article().terms(), edited.article().terms());
          assertEquals(1, edited.article().bindings().size());
          assertEquals("GLOSSARY_TERM", edited.article().bindings().iterator().next().targetType());
          assertEquals(created.article().revision() + 1, edited.article().revision());
          assertEquals(body, manager.getArticleContent(LAKE, "guide").body());
          var catalogManager = env.catalogManager();
          Mockito.clearInvocations(catalogManager);
          assertThrows(
              ForbiddenException.class,
              () ->
                  manager.createArticle(
                      LAKE,
                      ArticleCreate.builder()
                          .withTitle("Other")
                          .withBody(body)
                          .addObjects(table)
                          .build()));
          assertThrows(
              ForbiddenException.class, () -> manager.listAssetBindings(LAKE, "guide", 1, 0));
          assertThrows(
              ForbiddenException.class,
              () -> manager.listAssetIdentifiersForEdit(LAKE, "guide", 1, 0));
          assertThrows(
              ForbiddenException.class,
              () -> manager.listArticlesForObject(LAKE, table, true, 1, 0));
          assertThrows(
              ForbiddenException.class,
              () ->
                  manager.alterArticle(
                      LAKE, "guide", null, KnowledgeBaseArticleChange.removeObjects(table)));
          Mockito.verifyNoInteractions(catalogManager);
          env.setGravitinoAuthorizer(nodeA);
          assertEquals(List.of(table), manager.loadArticle(LAKE, "guide").article().objects());
          return null;
        });
  }

  @TestTemplate
  void assetPrivilegesFilterBindingsBeforeOffsetAndRecheckNoOps() throws Exception {
    installAssetCatalog();
    createAndInsertCatalog(LAKE, "warehouse");
    createAndInsertSchema(LAKE, "warehouse", "sales");
    var ns = Namespace.of(LAKE, "warehouse", "sales");
    var names = List.of("first", "hidden", "last");
    List<ArticleObjectIdentifier> targets = new ArrayList<>();
    for (String name : names) {
      backend.insert(createTableEntity(ids.incrementAndGet(), ns, name, AUDIT_INFO), false);
      targets.add(
          ArticleObjectIdentifier.of(
              MetadataObject.Type.TABLE, List.of("warehouse", "sales"), name));
    }
    role("useCatalog", Privileges.allow("USE_CATALOG"));
    role("useSchema", Privileges.allow("USE_SCHEMA"));
    role("allTables", Privileges.allow("SELECT_TABLE"));
    role(
        "hideTable",
        SecurableObjects.parse(
            "warehouse.sales.hidden",
            MetadataObject.Type.TABLE,
            List.of(Privileges.deny("SELECT_TABLE"))));
    user("assetEditor", "manage", "useCatalog", "useSchema", "allTables", "hideTable");
    var created =
        as(
            "lakeOwner",
            () ->
                manager.createArticle(
                    LAKE,
                    ArticleCreate.builder()
                        .withTitle("Guide")
                        .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                        .addObjects(targets.toArray(ArticleObjectIdentifier[]::new))
                        .build()));
    as(
        "assetEditor",
        () -> {
          var observed =
              Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(nodeA));
          env.setGravitinoAuthorizer(observed);
          var first = manager.listAssetBindings(LAKE, "guide", 1, 0);
          var contexts = ArgumentCaptor.forClass(AuthorizationRequestContext.class);
          Mockito.verify(observed, Mockito.atLeast(3))
              .isOwner(
                  Mockito.any(),
                  Mockito.eq(LAKE),
                  Mockito.eq(MetadataObjects.of(List.of("warehouse"), MetadataObject.Type.CATALOG)),
                  contexts.capture());
          assertEquals(1, contexts.getAllValues().stream().distinct().count());
          env.setGravitinoAuthorizer(nodeA);
          assertEquals(List.of(targets.get(0)), first.objects());
          assertTrue(first.hasMore());
          var last = manager.loadArticle(LAKE, "guide", 1, 1).article();
          assertEquals(List.of(targets.get(2)), last.objects());
          assertFalse(last.objectsHasMore());
          assertThrows(
              NoSuchMetadataObjectException.class,
              () -> manager.listArticlesForObject(LAKE, targets.get(1), true, 1, 0));
          assertThrows(
              NoSuchMetadataObjectException.class,
              () ->
                  manager.alterArticle(
                      LAKE,
                      "guide",
                      null,
                      KnowledgeBaseArticleChange.updateTitle("Changed"),
                      KnowledgeBaseArticleChange.addObjects(targets.get(1))));
          assertEquals(created.revisionToken(), manager.loadArticle(LAKE, "guide").revisionToken());
          assertThrows(
              NoSuchMetadataObjectException.class,
              () ->
                  manager.alterArticle(
                      LAKE,
                      "guide",
                      null,
                      KnowledgeBaseArticleChange.removeObjects(targets.get(1)),
                      KnowledgeBaseArticleChange.addObjects(targets.get(1))));
          var identifiers = manager.listAssetIdentifiersForEdit(LAKE, "guide", 1, 1);
          assertEquals(List.of(targets.get(1)), identifiers.objects());
          assertTrue(identifiers.hasMore());
          var lastIdentifiers = manager.listAssetIdentifiersForEdit(LAKE, "guide", 2, 2);
          assertEquals(List.of(targets.get(2)), lastIdentifiers.objects());
          assertFalse(lastIdentifiers.hasMore());
          assertTrue(manager.listAssetIdentifiersForEdit(LAKE, "guide", 1, 3).objects().isEmpty());
          manager.alterArticle(
              LAKE,
              "guide",
              created.revisionToken(),
              KnowledgeBaseArticleChange.removeObjects(targets.get(1)));
          assertEquals(
              List.of(targets.get(0), targets.get(2)),
              manager.listAssetIdentifiersForEdit(LAKE, "guide", 20, 0).objects());
          assertThrows(
              NoSuchMetadataObjectException.class,
              () ->
                  manager.alterArticle(
                      LAKE,
                      "guide",
                      null,
                      KnowledgeBaseArticleChange.removeObjects(targets.get(1))));
          assertThrows(
              NoSuchMetadataObjectException.class,
              () ->
                  manager.alterArticle(
                      LAKE, "guide", null, KnowledgeBaseArticleChange.addObjects(targets.get(1))));
          return null;
        });
    assertTrue(
        as("viewer", () -> manager.listAssetBindings(LAKE, "guide", 1, 0)).objects().isEmpty());
    as(
        "viewer",
        () ->
            assertThrows(
                ForbiddenException.class,
                () -> manager.listAssetIdentifiersForEdit(LAKE, "guide", 1, 0)));
  }

  @TestTemplate
  void assetBindingsRespectInheritedSchemaGrantsAndDenies() throws Exception {
    installAssetCatalog();
    String previousSeparator = env.config().get(Configs.SCHEMA_SEPARATOR);
    try {
      Mockito.when(env.config().get(Configs.SCHEMA_SEPARATOR)).thenReturn("/");
      createAndInsertCatalog(LAKE, "warehouse");
      createAndInsertSchema(LAKE, "warehouse", "sales/retail");
      createAndInsertTableEntity(Namespace.of(LAKE, "warehouse", "sales/retail"), "orders");
      var table =
          ArticleObjectIdentifier.of(
              MetadataObject.Type.TABLE, List.of("warehouse", "sales/retail"), "orders");
      role("useCatalog", Privileges.allow("USE_CATALOG"));
      role("useSchema", Privileges.allow("USE_SCHEMA"));
      role("readTables", Privileges.allow("SELECT_TABLE"));
      role(
          "readSales",
          SecurableObjects.parse(
              "warehouse.sales",
              MetadataObject.Type.SCHEMA,
              List.of(Privileges.allow("SELECT_TABLE"))));
      role(
          "denySales",
          SecurableObjects.parse(
              "warehouse.sales",
              MetadataObject.Type.SCHEMA,
              List.of(Privileges.deny("SELECT_TABLE"))));
      user("salesReader", "view", "useCatalog", "useSchema", "readSales");
      user("otherReader", "view", "useCatalog", "useSchema", "readTables", "denySales");
      as(
          "lakeOwner",
          () ->
              manager.createArticle(
                  LAKE,
                  ArticleCreate.builder()
                      .withTitle("Guide")
                      .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                      .addObjects(table)
                      .build()));
      as(
          "salesReader",
          () -> {
            assertEquals(
                "guide",
                manager.listArticlesForObject(LAKE, table, false, 1, 0).articles().get(0).name());
            assertEquals(List.of(table), manager.listAssetBindings(LAKE, "guide", 1, 0).objects());
            return null;
          });
      as(
          "otherReader",
          () -> {
            assertThrows(
                NoSuchMetadataObjectException.class,
                () -> manager.listArticlesForObject(LAKE, table, false, 1, 0));
            var page = manager.listAssetBindings(LAKE, "guide", 1, 0);
            assertTrue(page.objects().isEmpty());
            assertFalse(page.hasMore());
            return null;
          });
    } finally {
      Mockito.when(env.config().get(Configs.SCHEMA_SEPARATOR)).thenReturn(previousSeparator);
    }
  }

  @TestTemplate
  void columnUsesTableReadPermissionAndChecksTheCurrentTableId() throws Exception {
    var catalog = installAssetCatalog();
    Mockito.when(catalog.capability())
        .thenReturn(
            new Capability() {
              @Override
              public CapabilityResult caseSensitiveOnName(Scope scope) {
                return CapabilityResult.unsupported("case insensitive");
              }
            });
    createAndInsertCatalog(LAKE, "warehouse");
    createAndInsertSchema(LAKE, "warehouse", "sales");
    var ns = Namespace.of(LAKE, "warehouse", "sales");
    var table =
        TableEntity.builder()
            .withId(ids.incrementAndGet())
            .withNamespace(ns)
            .withName("orders")
            .withColumns(
                List.of(
                    ColumnEntity.builder()
                        .withId(ids.incrementAndGet())
                        .withName("total.amount")
                        .withDataType(Types.IntegerType.get())
                        .withPosition(0)
                        .withNullable(true)
                        .withAutoIncrement(false)
                        .withAuditInfo(AUDIT_INFO)
                        .build()))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(table, false);
    role("useCatalog", Privileges.allow("USE_CATALOG"));
    role("useSchema", Privileges.allow("USE_SCHEMA"));
    role(
        "ordersReader",
        SecurableObjects.parse(
            "warehouse.sales.orders",
            MetadataObject.Type.TABLE,
            List.of(Privileges.allow("SELECT_TABLE"))));
    user("ordersReaderUser", "view", "useCatalog", "useSchema", "ordersReader");
    var column =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.COLUMN, List.of("warehouse", "sales", "orders"), "total.amount");
    as(
        "lakeOwner",
        () ->
            manager.createArticle(
                LAKE,
                ArticleCreate.builder()
                    .withTitle("Guide")
                    .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                    .addObjects(column)
                    .build()));
    assertEquals(
        List.of(column),
        as("ordersReaderUser", () -> manager.loadArticle(LAKE, "guide")).article().objects());
    var alias =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.COLUMN, List.of("warehouse", "sales", "ORDERS"), "total.amount");
    assertEquals(
        "guide",
        as("ordersReaderUser", () -> manager.listArticlesForObject(LAKE, alias, false, 1, 0))
            .articles()
            .get(0)
            .name());
    backend.delete(table.nameIdentifier(), Entity.EntityType.TABLE, false);
    createAndInsertTableEntity(ns, "orders");
    var replacement =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.TABLE, List.of("warehouse", "sales"), "orders");
    as(
        "lakeOwner",
        () ->
            manager.alterArticle(
                LAKE, "guide", null, KnowledgeBaseArticleChange.addObjects(replacement)));
    as(
        "ordersReaderUser",
        () -> {
          assertTrue(manager.loadArticle(LAKE, "guide").article().objects().isEmpty());
          assertThrows(
              NoSuchMetadataObjectException.class,
              () -> manager.listArticlesForObject(LAKE, replacement, false, 1, 0));
          return null;
        });
  }

  @TestTemplate
  void sweepPreservesLiveBindingHiddenFromCaller() throws Exception {
    installAssetCatalog();
    createAndInsertCatalog(LAKE, "warehouse");
    createAndInsertSchema(LAKE, "warehouse", "sales");
    var ns = Namespace.of(LAKE, "warehouse", "sales");
    backend.insert(createTableEntity(ids.incrementAndGet(), ns, "orders", AUDIT_INFO), false);
    var orders =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.TABLE, List.of("warehouse", "sales"), "orders");
    var created =
        as(
            "lakeOwner",
            () ->
                manager.createArticle(
                    LAKE,
                    ArticleCreate.builder()
                        .withTitle("Guide")
                        .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
                        .addObjects(orders)
                        .build()));
    as(
        "viewer",
        () -> {
          assertTrue(manager.listAssetBindings(LAKE, "guide", 1, 0).objects().isEmpty());
          assertEquals(
              0,
              OrphanedMetadataObjectRelationService.getInstance()
                  .softDeleteOrphanedRelations(MetadataObject.Type.TABLE, 10));
          return null;
        });
    var loaded = as("lakeOwner", () -> manager.loadArticle(LAKE, "guide"));
    assertEquals(List.of(orders), loaded.article().objects());
    assertEquals(created.revisionToken(), loaded.revisionToken());
  }

  private BaseCatalog<?> installAssetCatalog() throws Exception {
    // Role loading resolves the catalog's case and table-name rules for its securable objects.
    var manager = Mockito.mock(CatalogManager.class);
    var catalog = Mockito.mock(BaseCatalog.class);
    Mockito.when(catalog.capability()).thenReturn(new Capability() {});
    Mockito.doAnswer(
            call -> {
              ThrowableFunction<BaseCatalog<?>, Object> operation = call.getArgument(1);
              return operation.apply(catalog);
            })
        .when(manager)
        .doWithCatalog(Mockito.any(), Mockito.any());
    FieldUtils.writeField(env, "catalogManager", manager, true);
    return catalog;
  }

  private static KnowledgeBaseArticleChange domains(String... names) {
    return KnowledgeBaseArticleChange.updateDomains(names);
  }

  private static List<String> summaryNames(ArticlePage page) {
    return page.articles().stream().map(ArticleSummary::name).toList();
  }

  private static ArticleCreate article(String name, ArticleStatus status, String... domains) {
    return ArticleCreate.builder()
        .withName(name)
        .withTitle(name)
        .addDomains(domains)
        .withStatus(status)
        .withBody(ArticleBody.of(ArticleBody.Format.MARKDOWN, "body"))
        .build();
  }

  /** Counts mapper reads on the test thread while a recording is open. */
  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "query",
          args = {MappedStatement.class, Object.class, RowBounds.class, ResultHandler.class}))
  public static final class ArticleQueries implements Interceptor, AutoCloseable {
    private static final ThreadLocal<List<String>> READS = new ThreadLocal<>();

    private static ArticleQueries record() {
      var config = SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().getConfiguration();
      var recorder = new ArticleQueries();
      if (config.getInterceptors().stream().noneMatch(ArticleQueries.class::isInstance)) {
        config.addInterceptor(recorder);
      }
      READS.set(new ArrayList<>());
      return recorder;
    }

    private long count(String name) {
      return READS.get().stream().filter(name::equals).count();
    }

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      if (READS.get() != null) {
        String id = ((MappedStatement) invocation.getArgs()[0]).getId();
        String method = id.substring(id.lastIndexOf('.') + 1);
        if (method.equals("selectOwnerByMetadataObjectIdAndType")) {
          method += "." + ((Map<?, ?>) invocation.getArgs()[1]).get("metadataObjectType");
        }
        READS.get().add(method);
      }
      return invocation.proceed();
    }

    @Override
    public void close() {
      READS.remove();
    }
  }

  private void role(String name, Privilege privilege) throws Exception {
    role(name, SecurableObjects.ofMetalake(LAKE, List.of(privilege)));
  }

  private void role(String name, SecurableObject object) throws Exception {
    backend.insert(
        createRoleEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofRoleNamespace(LAKE),
            name,
            AUDIT_INFO,
            List.of(object),
            null),
        false);
  }

  private void user(String name, String... roles) throws Exception {
    List<String> roleNames = List.of(roles);
    backend.insert(
        createUserEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofUserNamespace(LAKE),
            name,
            AUDIT_INFO,
            roleNames,
            roleIds(roleNames)),
        false);
  }

  private List<Long> roleIds(List<String> roles) throws Exception {
    List<Long> ids = new ArrayList<>();
    for (String role : roles) {
      ids.add(backend.get(NameIdentifierUtil.ofRole(LAKE, role), Entity.EntityType.ROLE).id());
    }
    return ids;
  }

  private static <T> T as(String user, PrivilegedExceptionAction<T> work) throws Exception {
    return PrincipalUtils.doAs(new UserPrincipal(user), work);
  }
}
