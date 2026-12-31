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
package org.apache.gravitino.glossary;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.security.PrivilegedExceptionAction;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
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
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.domain.DomainChange;
import org.apache.gravitino.domain.DomainDispatcher;
import org.apache.gravitino.domain.DomainManager;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.glossary.TermMatchDTO;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.NoSuchUserException;
import org.apache.gravitino.exceptions.NonEmptyDomainException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.server.authorization.DomainAuthzHelper;
import org.apache.gravitino.server.authorization.jcasbin.JcasbinAuthorizer;
import org.apache.gravitino.storage.relational.RelationalEntityStore;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.DomainMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRelMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper;
import org.apache.gravitino.storage.relational.po.GlossaryTermPO;
import org.apache.gravitino.storage.relational.service.GlossaryDomainFixtures;
import org.apache.gravitino.storage.relational.service.GlossaryInvariants;
import org.apache.gravitino.storage.relational.service.GlossaryTermDomainService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.POConverters;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.tag.TagValue;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.AdditionalAnswers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;

/** Runs glossary domain membership against real grant, domain and term rows (T7). */
class TestGlossaryDomains extends TestJDBCBackend {
  private static final String LAKE = "glossary";
  private final AtomicLong ids = new AtomicLong(100);
  private final GlossaryManager manager = new GlossaryManager(ids::incrementAndGet, true);
  private final GravitinoEnv env = GravitinoEnv.getInstance();
  private GravitinoAuthorizer previous;
  private EntityStore previousStore;
  private DomainDispatcher previousDomains;
  private CatalogManager previousCatalogs;
  private RelationalEntityStore store;
  private JcasbinAuthorizer authorizer;
  private OwnerManager owners;

  @BeforeEach
  void setUpDomains() throws Exception {
    previous = env.gravitinoAuthorizer();
    previousStore = (EntityStore) FieldUtils.readField(env, "entityStore", true);
    previousDomains =
        (DomainDispatcher) FieldUtils.readField(env, "internalDomainDispatcher", true);
    previousCatalogs = (CatalogManager) FieldUtils.readField(env, "catalogManager", true);
    FieldUtils.writeField(env, "catalogManager", Mockito.mock(CatalogManager.class), true);
    Config config = env.config();
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_CACHE_EXPIRATION_SECS))
        .thenReturn(3600L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_ROLE_CACHE_SIZE)).thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_OWNER_CACHE_SIZE)).thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_METADATA_ID_CACHE_SIZE))
        .thenReturn(1000L);
    Mockito.when(config.get(Configs.GRAVITINO_AUTHORIZATION_CHANGE_POLL_INTERVAL_SECS))
        .thenReturn(3600L);
    store = RelationalEntityStore.forOfflineMigration(backend, config);
    FieldUtils.writeField(
        env,
        "entityStore",
        Mockito.mock(EntityStore.class, AdditionalAnswers.delegatesTo(store)),
        true);
    FieldUtils.writeField(
        env, "internalDomainDispatcher", new DomainManager(ids::incrementAndGet, store), true);
    owners = new OwnerManager(store);
    createAndInsertMakeLake(LAKE);
    GlossaryDomainFixtures.insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    GlossaryDomainFixtures.insertDomain(
        LAKE, "Retail", Domain.Status.PUBLISHED, "Sales", AUDIT_INFO);
    GlossaryDomainFixtures.insertDomain(
        LAKE, "HiddenSub", Domain.Status.DRAFT, "Sales", AUDIT_INFO);
    GlossaryDomainFixtures.insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    GlossaryDomainFixtures.insertDomain(LAKE, "DraftX", Domain.Status.DRAFT, null, AUDIT_INFO);
    metalakeRole("view", Privileges.allow("VIEW_DEFINITION"));
    metalakeRole("create", Privileges.allow("CREATE_DEFINITION"));
    metalakeRole("manage", Privileges.allow("MANAGE_DEFINITIONS"));
    metalakeRole("domainAdmin", Privileges.allow("MANAGE_DOMAIN"));
    domainRole("useSales", "Sales");
    domainRole("useFinance", "Finance");
    user("viewer", "view", "useSales");
    user("writer", "create", "useSales");
    user("writer2", "create", "useSales");
    user("admin", "manage", "useSales", "useFinance");
    user("domainAdmin", "domainAdmin");
    user("lakeOwner");
    OwnerMetaService.getInstance()
        .setOwner(
            NameIdentifier.of(LAKE),
            Entity.EntityType.METALAKE,
            NameIdentifierUtil.ofUser(LAKE, "lakeOwner"),
            Entity.EntityType.USER);
    authorizer = new JcasbinAuthorizer();
    authorizer.initialize();
    env.setGravitinoAuthorizer(authorizer);
  }

  @AfterEach
  void tearDownDomains() throws Exception {
    try {
      if (authorizer != null) authorizer.close();
      GlossaryInvariants.assertDefinitions();
      GlossaryInvariants.assertRelations();
      GlossaryInvariants.assertDomainMembership();
    } finally {
      env.setGravitinoAuthorizer(previous);
      FieldUtils.writeField(env, "entityStore", previousStore, true);
      FieldUtils.writeField(env, "internalDomainDispatcher", previousDomains, true);
      FieldUtils.writeField(env, "catalogManager", previousCatalogs, true);
    }
  }

  @TestTemplate
  void testInheritedDefinitionGrantsAndMembershipWrites() throws Exception {
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    user("salesAuthor", "salesCreate", "useSales", "useFinance");
    user("financeSteward", "financeManage", "useFinance", "useSales");
    legacyTerm("Both", "Retail", "Finance");
    create("Unassigned");
    as(
        "salesAuthor",
        () -> {
          GlossaryTermEntity own =
              manager.createTerm(
                  LAKE,
                  TermSpec.builder("Child term")
                      .withDomains("Retail")
                      .withStatus(GlossaryTerm.Status.DRAFT)
                      .build());
          assertEquals(
              "edited",
              manager
                  .alterTerm(LAKE, own.name(), TermChange.updateDefinition("edited"))
                  .definition());
          assertThrows(
              ForbiddenException.class,
              () ->
                  manager.alterTerm(
                      LAKE, own.name(), TermChange.setStatus(GlossaryTerm.Status.APPROVED)));
          assertThrows(
              ForbiddenException.class,
              () ->
                  manager.alterTerm(
                      LAKE,
                      own.name(),
                      TermChange.removeDomain("Retail"),
                      TermChange.addDomain("Finance")));
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  manager.createTerm(
                      LAKE, TermSpec.builder("Mixed").withDomains("Retail", "Finance").build()));
          assertThrows(
              ForbiddenException.class,
              () -> manager.createTerm(LAKE, TermSpec.builder("Unscoped").build()));
          assertThrows(
              ForbiddenException.class,
              () -> manager.alterTerm(LAKE, "Both", TermChange.updateDefinition("denied")));
          assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "Unassigned"));
          assertEquals(List.of("Both", "Child term"), names(manager.listTerms(LAKE)));
          assertTrue(
              owners
                  .getOwner(
                      LAKE, MetadataObjects.of(null, "Both", MetadataObject.Type.GLOSSARY_TERM))
                  .isPresent());
          return null;
        });
    as(
        "financeSteward",
        () -> {
          assertEquals(
              GlossaryTerm.Status.DEPRECATED,
              manager
                  .alterTerm(LAKE, "Both", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED))
                  .status());
          assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "Child term"));
          assertThrows(
              ForbiddenException.class,
              () -> manager.alterTerm(LAKE, "Both", TermChange.removeDomain("Finance")));
          manager.alterTerm(LAKE, "Both", TermChange.removeDomain("Retail"));
          assertArrayEquals(new String[] {"Finance"}, manager.getTerm(LAKE, "Both").domains());
          return null;
        });
  }

  @TestTemplate
  void testDraftMoveChecksFinalGoverningDomain() throws Exception {
    domainRole("financeCreate", "Finance", Privileges.CreateDefinition.allow());
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("alice", "financeCreate", "useFinance", "useSales");
    GlossaryTermEntity draft =
        as(
            "alice",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("Net revenue")
                        .withDomains("Finance")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    as(
        "alice",
        () -> {
          assertThrows(
              IllegalArgumentException.class,
              () -> manager.alterTerm(LAKE, draft.name(), TermChange.addDomain("Sales")));
          assertThrows(
              ForbiddenException.class,
              () -> manager.alterTerm(LAKE, draft.name(), TermChange.removeDomain("Finance")));
          assertThrows(
              ForbiddenException.class,
              () ->
                  manager.alterTerm(
                      LAKE,
                      draft.name(),
                      TermChange.removeDomain("Finance"),
                      TermChange.addDomain("Sales")));
          assertEquals(draft.revisionToken(), manager.getTerm(LAKE, draft.name()).revisionToken());
          return null;
        });
    user("bothAuthor", "financeCreate", "salesCreate", "useSales", "useFinance");
    as("lakeOwner", () -> transfer(draft, "bothAuthor"));
    as(
        "bothAuthor",
        () ->
            manager.alterTerm(
                LAKE,
                draft.name(),
                TermChange.addDomain("Sales"),
                TermChange.removeDomain("Finance")));
    assertArrayEquals(
        new String[] {"Sales"},
        as("lakeOwner", () -> manager.getTerm(LAKE, draft.name())).domains());
  }

  @TestTemplate
  void testGeneralAuthorNeedsNoMetalakeGrant() throws Exception {
    domainRole("generalCreate", Domain.GENERAL, Privileges.CreateDefinition.allow());
    domainRole("useGeneral", Domain.GENERAL);
    user("generalAuthor", "generalCreate", "useGeneral");
    GlossaryTermEntity term =
        as(
            "generalAuthor",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("Company standard")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    assertArrayEquals(new String[] {Domain.GENERAL}, term.domains());
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "generalAuthor",
                () ->
                    manager.createTerm(
                        LAKE,
                        TermSpec.builder("Finance standard").withDomains("Finance").build())));
  }

  @TestTemplate
  void testPublicationRequiresReadAccessOnlyToChangedRelationEndpoints() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage", "useSales");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity root = create("Root", "Sales");
    create("Part", "Finance");
    create("Peer", "Finance");
    as(
        "lakeOwner",
        () ->
            manager.alterTerm(
                LAKE,
                root.name(),
                TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
                TermChange.addContains("Part"),
                TermChange.setReplacement("Part"),
                TermChange.addBroader("Part"),
                TermChange.addRelated("Peer")));

    long edit =
        as(
                "lakeOwner",
                () ->
                    gated.alterTerm(
                        LAKE, root.name(), TermChange.updateDefinition("New definition")))
            .publication()
            .revisionId();
    as("salesSteward", () -> gated.publishCandidate(LAKE, root.id(), edit));
    assertEquals(
        "New definition", as("lakeOwner", () -> manager.getTerm(LAKE, root.name())).definition());

    record Removal(GlossaryManager.Direction direction, String target, TermChange change) {}
    for (Removal removal :
        List.of(
            new Removal(
                GlossaryManager.Direction.CONTAINS, "Part", TermChange.removeContains("Part")),
            new Removal(
                GlossaryManager.Direction.REPLACED_BY, "Part", TermChange.clearReplacement("Part")),
            new Removal(
                GlossaryManager.Direction.BROADER, "Part", TermChange.removeBroader("Part")),
            new Removal(
                GlossaryManager.Direction.RELATED, "Peer", TermChange.removeRelated("Peer")))) {
      String liveToken = as("lakeOwner", () -> manager.getTerm(LAKE, root.name())).revisionToken();
      long version =
          as("lakeOwner", () -> gated.alterTerm(LAKE, root.name(), removal.change()))
              .publication()
              .revisionId();
      assertThrows(
          NoSuchTermException.class,
          () -> as("salesSteward", () -> gated.publishCandidate(LAKE, root.id(), version)));
      assertEquals(
          liveToken, as("lakeOwner", () -> manager.getTerm(LAKE, root.name())).revisionToken());
      assertEquals(
          TermPublication.State.SUBMITTED,
          as("lakeOwner", () -> gated.getTermRevision(LAKE, root.id(), version))
              .term()
              .publication()
              .state());
      assertEquals(
          List.of(removal.target()),
          names(
              as(
                  "lakeOwner",
                  () ->
                      manager.listRelations(LAKE, root.name(), removal.direction(), false, null))));

      as("lakeOwner", () -> gated.publishCandidate(LAKE, root.id(), version));
      assertTrue(
          as(
                  "lakeOwner",
                  () -> manager.listRelations(LAKE, root.name(), removal.direction(), false, null))
              .isEmpty());
    }
  }

  @TestTemplate
  void testReplacementEndpointsAreReadInOneBatch() throws Exception {
    create("Old");
    long previous = create("Previous").id();
    long intermediate = create("Intermediate").id();
    long successor = create("Successor").id();
    as(
        "lakeOwner",
        () ->
            manager.alterTerm(
                LAKE,
                "Old",
                TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
                TermChange.setReplacement("Previous")));
    Set<Long> endpoints = Set.of(previous, intermediate, successor);
    List<Set<Long>> batches = new ArrayList<>();
    try (MockedStatic<SqlSessions> ignored =
        observeMapper(
            GlossaryTermMetaMapper.class,
            call -> {
              if (call.getMethod().getName().equals("selectTermSnapshotsByIds")) {
                Set<Long> batch = Set.copyOf(call.<List<Long>>getArgument(2));
                if (!Collections.disjoint(batch, endpoints)) batches.add(batch);
              }
            })) {
      as(
          "lakeOwner",
          () ->
              manager.alterTerm(
                  LAKE,
                  "Old",
                  TermChange.setReplacement("Intermediate"),
                  TermChange.setReplacement("Successor")));
    }
    assertEquals(List.of(endpoints), batches);
    assertEquals(
        "Successor",
        as("lakeOwner", () -> new GlossaryTermViews(manager).getTerm(LAKE, "Old", null))
            .getReplacedBy());
  }

  @TestTemplate
  void testReviewedMoveUsesOnlyDestinationForDecision() throws Exception {
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("financeSteward", "financeManage", "useFinance", "useSales");
    user("salesSteward", "salesManage", "useSales");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity term = create("Net revenue", "Finance");
    GlossaryTermEntity moved =
        as(
            "financeSteward",
            () ->
                gated.alterTerm(
                    LAKE,
                    term.name(),
                    TermChange.removeDomain("Finance"),
                    TermChange.addDomain("Sales")));
    long version = moved.publication().revisionId();
    assertEquals(
        List.of(version), as("salesSteward", () -> gated.listTermRevisions(LAKE, term.id())));
    assertEquals(
        version,
        as("salesSteward", () -> gated.getTermRevision(LAKE, term.id(), version))
            .term()
            .publication()
            .revisionId());
    assertThrows(
        NoSuchTermException.class,
        () -> as("salesSteward", () -> gated.getTermRevision(LAKE, term.id(), 1)));
    assertThrows(
        ForbiddenException.class,
        () -> as("financeSteward", () -> gated.publishCandidate(LAKE, term.id(), version)));
    assertArrayEquals(
        new String[] {"Finance"},
        as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).domains());
    as("salesSteward", () -> gated.publishCandidate(LAKE, term.id(), version));
    assertArrayEquals(
        new String[] {"Sales"},
        as("salesSteward", () -> manager.getTerm(LAKE, term.name())).domains());
    long cleared =
        as(
                "salesSteward",
                () -> gated.alterTerm(LAKE, term.name(), TermChange.removeDomain("Sales")))
            .publication()
            .revisionId();
    assertThrows(
        ForbiddenException.class,
        () -> as("salesSteward", () -> gated.rejectCandidate(LAKE, term.id(), cleared)));
    domainRole("generalManage", Domain.GENERAL, Privileges.ManageDefinitions.allow());
    user("generalSteward", "generalManage");
    as("generalSteward", () -> gated.publishCandidate(LAKE, term.id(), cleared));
    assertArrayEquals(
        new String[] {Domain.GENERAL},
        as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).domains());
  }

  @TestTemplate
  void testSourceStewardCanRejectMoveAfterDestinationIsDeleted() throws Exception {
    GlossaryDomainFixtures.insertDomain(LAKE, "Staging", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    domainRole("financeView", "Finance", Privileges.ViewDefinition.allow());
    domainRole("useStaging", "Staging");
    user("financeSteward", "financeManage", "useFinance", "useStaging");
    user("financeViewer", "financeView", "useFinance");
    GlossaryTermEntity term = create("Gross margin", "Finance");
    GlossaryManager gated = approvalManager();
    long version =
        as(
                "financeSteward",
                () ->
                    gated.alterTerm(
                        LAKE,
                        term.name(),
                        TermChange.removeDomain("Finance"),
                        TermChange.addDomain("Staging")))
            .publication()
            .revisionId();
    env.internalDomainDispatcher().unpublishDomain(LAKE, "Staging");
    assertTrue(env.internalDomainDispatcher().deleteDomain(LAKE, "Staging"));
    assertThrows(
        NoSuchDomainException.class,
        () -> as("lakeOwner", () -> gated.publishCandidate(LAKE, term.id(), version)));
    assertThrows(
        ForbiddenException.class,
        () -> as("financeViewer", () -> gated.rejectCandidate(LAKE, term.id(), version)));
    assertThrows(
        ForbiddenException.class,
        () -> as("financeViewer", () -> gated.returnCandidateToDraft(LAKE, term.id(), version)));
    TermPublication rejected =
        as("financeSteward", () -> gated.rejectCandidate(LAKE, term.id(), version));
    assertEquals(TermPublication.State.REJECTED, rejected.state());
    assertArrayEquals(
        new String[] {"Finance"},
        as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).domains());
  }

  @TestTemplate
  void testDestinationStewardCannotReadPublishedHistoryOfHiddenDraft() throws Exception {
    domainRole("financeView", "Finance", Privileges.ViewDefinition.allow());
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "financeView", "salesManage", "useSales");
    GlossaryTermEntity original = create("Regional rate", "Finance");
    as(
        "lakeOwner",
        () ->
            manager.alterTerm(
                LAKE, original.name(), TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    GlossaryManager gated = approvalManager();
    long candidate =
        as(
                "lakeOwner",
                () ->
                    gated.alterTerm(
                        LAKE,
                        original.name(),
                        TermChange.removeDomain("Finance"),
                        TermChange.addDomain("Sales")))
            .publication()
            .revisionId();
    as(
        "salesSteward",
        () -> {
          assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, original.name()));
          assertEquals(List.of(candidate), gated.listTermRevisions(LAKE, original.id()));
          assertTrue(gated.listTermRevisions(LAKE, original.id(), candidate, 1).isEmpty());
          assertEquals(
              candidate,
              gated
                  .getTermRevision(LAKE, original.id(), candidate)
                  .term()
                  .publication()
                  .revisionId());
          assertThrows(
              NoSuchTermException.class,
              () ->
                  gated.getTermRevision(LAKE, original.id(), original.publication().revisionId()));
          return null;
        });
  }

  @TestTemplate
  void testDestinationReviewerCannotRewriteProposalAfterSourceMoves() throws Exception {
    GlossaryDomainFixtures.insertDomain(
        LAKE, "Operations", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    domainRole("opsManage", "Operations", Privileges.ManageDefinitions.allow());
    domainRole("useOps", "Operations");
    user("editor", "salesManage", "opsManage", "useSales", "useOps");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity original = create("Revenue", "Retail");
    GlossaryTermEntity candidate =
        as(
            "editor",
            () ->
                gated.alterTerm(
                    LAKE,
                    original.name(),
                    TermChange.removeDomain("Retail"),
                    TermChange.addDomain("Operations"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          NoSuchTermException.class,
          () ->
              as(
                  "editor",
                  () ->
                      gated.alterTerm(
                          LAKE,
                          original.name(),
                          candidate.revisionToken(),
                          TermChange.updateDefinition("changed"))));
    }
    GlossaryTermEntity saved =
        as(
                "lakeOwner",
                () ->
                    gated.getTermRevision(
                        LAKE, original.id(), candidate.publication().revisionId()))
            .term();
    assertEquals(candidate.definition(), saved.definition());
    assertEquals(candidate.revisionToken(), saved.revisionToken());
  }

  @TestTemplate
  void testSavedDraftMoveUsesCurrentDestinationGrantWhenSubmitted() throws Exception {
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("editor", "financeManage", "salesCreate", "useFinance", "useSales");
    GlossaryDomainFixtures.insertDomain(LAKE, "Other", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    GlossaryTermEntity original =
        as(
            "lakeOwner",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("Regional draft")
                        .withDomains("Finance")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity candidate =
        as(
            "editor",
            () ->
                gated.alterTerm(
                    LAKE,
                    original.name(),
                    TermChange.removeDomain("Finance"),
                    TermChange.addDomain("Retail"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Other");
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "editor",
                () ->
                    gated.submitDraft(LAKE, original.id(), candidate.publication().revisionId())));
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "editor",
                () ->
                    gated.alterTerm(
                        LAKE,
                        original.name(),
                        candidate.revisionToken(),
                        TermChange.updateDefinition("changed"))));
    assertEquals(
        TermPublication.State.DRAFT,
        as(
                "lakeOwner",
                () ->
                    gated.getTermRevision(
                        LAKE, original.id(), candidate.publication().revisionId()))
            .term()
            .publication()
            .state());
    assertEquals(
        original.revisionToken(),
        as("lakeOwner", () -> manager.getTerm(LAKE, original.name())).revisionToken());
  }

  @TestTemplate
  void testChoosingRetainedLegacyDomainRequiresVisibility() throws Exception {
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("editor", "financeManage", "salesCreate", "useFinance");
    GlossaryTermEntity term = legacyTerm("Legacy", "Finance", "Sales");
    GlossaryManager gated = approvalManager();
    as(
        "editor",
        () -> {
          for (GlossaryManager service : List.of(manager, gated)) {
            ForbiddenException failure =
                assertThrows(
                    ForbiddenException.class,
                    () -> service.alterTerm(LAKE, term.name(), TermChange.removeDomain("Finance")));
            assertFalse(failure.getMessage().contains("Sales"));
          }
          GlossaryTermEntity proposed =
              gated.alterTerm(
                  LAKE,
                  term.name(),
                  TermChange.updateDefinition("revised"),
                  TermChange.setStatus(GlossaryTerm.Status.DRAFT));
          assertThrows(
              ForbiddenException.class,
              () ->
                  gated.alterTerm(
                      LAKE,
                      term.name(),
                      proposed.revisionToken(),
                      TermChange.removeDomain("Finance")));
          return null;
        });
    assertArrayEquals(
        new String[] {"Finance", "Sales"},
        as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).domains());
  }

  @TestTemplate
  void testSavedApprovedMoveRechecksDestinationVisibilityAndIdentity() throws Exception {
    GlossaryDomainFixtures.insertDomain(
        LAKE, "Destination", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    domainRole("useDestination", "Destination");
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    user("editor", "financeManage", "useFinance", "useDestination");
    GlossaryTermEntity term = create("Regional rate", "Finance");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity draft =
        as(
            "editor",
            () ->
                gated.alterTerm(
                    LAKE,
                    term.name(),
                    TermChange.removeDomain("Finance"),
                    TermChange.addDomain("Destination"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    env.internalDomainDispatcher().unpublishDomain(LAKE, "Destination");
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "editor",
                () -> gated.submitDraft(LAKE, term.id(), draft.publication().revisionId())));
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "editor",
                () ->
                    gated.alterTerm(
                        LAKE,
                        term.name(),
                        draft.revisionToken(),
                        TermChange.updateDefinition("changed"))));
    env.internalDomainDispatcher().publishDomain(LAKE, "Destination");
    long submitted =
        as("editor", () -> gated.submitDraft(LAKE, term.id(), draft.publication().revisionId()))
            .revisionId();
    env.internalDomainDispatcher().unpublishDomain(LAKE, "Destination");
    assertTrue(env.internalDomainDispatcher().deleteDomain(LAKE, "Destination"));
    assertThrows(
        NoSuchDomainException.class,
        () -> as("admin", () -> gated.publishCandidate(LAKE, term.id(), submitted)));
    TermPublication rejected = as("admin", () -> gated.rejectCandidate(LAKE, term.id(), submitted));
    assertEquals(TermPublication.State.REJECTED, rejected.state());
    assertArrayEquals(
        new String[] {"Finance"},
        as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).domains());
  }

  @TestTemplate
  void testLegacyClearRetainsGeneralInPublishedVersion() throws Exception {
    GlossaryTermEntity term = create("Historical clear", "Finance");
    GlossaryManager gated = approvalManager();
    as(
        "lakeOwner",
        () -> {
          long lake = GlossaryManager.resolveMetalakeId(LAKE);
          SessionUtils.doMultipleWithCommit(
              () -> {
                var snapshot =
                    GlossaryTermRevisions.captureSnapshot(lake, term, Set.of(), Set.of(), Set.of());
                GlossaryTermRevisions.recordTermRevision(
                    lake, snapshot, term.version(), TermPublication.State.SUBMITTED, null);
              });
          long version = gated.listTermRevisions(LAKE, term.id()).get(0);
          assertArrayEquals(
              new String[] {Domain.GENERAL},
              gated.getTermRevision(LAKE, term.id(), version).term().domains());
          gated.publishCandidate(LAKE, term.id(), version);
          assertArrayEquals(
              new String[] {Domain.GENERAL},
              gated.getTermRevision(LAKE, term.id(), version).term().domains());
          assertArrayEquals(
              new String[] {Domain.GENERAL}, manager.getTerm(LAKE, term.name()).domains());
          return null;
        });
  }

  @TestTemplate
  void testLegacyDraftMoveRequiresOneDestinationBeforeSubmission() throws Exception {
    GlossaryTermEntity term = create("Historical move", "Finance");
    GlossaryManager gated = approvalManager();
    as(
        "lakeOwner",
        () -> {
          long lake = GlossaryManager.resolveMetalakeId(LAKE);
          Set<Long> selected = Set.of(domainId("Sales"), domainId("Retail"));
          // Recreate a saved move from an earlier version that allowed two proposed destinations.
          SessionUtils.doMultipleWithCommit(
              () -> {
                GlossaryTermRevisions.Snapshot snapshot =
                    GlossaryTermRevisions.captureSnapshot(lake, term, selected, Set.of(), Set.of());
                GlossaryTermRevisions.recordTermRevision(
                    lake, snapshot, term.version(), TermPublication.State.DRAFT, null);
              });
          List<Long> versions = gated.listTermRevisions(LAKE, term.id());
          long draftId = versions.get(0);
          String token = gated.getTermRevision(LAKE, term.id(), draftId).term().revisionToken();
          assertThrows(
              IllegalArgumentException.class, () -> gated.submitDraft(LAKE, term.id(), draftId));
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  gated.alterTerm(
                      LAKE, term.name(), token, TermChange.updateDefinition("updated")));
          assertEquals(versions, gated.listTermRevisions(LAKE, term.id()));
          GlossaryTermEntity corrected =
              gated.alterTerm(LAKE, term.name(), token, TermChange.removeDomain("Retail"));
          gated.publishCandidate(LAKE, term.id(), corrected.publication().revisionId());
          assertArrayEquals(new String[] {"Sales"}, manager.getTerm(LAKE, term.name()).domains());
          return null;
        });
  }

  @TestTemplate
  void testLegacyTermContentCanBeReviewedBeforeChoosingItsDomain() throws Exception {
    GlossaryTermEntity term = legacyTerm("Legacy", "Retail", "Finance");
    GlossaryManager gated = approvalManager();
    long proposed =
        as(
                "lakeOwner",
                () -> gated.alterTerm(LAKE, term.name(), TermChange.updateDefinition("corrected")))
            .publication()
            .revisionId();
    as("admin", () -> gated.publishCandidate(LAKE, term.id(), proposed));
    GlossaryTermEntity published = as("lakeOwner", () -> manager.getTerm(LAKE, term.name()));
    assertEquals("corrected", published.definition());
    assertArrayEquals(new String[] {"Finance", "Retail"}, published.domains());
  }

  @TestTemplate
  void testInheritedCreateFollowsParentIdWhenItsNameIsReused() throws Exception {
    long originalParent = domainId("Sales");
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("salesAuthor", "salesCreate", "useSales");
    MetadataObject sales = MetadataObjects.of(null, "Sales", MetadataObject.Type.DOMAIN);
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    AtomicBoolean renamed = new AtomicBoolean();
    Mockito.doAnswer(
            call -> {
              AuthorizationRequestContext context = call.getArgument(3);
              assertEquals(originalParent, context.observedTargetId(LAKE, sales));
              if (renamed.compareAndSet(false, true)) {
                env.internalDomainDispatcher()
                    .alterDomain(LAKE, "Sales", DomainChange.rename("Commerce"));
                GlossaryDomainFixtures.insertDomain(
                    LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
              }
              return AdditionalAnswers.delegatesTo(authorizer).answer(call);
            })
        .when(observed)
        .isOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.eq(sales), Mockito.any());
    env.setGravitinoAuthorizer(observed);
    GlossaryTermEntity term =
        as(
            "salesAuthor",
            () ->
                manager.createTerm(
                    LAKE, TermSpec.builder("Regional").withDomains("Retail").build()));
    assertTrue(renamed.get());
    assertArrayEquals(new String[] {"Retail"}, term.domains());

    domainRole("replacementManage", "Sales", Privileges.ManageDefinitions.allow());
    user("replacementSteward", "replacementManage");
    assertThrows(
        NoSuchTermException.class,
        () -> as("replacementSteward", () -> manager.getTerm(LAKE, term.name())));
    assertEquals(term.id(), as("salesAuthor", () -> manager.getTerm(LAKE, term.name())).id());
  }

  @TestTemplate
  void testReusedParentNameConflictsWithinOneAuthorizationRequest() throws Exception {
    DomainEntity first =
        store.get(
            NameIdentifierUtil.ofDomain(LAKE, "Retail"),
            Entity.EntityType.DOMAIN,
            DomainEntity.class);
    GlossaryDomainFixtures.insertDomain(
        LAKE, "Payroll", Domain.Status.PUBLISHED, "Finance", AUDIT_INFO);
    as(
        "viewer",
        () -> {
          GlossaryAccess access = GlossaryAccess.forRequest(LAKE, true);
          assertTrue(access.canUseDomain(first));
          env.internalDomainDispatcher()
              .alterDomain(LAKE, "Sales", DomainChange.rename("Commerce"));
          env.internalDomainDispatcher().alterDomain(LAKE, "Finance", DomainChange.rename("Sales"));
          DomainEntity second =
              store.get(
                  NameIdentifierUtil.ofDomain(LAKE, "Payroll"),
                  Entity.EntityType.DOMAIN,
                  DomainEntity.class);
          assertThrows(OptimisticLockException.class, () -> access.canUseDomain(second));
          assertFalse(GlossaryAccess.forRequest(LAKE, true).canUseDomain(second));
          return null;
        });
  }

  @TestTemplate
  void testDenyAcrossDomainsAndMetalake() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    domainRole("retailDenyView", "Retail", Privileges.ViewDefinition.deny());
    domainRole("financeDenyManage", "Finance", Privileges.ManageDefinitions.deny());
    metalakeRole("lakeDenyView", Privileges.ViewDefinition.deny());
    user("steward", "salesManage", "financeDenyManage", "retailDenyView");
    user("globalManager", "manage", "retailDenyView");
    user("blocked", "salesManage", "lakeDenyView");
    create("Parent term", "Sales");
    create("Hidden child", "Retail");
    legacyTerm("Shared", "Sales", "Finance");
    as(
        "steward",
        () -> {
          assertArrayEquals(new String[0], manager.getTerm(LAKE, "Shared").domains());
          assertThrows(ForbiddenException.class, () -> manager.dropTerm(LAKE, "Shared"));
          assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "Hidden child"));
          assertEquals(List.of("Parent term", "Shared"), names(manager.listTerms(LAKE)));
          return null;
        });
    assertThrows(
        NoSuchTermException.class,
        () -> as("globalManager", () -> manager.getTerm(LAKE, "Hidden child")));
    assertTrue(as("blocked", () -> manager.listTerms(LAKE)).isEmpty());
  }

  @TestTemplate
  void testHistoryAndApprovalFollowCurrentDomainIdentity() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    domainRole("financeManage", "Finance", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage", "useSales");
    user("financeSteward", "financeManage", "useFinance");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity live = create("Regional", "Retail");
    GlossaryTermEntity candidate =
        as(
            "salesSteward",
            () -> gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("amended")));
    long version = candidate.publication().revisionId();
    assertThrows(
        ForbiddenException.class,
        () -> as("financeSteward", () -> gated.publishCandidate(LAKE, live.id(), version)));

    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
    assertThrows(
        NoSuchTermException.class,
        () -> as("salesSteward", () -> gated.getTermRevision(LAKE, live.id(), 1)));
    assertThrows(
        ForbiddenException.class,
        () -> as("salesSteward", () -> gated.rejectCandidate(LAKE, live.id(), version)));
    as("financeSteward", () -> gated.publishCandidate(LAKE, live.id(), version));
    assertEquals(
        "amended", as("financeSteward", () -> manager.getTerm(LAKE, live.name())).definition());

    GlossaryTermEntity pending =
        as(
            "financeSteward",
            () ->
                gated.createTerm(LAKE, TermSpec.builder("Pending").withDomains("Finance").build()));
    env.internalDomainDispatcher().alterDomain(LAKE, "Finance", DomainChange.rename("Treasury"));
    GlossaryDomainFixtures.insertDomain(LAKE, "Finance", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    domainRole("replacementManage", "Finance", Privileges.ManageDefinitions.allow());
    user("replacementSteward", "replacementManage");
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "replacementSteward",
                () ->
                    gated.publishCandidate(
                        LAKE, pending.id(), pending.publication().revisionId())));
    assertThrows(
        NoSuchTermException.class,
        () -> as("replacementSteward", () -> gated.listTermRevisions(LAKE, pending.id())));
  }

  /** T7.1. */
  @TestTemplate
  void testCreateWithVisibleDomains() throws Exception {
    as(
        "writer",
        () -> manager.createTerm(LAKE, TermSpec.builder("Churn").withDomains("Retail").build()));
    GlossaryTermEntity term = as("lakeOwner", () -> manager.getTerm(LAKE, "Churn"));
    assertArrayEquals(new String[] {"Retail"}, term.domains());
    assertEquals(1, term.version());
  }

  @TestTemplate
  void testListPreloadsMemberDomainsInBatch() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    create("Needle", "Sales");
    create("Other", "Finance");
    as("viewer", () -> views.listTermNames(LAKE, null, null, null));
    List<String> singleLookups = new ArrayList<>();
    List<List<String>> batchLookups = new ArrayList<>();
    try (MockedStatic<SqlSessions> ignored =
        observeMapper(
            DomainMetaMapper.class,
            call -> {
              if (call.getMethod().getName().equals("selectDomainMetaByMetalakeAndName")) {
                singleLookups.add(call.getArgument(1));
              } else if (call.getMethod()
                  .getName()
                  .equals("listDomainPOsByMetalakeAndDomainNames")) {
                batchLookups.add(List.copyOf(call.getArgument(1)));
              }
            })) {
      assertArrayEquals(
          new String[] {"Needle"},
          as("viewer", () -> views.listTermNames(LAKE, null, "EEd", null)));
      assertEquals(List.of(), singleLookups);
      assertEquals(List.of(List.of("Sales")), batchLookups);
      TermDTO[] details = as("viewer", () -> views.listTerms(LAKE, null, "EEd", null));
      assertEquals(1, details.length);
      assertArrayEquals(new String[] {"Sales"}, details[0].getDomains());
      assertEquals(List.of(), singleLookups);
      assertEquals(List.of(List.of("Sales"), List.of("Sales")), batchLookups);
    }
  }

  @TestTemplate
  void testExactLookupIntersectsBrowseFilters() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    as(
        "lakeOwner",
        () -> {
          manager.createTerm(
              LAKE,
              TermSpec.builder("Active Customer")
                  .withSynonyms("active user")
                  .withDomains("Retail")
                  .build());
          manager.createTerm(
              LAKE,
              TermSpec.builder("Retired Customer")
                  .withSynonyms("active user")
                  .withStatus(GlossaryTerm.Status.DEPRECATED)
                  .build());
          manager.createTerm(
              LAKE,
              TermSpec.builder("Private")
                  .withStatus(GlossaryTerm.Status.DRAFT)
                  .withSynonyms("active user")
                  .build());
          manager.createTerm(
              LAKE,
              TermSpec.builder("Hidden domain")
                  .withSynonyms("active user")
                  .withDomains("HiddenSub")
                  .build());
          return null;
        });
    List<String> words = List.of("  ACTIVE   user ", "Active Customer");
    as(
        "viewer",
        () -> {
          TermDTO[] scoped =
              views.listTerms(LAKE, "Sales", "CuSt", GlossaryTerm.Status.APPROVED, words, true);
          assertEquals(1, scoped.length);
          TermDTO term = scoped[0];
          assertEquals("Active Customer", term.getName());
          assertEquals(words, term.getMatchedBy().stream().map(TermMatchDTO::getWord).toList());
          assertEquals(
              List.of(TermMatch.Field.SYNONYM, TermMatch.Field.NAME),
              term.getMatchedBy().stream().map(TermMatchDTO::getField).toList());
          assertArrayEquals(new String[] {"Retail"}, term.getDomains());
          GlossaryTermViews restricted =
              new GlossaryTermViews(
                  manager.withTermVisibility(t -> Arrays.asList(t.domains()).contains("Retail")));
          assertArrayEquals(
              new String[] {"Active Customer"},
              restricted.listTermNames(LAKE, null, null, null, words));
          assertEquals(List.of(), term.getBindings());
          assertEquals(Boolean.FALSE, term.getBindingsTruncated());
          assertArrayEquals(
              new String[] {"Active Customer", "Retired Customer", "Hidden domain"},
              views.listTermNames(LAKE, null, null, null, words));
          assertEquals(
              0,
              views.listTerms(
                      LAKE,
                      null,
                      null,
                      GlossaryTerm.Status.APPROVED,
                      List.of("Retired Customer", "customers"),
                      false)
                  .length);
          TermDTO detail =
              views
                  .listTerms(
                      LAKE, null, null, null, Collections.nCopies(20, "Active Customer"), false)[0];
          assertNull(detail.getBindings());
          assertNull(detail.getBindingsTruncated());
          assertNull(views.listTerms(LAKE, null, "Active", null)[0].getMatchedBy());
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  views.listTermNames(
                      LAKE, null, null, null, Collections.nCopies(21, "Active Customer")));
          assertThrows(
              IllegalArgumentException.class,
              () -> views.listTerms(LAKE, null, null, null, List.of("\u00a0"), false));
          return null;
        });
    assertArrayEquals(
        new String[] {"Retail"},
        as("lakeOwner", () -> manager.getTerm(LAKE, "Active Customer")).domains());
  }

  @TestTemplate
  void testLiteralFragmentsAndSelectiveHydration() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    GlossaryTermEntity needle = create("Discount%_!\\fee");
    create("Discount");
    for (int i = 0; i < 12; i++) create("Other" + i);
    as(
        "lakeOwner",
        () ->
            manager.createTerm(
                LAKE, TermSpec.builder("Draft%").withStatus(GlossaryTerm.Status.DRAFT).build()));
    List<Long> loaded = new ArrayList<>();
    try (MockedStatic<SqlSessions> ignored =
        observeMapper(
            GlossaryTermMetaMapper.class,
            call -> {
              if (call.getMethod().getName().equals("selectTermSnapshotsByIds"))
                loaded.addAll(call.<List<Long>>getArgument(2));
              assertFalse(call.getMethod().getName().equals("snapshot"));
            })) {
      as(
          "viewer",
          () -> {
            String[] all = views.listTermNames(LAKE, null, null, null);
            assertEquals(14, all.length);
            assertFalse(Arrays.asList(all).contains("Draft%"));
            for (String literal : List.of("%", "_", "!", "\\")) {
              assertArrayEquals(
                  new String[] {"Discount%_!\\fee"},
                  views.listTermNames(LAKE, null, literal, GlossaryTerm.Status.APPROVED));
            }
            assertEquals(List.of(), loaded);
            assertEquals(
                "Discount%_!\\fee",
                views.listTerms(LAKE, null, "%", GlossaryTerm.Status.APPROVED)[0].getName());
            assertEquals(List.of(needle.id()), loaded);
            return null;
          });
    }
  }

  @TestTemplate
  void testUnicodeNameFragmentsPreserveLiteralSpacing() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    String name = "CAFÉ  İstanbul";
    create(name);
    create("Cafe İstanbul");
    as(
        "viewer",
        () -> {
          assertArrayEquals(new String[] {name}, views.listTermNames(LAKE, null, "fé", null));
          assertArrayEquals(
              new String[] {name},
              Arrays.stream(views.listTerms(LAKE, null, "é  i\u0307", null, List.of(name), false))
                  .map(TermDTO::getName)
                  .toArray(String[]::new));
          assertEquals(0, views.listTermNames(LAKE, null, "é i\u0307", null).length);
          assertEquals(0, views.listTermNames(LAKE, null, "E  İ", null).length);
          return null;
        });
  }

  @TestTemplate
  void testUnicodeNameFragmentsMatchMedialAndFinalSigma() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    create("ΑΣΤ");
    create("ΦΩΣ");
    create("ΑΤΤ");
    as(
        "viewer",
        () -> {
          for (String fragment : List.of("ΑΣ", "ασ", "ας")) {
            assertArrayEquals(
                new String[] {"ΑΣΤ"}, views.listTermNames(LAKE, null, fragment, null));
          }
          assertArrayEquals(
              new String[] {"ΦΩΣ"},
              Arrays.stream(views.listTerms(LAKE, null, "ωσ", null, List.of("ΦΩΣ"), false))
                  .map(TermDTO::getName)
                  .toArray(String[]::new));
          return null;
        });
  }

  @TestTemplate
  @Tag("gravitino-docker-test")
  void testMySQLSigmaLookupWithShiftJisConnection() throws Exception {
    assumeTrue("mysql".equals(backendType));
    GlossaryTermEntity expected = create("ΦΩΣ");
    create("ΦΩ?");
    long lakeId = GlossaryManager.resolveMetalakeId(LAKE);
    Config config = env.config();
    Properties properties = new Properties();
    properties.setProperty("user", config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER));
    properties.setProperty("password", config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD));
    properties.setProperty("connectionCollation", "sjis_bin");
    try (Connection connection =
            DriverManager.getConnection(
                config.get(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL), properties);
        SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(connection);
        Statement statement = connection.createStatement();
        ResultSet charset = statement.executeQuery("SELECT @@character_set_client")) {
      assertTrue(charset.next());
      assertEquals("sjis", charset.getString(1));
      List<GlossaryTermPO> matches =
          session
              .getMapper(GlossaryTermMetaMapper.class)
              .listLookupCandidates(lakeId, null, "%ωσ%", null, List.of(), null, null);
      assertEquals(
          List.of(expected.id()), matches.stream().map(GlossaryTermPO::getTermId).toList());
    }
  }

  @TestTemplate
  void testLookupRelationProjectionExhaustsSharedBudgetWithoutBindings() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    as(
        "lakeOwner",
        () -> {
          for (int i = 0; i < 101; i++) {
            manager.createTerm(LAKE, TermSpec.builder("Term" + i).withSynonyms("shared").build());
          }
          return null;
        });
    // 101 roots with 5,050 symmetric edges project 10,100 relation endpoints.
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        Statement insert = session.getConnection().createStatement()) {
      assertEquals(
          5050,
          insert.executeUpdate(
              "INSERT INTO glossary_term_rel "
                  + "(metalake_id, from_term_id, to_term_id, rel_type, deleted_at) "
                  + "SELECT a.metalake_id, a.term_id, b.term_id, 'RELATED', 0 FROM glossary_term_meta a "
                  + "JOIN glossary_term_meta b ON a.metalake_id=b.metalake_id AND a.term_id < b.term_id "
                  + "WHERE a.deleted_at=0 AND b.deleted_at=0"));
      session.commit(true);
    }
    assertEquals(
        101,
        as("viewer", () -> views.listTermNames(LAKE, null, null, null, List.of("shared"))).length);
    LookupTooBroadException error =
        assertThrows(
            LookupTooBroadException.class,
            () ->
                as(
                    "viewer",
                    () -> views.listTerms(LAKE, null, null, null, List.of("shared"), false)));
    assertEquals(
        "Glossary lookup is too broad. Omit embedded bindings or narrow the query.",
        error.getMessage());
  }

  @TestTemplate
  void testStatusFilterSkipsOwnershipChecksForExcludedDrafts() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    GlossaryTerm.Status approved = GlossaryTerm.Status.APPROVED;
    as("writer", () -> views.createTerm(LAKE, TermSpec.builder("Root").build()));
    as(
        "writer",
        () ->
            views.createTerm(
                LAKE,
                TermSpec.builder("Draft")
                    .withStatus(GlossaryTerm.Status.DRAFT)
                    .withBroader("Root")
                    .build()));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    as(
        "writer",
        () -> {
          assertArrayEquals(new String[] {"Root"}, views.listTermNames(LAKE, null, null, approved));
          assertEquals("Root", views.listTerms(LAKE, null, null, approved)[0].getName());
          assertArrayEquals(
              new String[0],
              views.listTerms(LAKE, null, null, approved, List.of("Root"), false)[0].getNarrower());
          assertThrows(NoSuchTermException.class, () -> views.getTerm(LAKE, "Draft", approved));
          assertEquals(0, views.getTerm(LAKE, "Root", approved).getNarrower().length);
          assertEquals(
              0,
              views.getTermHierarchy(LAKE, "Root", GlossaryManager.Direction.NARROWER, approved)
                  .length);
          return null;
        });
    Mockito.verify(observed, Mockito.never())
        .isGlossaryTermOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.anyLong(), Mockito.any());
    assertArrayEquals(
        new String[] {"Draft"},
        as("lakeOwner", () -> views.listTerms(LAKE, null, null, null, List.of("Root"), false))[0]
            .getNarrower());
    assertArrayEquals(
        new String[0],
        as("viewer", () -> views.listTerms(LAKE, null, null, null, List.of("Root"), false))[0]
            .getNarrower());
    assertEquals("Draft", as("writer", () -> views.getTerm(LAKE, "Draft", null)).getName());
    Mockito.verify(observed)
        .isGlossaryTermOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.anyLong(), Mockito.any());
  }

  @TestTemplate
  void testDetailedListReusesVisibleRelationEndpoints() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    GlossaryTermEntity parent = create("Parent");
    as(
        "lakeOwner",
        () -> views.createTerm(LAKE, TermSpec.builder("Child").withBroader("Parent").build()));
    long childId = as("lakeOwner", () -> manager.getTerm(LAKE, "Child")).id();
    List<Long> loaded = new ArrayList<>();
    try (MockedStatic<SqlSessions> ignored =
        observeMapper(
            GlossaryTermMetaMapper.class,
            call -> {
              if (call.getMethod().getName().equals("selectTermSnapshotsByIds")) {
                loaded.addAll(call.<List<Long>>getArgument(2));
              }
            })) {
      TermDTO[] all = as("lakeOwner", () -> views.listTerms(LAKE, null, null, null));
      TermDTO child =
          Arrays.stream(all).filter(t -> t.getName().equals("Child")).findFirst().orElseThrow();
      assertArrayEquals(new String[] {"Parent"}, child.getBroader());
      assertEquals(List.of(parent.id(), childId), loaded);
      loaded.clear();
      TermDTO[] onlyChild = as("lakeOwner", () -> views.listTerms(LAKE, null, "Child", null));
      assertArrayEquals(new String[] {"Parent"}, onlyChild[0].getBroader());
      assertEquals(List.of(childId, parent.id()), loaded);
    }
  }

  @TestTemplate
  void testProjectionFailureRollsBackCreate() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    RuntimeException failure = new IllegalStateException("Owner projection failed");
    try (MockedStatic<SqlSessions> ignored =
        observeMapper(
            OwnerMetaMapper.class,
            call -> {
              if (call.getMethod()
                  .getName()
                  .equals("batchSelectUserOwnerMetaByMetadataObjectIdAndType")) {
                throw failure;
              }
            })) {
      assertEquals(
          failure,
          as(
              "writer",
              () ->
                  assertThrows(
                      IllegalStateException.class,
                      () ->
                          views.createTerm(
                              LAKE, TermSpec.builder("Retry").withDomains("Sales").build()))));
    }
    as(
        "lakeOwner",
        () -> assertThrows(NoSuchTermException.class, () -> views.getTerm(LAKE, "Retry", null)));
    assertTrue(as("lakeOwner", () -> manager.listTerms(LAKE, "Sales")).isEmpty());
    assertEquals(
        1L,
        as("writer", () -> views.createTerm(LAKE, TermSpec.builder("Retry").build())).getVersion());
  }

  @TestTemplate
  void testTermResponseSnapshot() throws Exception {
    GlossaryTermViews views = new GlossaryTermViews(manager);
    GlossaryTerm.Status approved = GlossaryTerm.Status.APPROVED;
    GlossaryTermEntity leaf = create("Leaf", "Sales");
    as("lakeOwner", () -> transfer(leaf, "writer"));
    as(
        "lakeOwner",
        () -> {
          views.createTerm(LAKE, TermSpec.builder("Root").build());
          views.createTerm(
              LAKE, TermSpec.builder("Peer").withStatus(GlossaryTerm.Status.DEPRECATED).build());
          views.createTerm(
              LAKE,
              TermSpec.builder("Middle")
                  .withStatus(GlossaryTerm.Status.DRAFT)
                  .withBroader("Root")
                  .build());
          TermDTO result =
              views.alterTerm(
                  LAKE,
                  "Leaf",
                  leaf.revisionToken(),
                  new TermChange[] {
                    TermChange.addBroader("Middle"), TermChange.addRelated("Peer")
                  });
          assertArrayEquals(new String[] {"Middle"}, result.getBroader());
          assertEquals("writer", result.getOwner().name());
          assertThrows(
              TermVersionConflictException.class,
              () ->
                  views.alterTerm(
                      LAKE,
                      "Leaf",
                      leaf.revisionToken(),
                      new TermChange[] {TermChange.rename("Gone")}));
          assertEquals(
              2,
              views.getTermHierarchy(LAKE, "Root", GlossaryManager.Direction.NARROWER, null)
                  .length);
          assertEquals(
              0,
              views.getTermHierarchy(LAKE, "Root", GlossaryManager.Direction.NARROWER, approved)
                  .length);
          assertThrows(NoSuchTermException.class, () -> views.getTerm(LAKE, "Middle", approved));
          assertThrows(
              NoSuchTermException.class,
              () ->
                  views.getTermHierarchy(
                      LAKE, "Middle", GlossaryManager.Direction.BROADER, approved));
          assertEquals(0, views.getTerm(LAKE, "Leaf", approved).getBroader().length);
          assertArrayEquals(new String[] {"Peer"}, result.getRelated());
          assertEquals(0, views.getTerm(LAKE, "Leaf", approved).getRelated().length);
          assertEquals(0, views.getTerm(LAKE, "Root", approved).getNarrower().length);
          assertFalse(
              Arrays.asList(views.listTermNames(LAKE, null, null, approved)).contains("Middle"));
          return null;
        });
    as(
        "writer",
        () -> {
          String[] visible = {"Sales"};
          assertArrayEquals(
              visible,
              views
                  .createTerm(
                      LAKE,
                      TermSpec.builder("Child").withDomains("Sales").withBroader("Leaf").build())
                  .getDomains());
          assertArrayEquals(visible, views.getTerm(LAKE, "Leaf", null).getDomains());
          assertArrayEquals(visible, views.listTerms(LAKE, "Sales", "eAF", null)[0].getDomains());
          assertArrayEquals(
              visible,
              views.getTermHierarchy(LAKE, "Child", GlossaryManager.Direction.BROADER, null)[0]
                  .getDomains());
          assertArrayEquals(
              visible,
              views
                  .alterTerm(
                      LAKE, "Leaf", null, new TermChange[] {TermChange.updateDefinition("changed")})
                  .getDomains());
          return null;
        });
    assertArrayEquals(
        new String[] {"Sales"},
        as("lakeOwner", () -> views.getTerm(LAKE, "Leaf", null)).getDomains());

    GlossaryTermViews unauthzViews =
        new GlossaryTermViews(new GlossaryManager(ids::incrementAndGet, false));
    TermDTO unowned = unauthzViews.createTerm(LAKE, TermSpec.builder("Unowned").build());
    assertEquals(null, unowned.getOwner());
  }

  @TestTemplate
  void testMembershipRecordsTheAttachingUser() throws Exception {
    GlossaryTermEntity term =
        as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    Instant start = Instant.ofEpochMilli(System.currentTimeMillis());
    GlossaryTermEntity updated =
        as("admin", () -> manager.alterTerm(LAKE, term.name(), TermChange.addDomain("Sales")));
    Instant end = Instant.now();
    assertEquals("writer", updated.auditInfo().creator());
    assertEquals(term.auditInfo().createTime(), updated.auditInfo().createTime());
    assertEquals("admin", updated.auditInfo().lastModifier());

    // Repeating the add as the Term creator must preserve the original attachment.
    as("writer", () -> manager.alterTerm(LAKE, term.name(), TermChange.addDomain("Sales")));
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        PreparedStatement query =
            session
                .getConnection()
                .prepareStatement(
                    "SELECT audit_info FROM domain_member_rel WHERE member_type='GLOSSARY_TERM' AND member_id=? AND deleted_at=0")) {
      query.setLong(1, term.id());
      try (ResultSet rows = query.executeQuery()) {
        assertTrue(rows.next());
        AuditInfo membership =
            JsonUtils.anyFieldMapper().readValue(rows.getString(1), AuditInfo.class);
        assertEquals("admin", membership.creator());
        assertFalse(membership.createTime().isBefore(start));
        assertFalse(membership.createTime().isAfter(end));
        assertFalse(rows.next());
      }
    }
  }

  /** T7.2. */
  @TestTemplate
  void testCreateInHiddenDomainCreatesNothing() throws Exception {
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "writer",
                () ->
                    manager.createTerm(
                        LAKE, TermSpec.builder("Churn").withDomains("Finance").build())));
    assertTrue(as("lakeOwner", () -> manager.listTerms(LAKE)).isEmpty());
    assertThrows(
        NoSuchDomainException.class,
        () ->
            as(
                "lakeOwner",
                () ->
                    manager.createTerm(
                        LAKE, TermSpec.builder("Churn").withDomains("NoSuch").build())));
    assertTrue(as("lakeOwner", () -> manager.listTerms(LAKE)).isEmpty());
  }

  @TestTemplate
  void testAddRemoveBumpsRevisionOnce() throws Exception {
    as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    GlossaryTermEntity added =
        as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Sales")));
    assertEquals(2, added.version());
    assertArrayEquals(new String[] {"Sales"}, added.domains());
    GlossaryTermEntity again =
        as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Sales")));
    assertEquals(added.revisionToken(), again.revisionToken());
    GlossaryTermEntity removed =
        as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.removeDomain("Sales")));
    assertEquals(3, removed.version());
    assertArrayEquals(new String[] {Domain.GENERAL}, removed.domains());
    GlossaryTermEntity noop =
        as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.removeDomain("Sales")));
    assertEquals(3, noop.version());
  }

  /** Review focus: net domain edits within one request. */
  @TestTemplate
  void testNetDomainEditsInOneRequest() throws Exception {
    as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    GlossaryTermEntity first =
        as(
            "writer",
            () ->
                manager.alterTerm(
                    LAKE,
                    "Churn",
                    TermChange.addDomain("Sales"),
                    TermChange.removeDomain("Sales")));
    assertEquals(1, first.version());
    assertArrayEquals(new String[] {Domain.GENERAL}, first.domains());
    as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Sales")));
    GlossaryTermEntity second =
        as(
            "writer",
            () ->
                manager.alterTerm(
                    LAKE,
                    "Churn",
                    TermChange.removeDomain("Sales"),
                    TermChange.addDomain("Sales")));
    assertEquals(2, second.version());
    assertArrayEquals(new String[] {"Sales"}, second.domains());
  }

  /** Review focus: a hidden draft domain looks exactly like a missing one. */
  @TestTemplate
  void testHiddenDraftDomainLooksMissing() throws Exception {
    as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    for (boolean add : List.of(true, false)) {
      NoSuchDomainException draft =
          assertThrows(
              NoSuchDomainException.class,
              () -> as("writer", () -> manager.alterTerm(LAKE, "Churn", change(add, "DraftX"))));
      NoSuchDomainException missing =
          assertThrows(
              NoSuchDomainException.class,
              () -> as("writer", () -> manager.alterTerm(LAKE, "Churn", change(add, "NoSuch"))));
      assertEquals(missing.getMessage(), draft.getMessage().replace("DraftX", "NoSuch"));
    }
    assertThrows(
        ForbiddenException.class,
        () ->
            as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Finance"))));
  }

  @TestTemplate
  void testBatchReportsHiddenAndMissingDomainInTheSameOrder() throws Exception {
    as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    for (String name : List.of("DraftX", "Absent")) {
      for (String other : List.of("NoSuch", "Finance")) {
        NoSuchDomainException createFailure =
            assertThrows(
                NoSuchDomainException.class,
                () ->
                    as(
                        "writer",
                        () ->
                            manager.createTerm(
                                LAKE, TermSpec.builder("Denied").withDomains(name).build())));
        NoSuchDomainException alterFailure =
            assertThrows(
                NoSuchDomainException.class,
                () ->
                    as(
                        "writer",
                        () ->
                            manager.alterTerm(
                                LAKE,
                                "Churn",
                                TermChange.addDomain(other),
                                TermChange.removeDomain(name))));
        assertEquals("Domain " + name + " does not exist", createFailure.getMessage());
        assertEquals(createFailure.getMessage(), alterFailure.getMessage());
      }
    }
    assertEquals(1, as("writer", () -> manager.getTerm(LAKE, "Churn")).version());
    assertThrows(
        NoSuchTermException.class, () -> as("lakeOwner", () -> manager.getTerm(LAKE, "Denied")));
  }

  /** Review focus: a content edit by a caller who cannot see a domain keeps that domain. */
  @TestTemplate
  void testContentEditKeepsHiddenDomains() throws Exception {
    GlossaryTermEntity term =
        as(
            "lakeOwner",
            () ->
                manager.createTerm(LAKE, TermSpec.builder("Churn").withDomains("Finance").build()));
    as("lakeOwner", () -> transfer(term, "writer"));
    as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.updateDefinition("edited")));
    GlossaryTermEntity read = as("admin", () -> manager.getTerm(LAKE, "Churn"));
    assertEquals("edited", read.definition());
    assertArrayEquals(new String[] {"Finance"}, read.domains());
    assertThrows(
        ForbiddenException.class,
        () ->
            as("writer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Finance"))));
    assertEquals(
        read.revisionToken(), as("admin", () -> manager.getTerm(LAKE, "Churn")).revisionToken());
  }

  /** A caller without edit access cannot probe which domains exist. */
  @TestTemplate
  void testViewerCannotProbeDomains() throws Exception {
    as("admin", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    assertThrows(
        ForbiddenException.class,
        () -> as("viewer", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("NoSuch"))));
  }

  /** T7.7: domain rows are locked after the term row, and a failed request changes nothing. */
  @TestTemplate
  void testMixedAlterLocksDomainsLast() throws Exception {
    GlossaryTermEntity parent =
        as("lakeOwner", () -> manager.createTerm(LAKE, TermSpec.builder("Parent").build()));
    GlossaryTermEntity before =
        as("lakeOwner", () -> manager.createTerm(LAKE, TermSpec.builder("Mixed").build()));
    assertThrows(
        NoSuchDomainException.class,
        () ->
            as(
                "lakeOwner",
                () ->
                    manager.alterTerm(
                        LAKE,
                        "Mixed",
                        TermChange.addBroader("Parent"),
                        TermChange.addDomain("NoSuch"),
                        TermChange.updateDefinition("lost"))));
    GlossaryTermEntity unchanged = as("lakeOwner", () -> manager.getTerm(LAKE, "Mixed"));
    assertEquals(before.revisionToken(), unchanged.revisionToken());
    assertEquals(before.definition(), unchanged.definition());
    assertArrayEquals(new String[] {Domain.GENERAL}, unchanged.domains());
    assertTrue(
        as(
                "lakeOwner",
                () ->
                    manager.listRelations(
                        LAKE, "Mixed", GlossaryManager.Direction.BROADER, false, null))
            .isEmpty());

    long sales = domainId("Sales");
    List<Long> locks = new ArrayList<>();
    try (MockedStatic<SqlSessions> observed =
        Mockito.mockStatic(
            SqlSessions.class,
            call -> {
              Object mapper = call.callRealMethod();
              if (call.getMethod().getName().equals("getMapper")) {
                if (call.getArgument(0) == GlossaryTermMetaMapper.class) {
                  return Mockito.mock(
                      GlossaryTermMetaMapper.class,
                      lookup -> {
                        Object row = AdditionalAnswers.delegatesTo(mapper).answer(lookup);
                        if (lookup.getMethod().getName().equals("getForUpdate") && row != null) {
                          locks.add(((GlossaryTermPO) row).getTermId());
                        }
                        return row;
                      });
                }
                if (call.getArgument(0) == GlossaryTermRelMapper.class) {
                  return observeLock(GlossaryTermRelMapper.class, mapper, "lockTerm", 1, locks);
                }
                if (call.getArgument(0) == DomainMetaMapper.class) {
                  return observeLock(
                      DomainMetaMapper.class, mapper, "selectDomainMetaByIdForShare", 0, locks);
                }
              }
              return mapper;
            })) {
      as(
          "lakeOwner",
          () ->
              manager.alterTerm(
                  LAKE,
                  "Mixed",
                  TermChange.addBroader("Parent"),
                  TermChange.addDomain("Sales"),
                  TermChange.updateDefinition("mixed")));
      long general = domainId(Domain.GENERAL);
      assertEquals(
          List.of(parent.id(), before.id(), Math.min(general, sales), Math.max(general, sales)),
          locks.stream().distinct().toList());
      locks.clear();
      GlossaryTermEntity created =
          as(
              "lakeOwner",
              () ->
                  manager.createTerm(
                      LAKE,
                      TermSpec.builder("New")
                          .withRelated("Mixed", "Parent")
                          .withDomains("Sales")
                          .build()));
      // The inserted term row already belongs to this transaction when edge persistence
      // locks the endpoints again. Check the first acquisition of each pre-existing row.
      assertEquals(
          List.of(parent.id(), before.id(), sales),
          locks.stream().filter(id -> !id.equals(created.id())).distinct().toList());
      locks.clear();
      assertThrows(
          TermAlreadyExistsException.class,
          () ->
              as(
                  "lakeOwner",
                  () ->
                      manager.createTerm(
                          LAKE,
                          TermSpec.builder("Mixed")
                              .withRelated("Parent")
                              .withDomains("Sales")
                              .build())));
      assertEquals(List.of(parent.id(), sales), locks.stream().distinct().toList());
      assertThrows(
          NoSuchDomainException.class,
          () ->
              as(
                  "lakeOwner",
                  () ->
                      manager.createTerm(
                          LAKE, TermSpec.builder("Mixed").withDomains("NoSuch").build())));
    }
    GlossaryTermEntity after = as("lakeOwner", () -> manager.getTerm(LAKE, "Mixed"));
    assertEquals("mixed", after.definition());
    assertEquals(2, after.version());
    assertArrayEquals(new String[] {"Sales"}, after.domains());
  }

  /** T7.3: the domain filter covers the domain and the subdomains the caller can see. */
  @TestTemplate
  void testDomainFilterIncludesVisibleSubdomains() throws Exception {
    create("A", "Sales");
    create("B", "Retail");
    create("C", "HiddenSub");
    create("D", "Finance");
    assertEquals(List.of("A", "B"), names(as("writer", () -> manager.listTerms(LAKE, "Sales"))));
    assertEquals(
        List.of("A", "B", "C"), names(as("lakeOwner", () -> manager.listTerms(LAKE, "Sales"))));
    assertEquals(List.of("B"), names(as("writer", () -> manager.listTerms(LAKE, "Retail"))));
    GlossaryManager filtered = manager.withTermVisibility(term -> !term.name().equals("B"));
    assertEquals(List.of("A"), names(as("writer", () -> filtered.listTerms(LAKE, "Sales"))));
  }

  /** T7.8: hidden domains never appear in returned terms, and reads change nothing. */
  @TestTemplate
  void testHiddenDomainsAreFilteredFromResults() throws Exception {
    GlossaryTermEntity both = legacyTerm("Both", "Sales", "Finance");
    create("FinanceOnly", "Finance");
    as("lakeOwner", () -> manager.alterTerm(LAKE, "FinanceOnly", TermChange.addRelated("Both")));
    String[] sales = {"Sales"};
    as(
        "writer",
        () -> {
          assertArrayEquals(sales, manager.getTerm(LAKE, "Both").domains());
          for (GlossaryTermEntity term : manager.listTerms(LAKE)) {
            assertFalse(String.join(",", term.domains()).contains("Finance"), term.name());
          }
          assertArrayEquals(new String[0], manager.getTerm(LAKE, "FinanceOnly").domains());
          for (GlossaryTermEntity term :
              manager.listRelations(
                  LAKE, "FinanceOnly", GlossaryManager.Direction.RELATED, false, null)) {
            assertArrayEquals(sales, term.domains());
          }
          return null;
        });
    as("lakeOwner", () -> transfer(both, "writer"));
    GlossaryTermEntity altered =
        as("writer", () -> manager.alterTerm(LAKE, "Both", TermChange.updateDefinition("new")));
    assertArrayEquals(sales, altered.domains());
    GlossaryTermEntity stored = as("admin", () -> manager.getTerm(LAKE, "Both"));
    assertArrayEquals(new String[] {"Finance", "Sales"}, stored.domains());
    assertEquals(
        as("admin", () -> manager.getTerm(LAKE, "FinanceOnly")).revisionToken(),
        as("lakeOwner", () -> manager.getTerm(LAKE, "FinanceOnly")).revisionToken());
  }

  /** Review focus: membership follows the domain ID across a rename. */
  @TestTemplate
  void testDomainRenameFollowsId() throws Exception {
    GlossaryTermEntity created = create("Churn", "Sales");
    env.internalDomainDispatcher().alterDomain(LAKE, "Sales", DomainChange.rename("Revenue"));
    assertArrayEquals(
        new String[] {"Sales"},
        as("lakeOwner", () -> manager.getTermRevision(LAKE, created.id(), 1)).term().domains());
    assertArrayEquals(
        new String[] {"Revenue"}, as("lakeOwner", () -> manager.getTerm(LAKE, "Churn")).domains());
    assertThrows(
        NoSuchDomainException.class,
        () ->
            as("lakeOwner", () -> manager.alterTerm(LAKE, "Churn", TermChange.addDomain("Sales"))));
  }

  @TestTemplate
  void testHistoryFilterUsesCallerVisiblePublication() throws Exception {
    GlossaryTermEntity live = create("published");
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, lake -> true);
    GlossaryManager filtered =
        gated.withTermVisibility(
            term -> term.publication() == null || term.publication().candidateRevisionId() == null);
    long id = live.id();
    long published = live.publication().revisionId();
    assertEquals(List.of(published), as("viewer", () -> filtered.listTermRevisions(LAKE, id)));

    GlossaryTermEntity draft =
        as(
            "lakeOwner",
            () ->
                gated.alterTerm(
                    LAKE, "published", TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    long candidate = draft.publication().revisionId();
    assertEquals(List.of(published), as("viewer", () -> filtered.listTermRevisions(LAKE, id)));
    TermPublication publication =
        as("viewer", () -> filtered.getTermRevision(LAKE, id, published)).term().publication();
    assertEquals(published, publication.revisionId());
    assertNull(publication.candidateRevisionId());
    assertThrows(
        NoSuchTermException.class,
        () -> as("viewer", () -> filtered.getTermRevision(LAKE, id, candidate)));

    assertEquals(
        candidate,
        as("lakeOwner", () -> gated.getTermRevision(LAKE, id, published))
            .term()
            .publication()
            .candidateRevisionId());
    assertTrue(as("lakeOwner", () -> filtered.listTermRevisions(LAKE, id)).isEmpty());
    assertThrows(
        NoSuchTermException.class,
        () -> as("lakeOwner", () -> filtered.getTermRevision(LAKE, id, published)));
  }

  @TestTemplate
  void testNamedHistoryVisibility() throws Exception {
    GlossaryManager gated = approvalManager();
    GlossaryTermViews history = new GlossaryTermViews(gated);
    String missingListMessage =
        assertThrows(
                NoSuchTermException.class,
                () -> as("viewer", () -> history.listTermRevisions(LAKE, "Private", null, 1)))
            .getMessage();
    String missingVersionMessage =
        assertThrows(
                NoSuchTermException.class,
                () -> as("viewer", () -> history.getTermRevision(LAKE, "Private", 1)))
            .getMessage();
    GlossaryTermEntity draft =
        as(
            "writer",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("Private").withStatus(GlossaryTerm.Status.DRAFT).build()));
    assertEquals(
        draft.id().longValue(),
        as("writer", () -> history.getTermRevision(LAKE, "Private", 1))
            .getPublication()
            .getTermId());
    assertEquals(
        missingListMessage,
        assertThrows(
                NoSuchTermException.class,
                () -> as("viewer", () -> history.listTermRevisions(LAKE, "Private", null, 1)))
            .getMessage());
    assertEquals(
        missingVersionMessage,
        assertThrows(
                NoSuchTermException.class,
                () -> as("viewer", () -> history.getTermRevision(LAKE, "Private", 1)))
            .getMessage());
    create("Published");
    as(
        "lakeOwner",
        () -> gated.alterTerm(LAKE, "Published", TermChange.updateDefinition("proposal")));
    assertArrayEquals(
        new long[] {1}, as("viewer", () -> history.listTermRevisions(LAKE, "Published", null, 1)));
    assertArrayEquals(
        new long[] {2}, as("admin", () -> history.listTermRevisions(LAKE, "Published", null, 1)));
    assertArrayEquals(
        new long[] {1}, as("admin", () -> history.listTermRevisions(LAKE, "Published", 2L, 1)));
    assertThrows(
        NoSuchTermException.class,
        () -> as("viewer", () -> history.getTermRevision(LAKE, "Published", 2)));
    assertNull(
        as("viewer", () -> history.getTermRevision(LAKE, "Published", 1))
            .getPublication()
            .getCandidateRevisionId());
  }

  @TestTemplate
  void testHistoryVisibilityOfRetiredEndpointWithSavedName() throws Exception {
    create("Parent");
    as(
        "lakeOwner",
        () -> manager.createTerm(LAKE, TermSpec.builder("Child").withBroader("Parent").build()));
    GlossaryTermViews authorized = new GlossaryTermViews(manager);
    GlossaryManager unrestricted = new GlossaryManager(ids::incrementAndGet, false);
    GlossaryTermViews history = new GlossaryTermViews(unrestricted);
    GlossaryTermViews filtered = new GlossaryTermViews(unrestricted.withTermVisibility(t -> true));
    as("lakeOwner", () -> manager.alterTerm(LAKE, "Parent", TermChange.rename("Renamed")));
    assertArrayEquals(
        new String[] {"Parent"},
        as("viewer", () -> authorized.getTermRevision(LAKE, "Child", 1)).getBroader());
    assertArrayEquals(
        new String[] {"Parent"}, filtered.getTermRevision(LAKE, "Child", 1).getBroader());

    assertTrue(as("lakeOwner", () -> manager.dropTerm(LAKE, "Renamed")));
    create("Parent");
    assertArrayEquals(
        new String[] {"Parent"}, history.getTermRevision(LAKE, "Child", 1).getBroader());
    assertArrayEquals(
        new String[0],
        as("viewer", () -> authorized.getTermRevision(LAKE, "Child", 1)).getBroader());
    assertArrayEquals(new String[0], filtered.getTermRevision(LAKE, "Child", 1).getBroader());
  }

  @TestTemplate
  void testViewerCannotSubmitPrivateDraftOrDistinguishVersionNumbers() throws Exception {
    GlossaryTermEntity live = create("published");
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, lake -> true);
    GlossaryTermEntity draft =
        as(
            "lakeOwner",
            () ->
                gated.alterTerm(
                    LAKE, "published", TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    assertEquals(
        List.of(1L), as("viewer", () -> gated.listTermRevisions(LAKE, live.id(), null, 1)));
    assertEquals(
        List.of(draft.publication().revisionId()),
        as("lakeOwner", () -> gated.listTermRevisions(LAKE, live.id(), null, 1)));
    assertEquals(
        List.of(1L),
        as(
            "lakeOwner",
            () -> gated.listTermRevisions(LAKE, live.id(), draft.publication().revisionId(), 1)));
    for (long version : List.of(1L, draft.publication().revisionId(), 3L)) {
      assertThrows(
          NoSuchTermException.class,
          () -> as("viewer", () -> gated.submitDraft(LAKE, live.id(), version)));
    }
    assertEquals(
        TermPublication.State.DRAFT,
        as(
                "lakeOwner",
                () -> gated.getTermRevision(LAKE, live.id(), draft.publication().revisionId()))
            .term()
            .publication()
            .state());
  }

  @TestTemplate
  void testRecreatedUserCannotInheritCandidate() throws Exception {
    TermPublicationPolicy policy =
        new TermPublicationPolicy() {
          public boolean requiresApproval(String lake) {
            return true;
          }

          public boolean canPublishOrRejectCandidate(String lake, long id, long version) {
            return true;
          }
        };
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, policy);
    GlossaryTermEntity candidate =
        as("writer", () -> gated.createTerm(LAKE, TermSpec.builder("candidate").build()));
    backend.delete(NameIdentifierUtil.ofUser(LAKE, "writer"), Entity.EntityType.USER, false);
    user("writer", "create", "useSales");
    assertThrows(
        NoSuchTermException.class,
        () -> as("writer", () -> gated.getTermRevision(LAKE, candidate.id(), 1)));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () ->
                    gated.alterTerm(
                        LAKE, "candidate", TermChange.updateDefinition("replacement"))));
    assertThrows(
        NoSuchUserException.class,
        () -> as("lakeOwner", () -> gated.publishCandidate(LAKE, candidate.id(), 1)));
    assertThrows(
        NoSuchTermException.class, () -> as("lakeOwner", () -> manager.getTerm(LAKE, "candidate")));
    as("lakeOwner", () -> gated.rejectCandidate(LAKE, candidate.id(), 1));
  }

  @TestTemplate
  void testCandidatePublicationHandlesRenamedAndDeletedDomains() throws Exception {
    TermPublicationPolicy policy =
        new TermPublicationPolicy() {
          @Override
          public boolean requiresApproval(String lake) {
            return true;
          }

          @Override
          public boolean canPublishOrRejectCandidate(String lake, long id, long version) {
            return true;
          }
        };
    List<String[]> observedAfterDomains = new ArrayList<>();
    GlossaryManager gated =
        new GlossaryManager(
            ids::incrementAndGet,
            true,
            (before, after, persist) -> {
              if (after != null) {
                observedAfterDomains.add(after.domains());
              }
              persist.run();
            },
            term -> true,
            GlossaryManager.MAX_HIERARCHY_DEPTH,
            policy);

    GlossaryTermEntity renamedCandidate =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE, TermSpec.builder("RenamedDomTerm").withDomains("Sales").build()));
    GlossaryTermEntity toRemove =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("removeDomain")
                        .withDomains("Sales")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    env.internalDomainDispatcher().alterDomain(LAKE, "Sales", DomainChange.rename("Revenue"));
    GlossaryManager salesOnly =
        gated.withTermVisibility(term -> Arrays.asList(term.domains()).contains("Sales"));
    assertThrows(
        NoSuchTermException.class,
        () -> as("lakeOwner", () -> salesOnly.publishCandidate(LAKE, renamedCandidate.id(), 1)));
    assertTrue(observedAfterDomains.isEmpty());
    as("lakeOwner", () -> gated.publishCandidate(LAKE, renamedCandidate.id(), 1));
    assertEquals(1, observedAfterDomains.size());
    assertArrayEquals(new String[] {"Revenue"}, observedAfterDomains.get(0));
    assertArrayEquals(
        new String[] {"Revenue"},
        as("lakeOwner", () -> manager.getTerm(LAKE, "RenamedDomTerm")).domains());

    GlossaryDomainFixtures.insertDomain(LAKE, "Sales", Domain.Status.PUBLISHED, null, AUDIT_INFO);
    GlossaryTermEntity removed =
        as(
            "lakeOwner",
            () -> gated.alterTerm(LAKE, "removeDomain", TermChange.removeDomain("Sales")));
    assertArrayEquals(new String[] {Domain.GENERAL}, removed.domains());
    as(
        "lakeOwner",
        () -> gated.publishCandidate(LAKE, toRemove.id(), removed.publication().revisionId()));
    assertArrayEquals(
        new String[] {Domain.GENERAL},
        as("lakeOwner", () -> manager.getTerm(LAKE, "removeDomain")).domains());
    GlossaryTermEntity deletedDomainCandidate =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE, TermSpec.builder("DeletedDomTerm").withDomains("Finance").build()));
    GlossaryTermEntity deletedDomainDraft =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("DeletedDomDraft")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .withDomains("Finance")
                        .build()));
    env.internalDomainDispatcher().unpublishDomain(LAKE, "Finance");
    env.internalDomainDispatcher().deleteDomain(LAKE, "Finance");
    assertThrows(
        NoSuchDomainException.class,
        () -> as("lakeOwner", () -> gated.publishCandidate(LAKE, deletedDomainCandidate.id(), 1)));
    assertThrows(
        NoSuchDomainException.class,
        () ->
            as(
                "lakeOwner",
                () ->
                    gated.alterTerm(LAKE, "DeletedDomDraft", TermChange.updateDefinition("new"))));
    GlossaryTermEntity cleaned =
        as(
            "lakeOwner",
            () ->
                gated.alterTerm(
                    LAKE,
                    "DeletedDomDraft",
                    TermChange.removeDomain("Finance"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    assertArrayEquals(new String[] {Domain.GENERAL}, cleaned.domains());
    as(
        "lakeOwner",
        () -> gated.submitDraft(LAKE, deletedDomainDraft.id(), cleaned.publication().revisionId()));
    as(
        "lakeOwner",
        () ->
            gated.publishCandidate(
                LAKE, deletedDomainDraft.id(), cleaned.publication().revisionId() + 1));
    assertArrayEquals(
        new String[] {Domain.GENERAL},
        as("lakeOwner", () -> manager.getTerm(LAKE, "DeletedDomDraft")).domains());
  }

  @TestTemplate
  void testNonOwnerApproverPublishesHiddenDomainAndHidesRenamedDraftDomain() throws Exception {
    TermPublicationPolicy policy =
        new TermPublicationPolicy() {
          @Override
          public boolean requiresApproval(String lake) {
            return true;
          }

          @Override
          public boolean canPublishOrRejectCandidate(String lake, long id, long version) {
            return true;
          }
        };
    user("reviewer", "manage", "useSales");
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, policy);

    // Content-only edit on a term with an unchanged hidden domain can be published by a
    // non-lakeOwner approver without access to Finance, preserving the Finance membership.
    GlossaryTermEntity term =
        as(
            "admin",
            () ->
                manager.createTerm(
                    LAKE, TermSpec.builder("HiddenDomainTerm").withDomains("Finance").build()));
    GlossaryTermEntity edit =
        as(
            "admin",
            () ->
                gated.alterTerm(LAKE, "HiddenDomainTerm", TermChange.updateDefinition("typo fix")));
    as("reviewer", () -> gated.publishCandidate(LAKE, term.id(), edit.publication().revisionId()));
    GlossaryTermEntity published = as("admin", () -> manager.getTerm(LAKE, "HiddenDomainTerm"));
    assertEquals("typo fix", published.definition());
    assertArrayEquals(new String[] {"Finance"}, published.domains());

    // Publishing a candidate whose added domain was renamed to a hidden DRAFT domain must not
    // disclose the hidden new name.
    GlossaryTermEntity draftDomCand =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE, TermSpec.builder("RenamedDraftDom").withDomains("DraftX").build()));
    env.internalDomainDispatcher().alterDomain(LAKE, "DraftX", DomainChange.rename("SecretDraft"));
    NoSuchDomainException missing =
        assertThrows(
            NoSuchDomainException.class,
            () -> as("reviewer", () -> gated.publishCandidate(LAKE, draftDomCand.id(), 1)));
    assertTrue(missing.getMessage().contains("DraftX"));
    assertFalse(missing.getMessage().contains("SecretDraft"));
  }

  @TestTemplate
  void testOwnershipTransferUpdatesCandidateVisibilityAndSubmission() throws Exception {
    TermPublicationPolicy policy =
        new TermPublicationPolicy() {
          @Override
          public boolean requiresApproval(String lake) {
            return true;
          }

          @Override
          public boolean canPublishOrRejectCandidate(String lake, long id, long version) {
            return true;
          }
        };
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, policy);

    GlossaryTermEntity owned =
        as("writer", () -> manager.createTerm(LAKE, TermSpec.builder("OwnedTerm").build()));
    GlossaryTermEntity draft =
        as(
            "writer",
            () ->
                gated.alterTerm(
                    LAKE,
                    "OwnedTerm",
                    TermChange.updateDefinition("draft edit"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    as("lakeOwner", () -> transfer(owned, "writer2"));

    // Former owner can still read published history with candidateRevisionId masked, but cannot
    // read, continue, or submit the private draft.
    TermPublication formerView =
        as("writer", () -> gated.getTermRevision(LAKE, owned.id(), 1)).term().publication();
    assertNull(formerView.candidateRevisionId());
    assertEquals(List.of(1L), as("writer", () -> gated.listTermRevisions(LAKE, owned.id())));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () -> gated.getTermRevision(LAKE, owned.id(), draft.publication().revisionId())));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () -> gated.submitDraft(LAKE, owned.id(), draft.publication().revisionId())));

    // New owner inherits draft visibility and can submit it for publication.
    assertEquals(
        List.of(draft.publication().revisionId(), 1L),
        as("writer2", () -> gated.listTermRevisions(LAKE, owned.id())));
    TermPublication submitted =
        as("writer2", () -> gated.submitDraft(LAKE, owned.id(), draft.publication().revisionId()));
    assertEquals(TermPublication.State.SUBMITTED, submitted.state());
  }

  @TestTemplate
  void testNoOpCandidateEditUsesSnapshotDomainsAfterRename() throws Exception {
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity candidate =
        as(
            "writer",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("term")
                        .withDomains("Retail")
                        .withDefinition("original")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    long version = candidate.publication().revisionId();
    GlossaryManager filtered =
        gated.withTermVisibility(
            term -> term.publication() == null || Arrays.asList(term.domains()).contains("Retail"));
    env.internalDomainDispatcher().alterDomain(LAKE, "Retail", DomainChange.rename("Stores"));

    GlossaryTermEntity snapshot =
        as("writer", () -> filtered.getTermRevision(LAKE, candidate.id(), version)).term();
    assertArrayEquals(new String[] {"Retail"}, snapshot.domains());
    GlossaryTermEntity unchanged =
        as(
            "writer",
            () ->
                filtered.alterTerm(
                    LAKE,
                    "term",
                    snapshot.revisionToken(),
                    TermChange.updateDefinition("original"),
                    TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    assertEquals(snapshot.revisionToken(), unchanged.revisionToken());
    assertArrayEquals(snapshot.domains(), unchanged.domains());

    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () ->
                    filtered.alterTerm(
                        LAKE,
                        "term",
                        snapshot.revisionToken(),
                        TermChange.updateDefinition("changed"))));
    assertEquals(
        List.of(version), as("writer", () -> gated.listTermRevisions(LAKE, candidate.id())));
  }

  @TestTemplate
  void testNoOpWriteUsesSnapshotDomainNamesAndCurrentDomainIdentity() throws Exception {
    GlossaryTermViews published = new GlossaryTermViews(manager);
    GlossaryTermViews gated =
        new GlossaryTermViews(new GlossaryManager(ids::incrementAndGet, true, lake -> true));
    TermDTO live =
        as(
            "writer",
            () ->
                published.createTerm(LAKE, TermSpec.builder("term").withDomains("Retail").build()));
    TermChange[] propose = {
      TermChange.updateDefinition("proposal"), TermChange.setStatus(GlossaryTerm.Status.DRAFT)
    };
    TermChange[] noChange = {TermChange.updateDefinition(null)};
    TermDTO candidate =
        as("writer", () -> gated.alterTerm(LAKE, "term", live.getRevisionToken(), propose));

    env.internalDomainDispatcher().alterDomain(LAKE, "Retail", DomainChange.rename("Stores"));
    GlossaryDomainFixtures.insertDomain(
        LAKE, "Retail", Domain.Status.PUBLISHED, "Finance", AUDIT_INFO);
    user("financeEditor", "manage", "useFinance");
    for (String editor : List.of("writer", "financeEditor")) {
      String[] expected = editor.equals("writer") ? new String[] {"Retail"} : new String[0];
      assertArrayEquals(
          expected,
          as(editor, () -> published.alterTerm(LAKE, "term", live.getRevisionToken(), noChange))
              .getDomains());
      assertArrayEquals(
          expected,
          as(editor, () -> gated.alterTerm(LAKE, "term", candidate.getRevisionToken(), propose))
              .getDomains());
    }
    GlossaryManager storesOnly =
        manager.withTermVisibility(
            term -> term.publication() == null || Arrays.asList(term.domains()).contains("Stores"));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () -> storesOnly.alterTerm(LAKE, "term", live.getRevisionToken(), noChange)));
    GlossaryManager assignedOnly = manager.withTermVisibility(term -> term.domains().length > 0);
    assertArrayEquals(
        new String[0],
        as(
                "financeEditor",
                () -> assignedOnly.alterTerm(LAKE, "term", live.getRevisionToken(), noChange))
            .domains());
    assertArrayEquals(
        new String[] {"Stores"},
        as("writer", () -> published.getTerm(LAKE, "term", null)).getDomains());
  }

  @TestTemplate
  void testRelationEditRechecksAllReferencedTermsAfterDomainMove() throws Exception {
    configureReferencedTermEditors();
    GlossaryTermEntity before = create("Source");
    create("Stable");
    create("Moving", "Retail");
    as("oldEditor", () -> manager.getTerm(LAKE, "Moving"));
    TermChange[] changes = {TermChange.addRelated("Stable"), TermChange.addRelated("Moving")};
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          NoSuchTermException.class,
          () -> as("oldEditor", () -> manager.alterTerm(LAKE, before.name(), changes)));
    }
    GlossaryTermEntity unchanged = as("lakeOwner", () -> manager.getTerm(LAKE, before.name()));
    assertEquals(before.revisionToken(), unchanged.revisionToken());
    assertEquals(List.of(), relatedNames(before.name()));
    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
    as("newEditor", () -> manager.alterTerm(LAKE, before.name(), changes));
    assertEquals(List.of("Moving", "Stable"), relatedNames(before.name()));
  }

  @TestTemplate
  void testCandidatePublicationRechecksAllReferencedTermsAfterDomainMove() throws Exception {
    configureReferencedTermEditors();
    GlossaryTermEntity before = create("Source");
    create("Stable");
    create("Moving", "Retail");
    GlossaryManager gated = approvalManager();
    var candidate =
        as(
            "oldEditor",
            () ->
                gated.alterTerm(
                    LAKE,
                    before.name(),
                    TermChange.addRelated("Stable"),
                    TermChange.addRelated("Moving")));
    long version = candidate.publication().revisionId();
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          NoSuchTermException.class,
          () -> as("oldEditor", () -> gated.publishCandidate(LAKE, before.id(), version)));
    }
    assertEquals(
        TermPublication.State.SUBMITTED,
        as("lakeOwner", () -> gated.getTermRevision(LAKE, before.id(), version))
            .term()
            .publication()
            .state());
    assertEquals(List.of(), relatedNames(before.name()));
    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
    as("newEditor", () -> gated.publishCandidate(LAKE, before.id(), version));
    assertEquals(List.of("Moving", "Stable"), relatedNames(before.name()));
  }

  private List<String> relatedNames(String name) throws Exception {
    return as(
        "lakeOwner",
        () ->
            names(
                manager.listRelations(LAKE, name, GlossaryManager.Direction.RELATED, false, null)));
  }

  @TestTemplate
  void testDraftRelationEditRechecksReferencedTermAfterDomainMove() throws Exception {
    configureReferencedTermEditors();
    GlossaryTermEntity source = create("Source");
    create("Moving", "Retail");
    var gated = approvalManager();
    var draft =
        as(
            "oldEditor",
            () ->
                gated.alterTerm(
                    LAKE, source.name(), TermChange.setStatus(GlossaryTerm.Status.DRAFT)));
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          NoSuchTermException.class,
          () ->
              as(
                  "oldEditor",
                  () ->
                      gated.alterTerm(
                          LAKE,
                          source.name(),
                          draft.revisionToken(),
                          TermChange.addRelated("Moving"))));
    }
    assertEquals(
        draft.publication().revisionId(),
        as("lakeOwner", () -> gated.listTermRevisions(LAKE, source.id())).get(0));
    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
    var edited =
        as(
            "newEditor",
            () ->
                gated.alterTerm(
                    LAKE, source.name(), draft.revisionToken(), TermChange.addRelated("Moving")));
    assertTrue(edited.publication().revisionId() > draft.publication().revisionId());
  }

  private void configureReferencedTermEditors() throws Exception {
    domainRole("editSource", Domain.GENERAL, Privileges.ManageDefinitions.allow());
    domainRole("viewSales", "Sales", Privileges.ViewDefinition.allow());
    domainRole("viewFinance", "Finance", Privileges.ViewDefinition.allow());
    user("oldEditor", "editSource", "viewSales", "useSales");
    user("newEditor", "editSource", "viewFinance", "useFinance");
  }

  @TestTemplate
  void testEditRechecksInheritedGrantWhenTheMemberDomainMoves() throws Exception {
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("salesAuthor", "salesCreate", "useSales");
    GlossaryTermEntity term =
        as(
            "salesAuthor",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("Regional")
                        .withDomains("Retail")
                        .withDefinition("original")
                        .build()));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    // Move the member domain after the initial edit check resolves its parent, before its row lock.
    Mockito.doAnswer(
            call -> {
              env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
              return AdditionalAnswers.delegatesTo(authorizer).answer(call);
            })
        .when(observed)
        .isGlossaryTermOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.eq(term.id()), Mockito.any());
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "salesAuthor",
                () ->
                    manager.alterTerm(LAKE, term.name(), TermChange.updateDefinition("changed"))));
    assertEquals(
        "original", as("lakeOwner", () -> manager.getTerm(LAKE, term.name())).definition());
  }

  @TestTemplate
  void testCreateRechecksExplicitStatusWhenSelectedDomainMoves() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    domainRole("financeCreate", "Finance", Privileges.CreateDefinition.allow());
    user("steward", "salesManage", "financeCreate", "useSales", "useFinance");
    create("Parent", "Retail");
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          ForbiddenException.class,
          () ->
              as(
                  "steward",
                  () ->
                      manager.createTerm(
                          LAKE,
                          TermSpec.builder("Child")
                              .withDomains("Retail")
                              .withBroader("Parent")
                              .withStatus(GlossaryTerm.Status.APPROVED)
                              .build())));
    }
    assertThrows(
        NoSuchTermException.class, () -> as("lakeOwner", () -> manager.getTerm(LAKE, "Child")));
  }

  @TestTemplate
  void testPublishCandidateRechecksInheritedGrantWhenMemberDomainMoves() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage", "useSales");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity live = create("Regional", "Retail");
    GlossaryTermEntity candidate =
        as(
            "salesSteward",
            () -> gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("amended")));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    MetadataObject sales = MetadataObjects.of(null, "Sales", MetadataObject.Type.DOMAIN);
    AtomicBoolean moved = new AtomicBoolean(false);
    // Move the member domain after the initial publish check caches its parent, before locking it.
    Mockito.doAnswer(
            call -> {
              if (moved.compareAndSet(false, true)) {
                env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
              }
              return AdditionalAnswers.delegatesTo(authorizer).answer(call);
            })
        .when(observed)
        .authorize(
            Mockito.any(),
            Mockito.eq(LAKE),
            Mockito.eq(sales),
            Mockito.eq(Privilege.Name.MANAGE_DEFINITIONS),
            Mockito.any());
    assertThrows(
        ForbiddenException.class,
        () ->
            as(
                "salesSteward",
                () ->
                    gated.publishCandidate(LAKE, live.id(), candidate.publication().revisionId())));
    assertEquals(
        live.definition(), as("lakeOwner", () -> manager.getTerm(LAKE, live.name())).definition());
  }

  @TestTemplate
  void testDropLocksCurrentDomainBeforeCheckingManagement() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage", "view");
    GlossaryTermEntity live = create("Regional", "Retail");

    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          ForbiddenException.class,
          () -> as("salesSteward", () -> manager.dropTerm(LAKE, live.name())));
    }
    assertEquals(live.id(), as("lakeOwner", () -> manager.getTerm(LAKE, live.name())).id());
  }

  @TestTemplate
  void testRejectLocksLiveMembershipBeforeCheckingManagement() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity live = create("Regional", "Retail");
    GlossaryTermEntity candidate =
        as(
            "lakeOwner",
            () -> gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("amended")));
    long version = candidate.publication().revisionId();

    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          ForbiddenException.class,
          () -> as("salesSteward", () -> gated.rejectCandidate(LAKE, live.id(), version)));
    }
    assertEquals(
        TermPublication.State.SUBMITTED,
        as("lakeOwner", () -> gated.getTermRevision(LAKE, live.id(), version))
            .term()
            .publication()
            .state());
    assertEquals(
        live.definition(), as("lakeOwner", () -> manager.getTerm(LAKE, live.name())).definition());
  }

  @TestTemplate
  void testUnpublishedDeletionRequiresManagement() throws Exception {
    GlossaryManager gated = approvalManager();
    as(
        "writer",
        () ->
            gated.createTerm(
                LAKE, TermSpec.builder("Private").withStatus(GlossaryTerm.Status.DRAFT).build()));
    assertFalse(as("viewer", () -> gated.dropTerm(LAKE, "Private")));
    assertThrows(
        ForbiddenException.class, () -> as("writer", () -> gated.dropTerm(LAKE, "Private")));
    assertTrue(as("admin", () -> gated.dropTerm(LAKE, "Private")));
  }

  @TestTemplate
  void testUnpublishedDraftLocksSnapshotDomainsForSubmissionAndRejection() throws Exception {
    domainRole("salesManage", "Sales", Privileges.ManageDefinitions.allow());
    user("salesSteward", "salesManage");
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity draft =
        as(
            "lakeOwner",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("Regional")
                        .withDomains("Retail")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    long id = draft.id();
    long version = draft.publication().revisionId();

    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          NoSuchTermException.class,
          () -> as("salesSteward", () -> gated.submitDraft(LAKE, id, version)));
    }
    assertEquals(
        TermPublication.State.DRAFT,
        as("lakeOwner", () -> gated.getTermRevision(LAKE, id, version))
            .term()
            .publication()
            .state());
    long submitted = as("lakeOwner", () -> gated.submitDraft(LAKE, id, version)).revisionId();
    env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Sales");
    try (MockedStatic<SqlSessions> ignored = moveRetailBeforeDomainLock()) {
      assertThrows(
          ForbiddenException.class,
          () -> as("salesSteward", () -> gated.rejectCandidate(LAKE, id, submitted)));
    }
    assertEquals(
        TermPublication.State.SUBMITTED,
        as("lakeOwner", () -> gated.getTermRevision(LAKE, id, submitted))
            .term()
            .publication()
            .state());
  }

  @TestTemplate
  void testEditCandidateRechecksInheritedGrantWhenMemberDomainMoves() throws Exception {
    domainRole("salesCreate", "Sales", Privileges.CreateDefinition.allow());
    user("salesAuthor", "salesCreate", "useSales");
    GlossaryManager gated =
        new GlossaryManager(
            ids::incrementAndGet,
            true,
            new TermPublicationPolicy() {
              @Override
              public boolean requiresApproval(String lake) {
                return true;
              }
            });
    GlossaryTermEntity pending =
        as(
            "salesAuthor",
            () ->
                gated.createTerm(
                    LAKE,
                    TermSpec.builder("Pending")
                        .withDomains("Retail")
                        .withDefinition("original")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .build()));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    MetadataObject sales = MetadataObjects.of(null, "Sales", MetadataObject.Type.DOMAIN);
    AtomicBoolean moved = new AtomicBoolean(false);
    // Move the candidate's domain after the initial visibility check, before locking it.
    Mockito.doAnswer(
            call -> {
              if (moved.compareAndSet(false, true)) {
                env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance");
              }
              return AdditionalAnswers.delegatesTo(authorizer).answer(call);
            })
        .when(observed)
        .authorize(
            Mockito.any(),
            Mockito.eq(LAKE),
            Mockito.eq(sales),
            Mockito.eq(Privilege.Name.CREATE_DEFINITION),
            Mockito.any());
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "salesAuthor",
                () -> gated.alterTerm(LAKE, "Pending", TermChange.updateDefinition("changed"))));
    assertEquals(
        "original",
        as(
                "lakeOwner",
                () -> gated.getTermRevision(LAKE, pending.id(), pending.publication().revisionId()))
            .term()
            .definition());
  }

  @TestTemplate
  void testAlterResponseFollowsRenamedMemberWhenOldNameIsReused() throws Exception {
    GlossaryTermEntity before = termWithDomainRenamedDuringEdit();
    GlossaryManager writer =
        new GlossaryManager(
            ids::incrementAndGet,
            true,
            (original, updated, persist) -> {
              assertArrayEquals(new String[] {"Stores"}, original.domains());
              assertArrayEquals(new String[] {"Sales"}, updated.domains());
              persist.run();
            });
    GlossaryTermEntity edited =
        as(
            "writer",
            () ->
                writer.alterTerm(
                    LAKE,
                    "Churn",
                    TermChange.updateDefinition("changed"),
                    TermChange.removeDomain("Stores"),
                    TermChange.addDomain("Sales")));
    assertEquals(before.version() + 1, edited.version());
    assertArrayEquals(new String[] {"Sales"}, edited.domains());
    assertArrayEquals(
        edited.domains(), as("writer", () -> manager.getTerm(LAKE, "Churn")).domains());
  }

  @TestTemplate
  void testWriteVisibilityRechecksTheOriginalAfterDomainLocks() throws Exception {
    GlossaryTermEntity before = termWithDomainRenamedDuringEdit();
    GlossaryManager filtered =
        manager.withTermVisibility(
            term ->
                Arrays.stream(term.domains())
                    .anyMatch(name -> name.equals("Retail") || name.equals("Sales")));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "writer",
                () ->
                    filtered.alterTerm(
                        LAKE,
                        "Churn",
                        TermChange.updateDefinition("changed"),
                        TermChange.removeDomain("Stores"),
                        TermChange.addDomain("Sales"))));
    assertEquals(
        before.revisionToken(),
        as("lakeOwner", () -> manager.getTerm(LAKE, "Churn")).revisionToken());
  }

  @TestTemplate
  void testFilteredListChecksOwnershipOnlyForMembers() throws Exception {
    create("Included", "Sales");
    GlossaryTermEntity outside =
        as(
            "lakeOwner",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("Outside")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .withDomains("Finance")
                        .build()));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    assertEquals(List.of("Included"), names(as("writer", () -> manager.listTerms(LAKE, "Sales"))));
    Mockito.verify(observed, Mockito.never())
        .isGlossaryTermOwner(
            Mockito.any(), Mockito.eq(LAKE), Mockito.eq(outside.id()), Mockito.any());
  }

  /** T7.6: a matching backing-tag assignment has no effect on explicit term membership. */
  @TestTemplate
  void testBackingTagAssignmentDoesNotChangeTermMembership() throws Exception {
    long tag = createAndInsertTagEntity("classification", "Domain backing tag", LAKE).id();
    env.internalDomainDispatcher()
        .createDomain(LAKE, "Tagged", null, null, TagValue.noValue("classification"), false);
    GlossaryTermEntity term = create("Explicit", "Sales");
    String type = MetadataObject.Type.GLOSSARY_TERM.name();
    as(
        "lakeOwner",
        () -> {
          SessionUtils.doWithCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.batchInsertTagMetadataObjectRels(
                      List.of(
                          POConverters.initializeTagMetadataObjectRelPOWithVersion(
                              tag, term.id(), type))));
          assertTrue(manager.listTerms(LAKE, "Tagged").isEmpty());
          assertArrayEquals(new String[] {"Sales"}, manager.getTerm(LAKE, term.name()).domains());
          manager.alterTerm(
              LAKE, term.name(), TermChange.removeDomain("Sales"), TermChange.addDomain("Tagged"));
          SessionUtils.doWithCommit(
              TagMetadataObjectRelMapper.class,
              mapper ->
                  mapper.batchDeleteTagMetadataObjectRelsByTagIdsAndMetadataObject(
                      term.id(), type, List.of(tag)));
          assertArrayEquals(new String[] {"Tagged"}, manager.getTerm(LAKE, term.name()).domains());
          return null;
        });
  }

  /** Domain REST and glossary use the same grant checks even without the generic metadata SPI. */
  @TestTemplate
  void testCustomAuthorizerDomainVisibility() throws Exception {
    Mockito.when(env.config().get(Configs.ENABLE_AUTHORIZATION)).thenReturn(true);
    GravitinoAuthorizer custom =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    Mockito.doCallRealMethod()
        .when(custom)
        .canAccessDomain(Mockito.any(), Mockito.anyString(), Mockito.any(), Mockito.any());
    env.setGravitinoAuthorizer(custom);
    as(
        "writer",
        () -> {
          DomainAuthzHelper.requireVisible(env.internalDomainDispatcher(), LAKE, "Retail");
          assertArrayEquals(
              new String[] {"Retail"},
              manager
                  .createTerm(LAKE, TermSpec.builder("Scoped").withDomains("Retail").build())
                  .domains());
          assertThrows(
              ForbiddenException.class,
              () ->
                  DomainAuthzHelper.requireVisible(
                      env.internalDomainDispatcher(), LAKE, "Finance"));
          assertThrows(
              ForbiddenException.class,
              () -> manager.alterTerm(LAKE, "Scoped", TermChange.addDomain("Finance")));
          return null;
        });
  }

  @TestTemplate
  void testDomainFilterOnHiddenDomain() throws Exception {
    for (String hidden : List.of("DraftX", "NoSuch", "Sales ")) {
      assertThrows(
          NoSuchDomainException.class, () -> as("writer", () -> manager.listTerms(LAKE, hidden)));
    }
    assertThrows(
        ForbiddenException.class, () -> as("writer", () -> manager.listTerms(LAKE, "Finance")));
  }

  /** Covers T7.9. */
  @TestTemplate
  void testDomainAdminCannotClearHiddenDraft() throws Exception {
    Mockito.when(env.config().get(Configs.ENABLE_AUTHORIZATION)).thenReturn(true);
    DomainDispatcher domains = DomainAuthzHelper.managed(env.internalDomainDispatcher(), LAKE);
    GlossaryTermEntity draft =
        as(
            "writer",
            () ->
                manager.createTerm(
                    LAKE,
                    TermSpec.builder("PrivateDraft")
                        .withDefinition("original")
                        .withStatus(GlossaryTerm.Status.DRAFT)
                        .withDomains("Retail")
                        .build()));
    assertThrows(
        ForbiddenException.class, () -> as("viewer", () -> domains.deleteDomain(LAKE, "Retail")));
    as("domainAdmin", () -> domains.unpublishDomain(LAKE, "Retail"));
    NonEmptyDomainException error =
        assertThrows(
            NonEmptyDomainException.class,
            () -> as("domainAdmin", () -> domains.deleteDomain(LAKE, "Retail")));
    assertEquals(
        "Domain Retail under metalake glossary contains definition members. Remove their memberships first."
            + " For glossary terms, move the term to another governing domain or clear its domain."
            + " Clearing moves the term to General and requires creation authority or approval at that destination.",
        error.getMessage());
    // The term owner needs visibility of Retail to remove its membership.
    as("domainAdmin", () -> domains.publishDomain(LAKE, "Retail"));
    assertThrows(
        NoSuchTermException.class,
        () ->
            as(
                "domainAdmin",
                () -> manager.alterTerm(LAKE, draft.name(), TermChange.removeDomain("Retail"))));
    GlossaryTermEntity before = as("writer", () -> manager.getTerm(LAKE, draft.name()));
    assertEquals(draft.revisionToken(), before.revisionToken());
    assertArrayEquals(new String[] {"Retail"}, before.domains());
    as("writer", () -> manager.alterTerm(LAKE, draft.name(), TermChange.removeDomain("Retail")));
    as("domainAdmin", () -> domains.unpublishDomain(LAKE, "Retail"));
    assertTrue(as("domainAdmin", () -> domains.deleteDomain(LAKE, "Retail")));
    GlossaryTermEntity after = as("writer", () -> manager.getTerm(LAKE, draft.name()));
    assertEquals(draft.id(), after.id());
    assertEquals("original", after.definition());
    assertArrayEquals(new String[] {Domain.GENERAL}, after.domains());
  }

  @TestTemplate
  void testRecreatedTermDoesNotInheritDomains() throws Exception {
    as(
        "admin",
        () -> manager.createTerm(LAKE, TermSpec.builder("Churn").withDomains("Finance").build()));
    assertTrue(as("admin", () -> manager.dropTerm(LAKE, "Churn")));
    as("admin", () -> manager.createTerm(LAKE, TermSpec.builder("Churn").build()));
    assertArrayEquals(
        new String[] {Domain.GENERAL}, as("admin", () -> manager.getTerm(LAKE, "Churn")).domains());
    as("lakeOwner", () -> env.internalDomainDispatcher().unpublishDomain(LAKE, "Finance"));
    assertTrue(as("lakeOwner", () -> env.internalDomainDispatcher().deleteDomain(LAKE, "Finance")));
  }

  /** Covers T7.4. */
  @TestTemplate
  void testDropDomainWithTermsFails() throws Exception {
    create("Churn", "Finance");
    assertThrows(
        IllegalArgumentException.class,
        () -> env.internalDomainDispatcher().deleteDomain(LAKE, "Finance"));
    env.internalDomainDispatcher().unpublishDomain(LAKE, "Finance");
    assertThrows(
        NonEmptyDomainException.class,
        () -> env.internalDomainDispatcher().deleteDomain(LAKE, "Finance"));
    as("lakeOwner", () -> manager.alterTerm(LAKE, "Churn", TermChange.removeDomain("Finance")));
    assertTrue(env.internalDomainDispatcher().deleteDomain(LAKE, "Finance"));
  }

  /** Covers T7.5. */
  @TestTemplate
  void testAddDomainRacesDomainDrop() {
    assertTimeoutPreemptively(
        Duration.ofMinutes(3),
        () -> {
          for (int round = 0; round < 20; round++) {
            runDomainDropRace(round);
          }
        });
  }

  private void runDomainDropRace(int round) throws Exception {
    boolean dropFirst = round % 2 == 0;
    String domain = (dropFirst ? "DropFirst" : "AddFirst") + round;
    long domainId =
        GlossaryDomainFixtures.insertDomain(LAKE, domain, Domain.Status.DRAFT, null, AUDIT_INFO);
    assertTrue(canLockDomain(domainId));
    GlossaryTermEntity before = create(domain);
    CountDownLatch locked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    ExecutorService workers = Executors.newFixedThreadPool(2);
    Runnable pause =
        () -> {
          locked.countDown();
          await(release);
        };
    GlossaryManager writer =
        new GlossaryManager(
            ids::incrementAndGet,
            true,
            (oldTerm, newTerm, persist) -> {
              if (!dropFirst) pause.run();
              persist.run();
            });
    DomainDispatcher dropper =
        env.internalDomainDispatcher()
            .withMutationCheck(
                state -> {
                  if (dropFirst) pause.run();
                });
    try {
      Future<?> first =
          workers.submit(
              () ->
                  as(
                      "lakeOwner",
                      () -> {
                        if (dropFirst) assertTrue(dropper.deleteDomain(LAKE, domain));
                        else writer.alterTerm(LAKE, before.name(), TermChange.addDomain(domain));
                        return null;
                      }));
      await(locked);
      Future<?> second =
          workers.submit(
              () ->
                  as(
                      "lakeOwner",
                      () -> {
                        started.countDown();
                        if (dropFirst)
                          assertThrows(
                              NoSuchDomainException.class,
                              () ->
                                  writer.alterTerm(
                                      LAKE, before.name(), TermChange.addDomain(domain)));
                        else
                          assertThrows(
                              NonEmptyDomainException.class,
                              () -> dropper.deleteDomain(LAKE, domain));
                        return null;
                      }));
      await(started);
      // An independent session touches only the domain row. The metalake fence cannot
      // satisfy this assertion, even on H2 where its shared lock is exclusive.
      assertFalse(canLockDomain(domainId));
      release.countDown();
      first.get(20, TimeUnit.SECONDS);
      second.get(20, TimeUnit.SECONDS);
      GlossaryTermEntity after = as("lakeOwner", () -> manager.getTerm(LAKE, before.name()));
      if (dropFirst) {
        assertArrayEquals(new String[] {Domain.GENERAL}, after.domains());
        assertEquals(before.revisionToken(), after.revisionToken());
      } else {
        assertArrayEquals(new String[] {domain}, after.domains());
        assertEquals(before.version() + 1, after.version());
      }
      GlossaryInvariants.assertDomainMembership();
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  private GlossaryManager approvalManager() {
    return new GlossaryManager(
        ids::incrementAndGet,
        true,
        new TermPublicationPolicy() {
          @Override
          public boolean requiresApproval(String lake) {
            return true;
          }

          @Override
          public boolean canPublishOrRejectCandidate(String lake, long termId, long version) {
            return true;
          }
        });
  }

  private MockedStatic<SqlSessions> moveRetailBeforeDomainLock() throws Exception {
    return GlossaryDomainFixtures.moveBeforeSharedLock(
        domainId("Retail"),
        backendType,
        () -> env.internalDomainDispatcher().attachDomain(LAKE, "Retail", "Finance"));
  }

  private boolean canLockDomain(long id) throws SQLException {
    try (SqlSession session =
        SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession()) {
      Connection connection = session.getConnection();
      try {
        if ("mysql".equalsIgnoreCase(backendType)) {
          // MySQL 5.7 does not support SKIP LOCKED. Restore the pooled session's timeout.
          try (Statement settings = connection.createStatement()) {
            int previous;
            try (ResultSet value =
                settings.executeQuery("SELECT @@session.innodb_lock_wait_timeout")) {
              assertTrue(value.next());
              previous = value.getInt(1);
            }
            settings.execute("SET SESSION innodb_lock_wait_timeout=1");
            try {
              return lockDomainRow(connection, id, false);
            } catch (SQLException e) {
              if (e.getErrorCode() == 1205) return false;
              throw e;
            } finally {
              settings.execute("SET SESSION innodb_lock_wait_timeout=" + previous);
            }
          }
        }
        return lockDomainRow(connection, id, true);
      } finally {
        session.rollback(true);
      }
    }
  }

  private static boolean lockDomainRow(Connection connection, long id, boolean skipLocked)
      throws SQLException {
    String sql = "SELECT domain_id FROM domain_meta WHERE domain_id=? FOR UPDATE";
    try (PreparedStatement query =
        connection.prepareStatement(skipLocked ? sql + " SKIP LOCKED" : sql)) {
      query.setLong(1, id);
      try (ResultSet rows = query.executeQuery()) {
        return rows.next();
      }
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertTrue(latch.await(15, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private GlossaryTermEntity termWithDomainRenamedDuringEdit() throws Exception {
    GlossaryTermEntity before =
        as(
            "writer",
            () ->
                manager.createTerm(LAKE, TermSpec.builder("Churn").withDomains("Retail").build()));
    GravitinoAuthorizer observed =
        Mockito.mock(GravitinoAuthorizer.class, AdditionalAnswers.delegatesTo(authorizer));
    env.setGravitinoAuthorizer(observed);
    // Between the initial term read and the domain locks, the member is renamed and its old
    // name is reused by a different domain outside the writer's visible Sales hierarchy.
    Mockito.doAnswer(
            call -> {
              env.internalDomainDispatcher()
                  .alterDomain(LAKE, "Retail", DomainChange.rename("Stores"));
              GlossaryDomainFixtures.insertDomain(
                  LAKE, "Retail", Domain.Status.PUBLISHED, null, AUDIT_INFO);
              return AdditionalAnswers.delegatesTo(authorizer).answer(call);
            })
        .when(observed)
        .isGlossaryTermOwner(
            Mockito.any(), Mockito.eq(LAKE), Mockito.eq(before.id()), Mockito.any());
    return before;
  }

  // Simulate a membership written by a version that supported several governing domains.
  private GlossaryTermEntity legacyTerm(String name, String first, String second) throws Exception {
    GlossaryTermEntity term = create(name, first);
    long lake = GlossaryManager.resolveMetalakeId(LAKE);
    long extra = domainId(second);
    return as(
        "lakeOwner",
        () -> {
          SessionUtils.doMultipleWithCommit(
              () -> GlossaryTermDomainService.getInstance().add(lake, term.id(), extra));
          return manager.getTerm(LAKE, name);
        });
  }

  private GlossaryTermEntity create(String name, String... domains) throws Exception {
    return as(
        "lakeOwner",
        () -> manager.createTerm(LAKE, TermSpec.builder(name).withDomains(domains).build()));
  }

  private static List<String> names(List<GlossaryTermEntity> terms) {
    return terms.stream().map(GlossaryTermEntity::name).sorted().toList();
  }

  private static <T> MockedStatic<SqlSessions> observeMapper(
      Class<T> type, Consumer<InvocationOnMock> onCall) {
    return Mockito.mockStatic(
        SqlSessions.class,
        lookup -> {
          Object mapper = lookup.callRealMethod();
          if (lookup.getMethod().getName().equals("getMapper") && lookup.getArgument(0) == type) {
            return Mockito.mock(
                type,
                call -> {
                  onCall.accept(call);
                  return AdditionalAnswers.delegatesTo(mapper).answer(call);
                });
          }
          return mapper;
        });
  }

  private static <T> T observeLock(
      Class<T> type, Object mapper, String method, int idArgument, List<Long> locks) {
    return Mockito.mock(
        type,
        call -> {
          Object result = AdditionalAnswers.delegatesTo(mapper).answer(call);
          if (call.getMethod().getName().equals(method)) {
            locks.add(call.getArgument(idArgument, Long.class));
          }
          return result;
        });
  }

  private static TermChange change(boolean add, String domain) {
    return add ? TermChange.addDomain(domain) : TermChange.removeDomain(domain);
  }

  private long domainId(String name) throws Exception {
    return store
        .get(NameIdentifierUtil.ofDomain(LAKE, name), Entity.EntityType.DOMAIN, DomainEntity.class)
        .id();
  }

  private Void transfer(GlossaryTermEntity term, String owner) {
    owners.setOwner(
        LAKE,
        MetadataObjects.of(null, term.name(), MetadataObject.Type.GLOSSARY_TERM),
        owner,
        Owner.Type.USER);
    return null;
  }

  private void metalakeRole(String name, Privilege privilege) throws Exception {
    role(name, SecurableObjects.ofMetalake(LAKE, List.of(privilege)));
  }

  private void domainRole(String name, String domain) throws Exception {
    domainRole(name, domain, Privileges.UseDomain.allow());
  }

  private void domainRole(String name, String domain, Privilege privilege) throws Exception {
    role(name, SecurableObjects.parse(domain, MetadataObject.Type.DOMAIN, List.of(privilege)));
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
    List<Long> roleIds = new ArrayList<>();
    for (String role : roles) {
      roleIds.add(backend.get(NameIdentifierUtil.ofRole(LAKE, role), Entity.EntityType.ROLE).id());
    }
    backend.insert(
        createUserEntity(
            ids.incrementAndGet(),
            AuthorizationUtils.ofUserNamespace(LAKE),
            name,
            AUDIT_INFO,
            List.of(roles),
            roleIds),
        false);
  }

  private static <T> T as(String user, PrivilegedExceptionAction<T> work) throws Exception {
    return PrincipalUtils.doAs(new UserPrincipal(user), work);
  }
}
