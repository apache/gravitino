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

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.authorization.AuthorizationUtils;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchDomainException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.meta.GlossaryTermEntity;
import org.apache.gravitino.meta.UserEntity;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermRevisionMapper;
import org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper;
import org.apache.gravitino.storage.relational.service.GlossaryTermMetaService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService;
import org.apache.gravitino.storage.relational.service.GlossaryTermRelService.RelationType;
import org.apache.gravitino.storage.relational.service.GlossaryTermRevisions;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.mockito.Mockito;

/** Exercises manager transactions through the same entry points used by other core components. */
class TestGlossaryManager extends TestJDBCBackend {
  private static final String LAKE = "glossary";
  private final AtomicLong ids = new AtomicLong(100);
  private final GlossaryManager manager = new GlossaryManager(ids::incrementAndGet, false);

  private final GravitinoAuthorizer previous = GravitinoEnv.getInstance().gravitinoAuthorizer();

  @AfterEach
  void restoreAuthorizer() {
    GravitinoEnv.getInstance().setGravitinoAuthorizer(previous);
  }

  private GlossaryManager managerForMetalakeOwner() {
    GravitinoAuthorizer authorizer = Mockito.mock(GravitinoAuthorizer.class);
    Mockito.when(authorizer.isOwner(Mockito.any(), Mockito.eq(LAKE), Mockito.any(), Mockito.any()))
        .thenReturn(true);
    GravitinoEnv.getInstance().setGravitinoAuthorizer(authorizer);
    return new GlossaryManager(ids::incrementAndGet, true);
  }

  private GlossaryManager approvalManager() {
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
    return new GlossaryManager(ids::incrementAndGet, false, policy);
  }

  private GlossaryTermEntity returnToDraft(GlossaryManager gated, GlossaryTermEntity submitted) {
    TermPublication draft =
        gated.returnCandidateToDraft(LAKE, submitted.id(), submitted.publication().revisionId());
    return gated.getTermRevision(LAKE, submitted.id(), draft.revisionId()).term();
  }

  @TestTemplate
  void testReturnSubmittedCandidateToDraft() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity submitted =
        gated.createTerm(LAKE, TermSpec.builder("original").withDefinition("proposal").build());
    long id = submitted.id();
    long revision = submitted.publication().revisionId();
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.alterTerm(LAKE, "original", TermChange.rename("changed")));
    Assertions.assertThrows(
        ForbiddenException.class, () -> manager.returnCandidateToDraft(LAKE, id, revision));
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.returnCandidateToDraft(LAKE, id, revision + 1));
    Assertions.assertEquals(List.of(revision), gated.listTermRevisions(LAKE, id));

    GlossaryTermEntity draft = returnToDraft(gated, submitted);
    Assertions.assertEquals(TermPublication.State.DRAFT, draft.publication().state());
    Assertions.assertEquals("proposal", draft.definition());
    Assertions.assertNull(draft.publication().publishedRevisionId());
    Assertions.assertEquals(
        draft.publication().revisionId(), draft.publication().candidateRevisionId());
    Assertions.assertEquals(
        TermPublication.State.SUPERSEDED,
        gated.getTermRevision(LAKE, id, revision).term().publication().state());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.returnCandidateToDraft(LAKE, id, draft.publication().revisionId()));
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.rejectCandidate(LAKE, id, revision));
    GlossaryTermEntity edited =
        gated.alterTerm(LAKE, "original", draft.revisionToken(), TermChange.rename("changed"));
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.publishCandidate(LAKE, id, revision));
    gated.publishCandidate(LAKE, id, edited.publication().revisionId());
    Assertions.assertEquals(id, manager.getTerm(LAKE, "changed").id());
  }

  @TestTemplate
  void testCandidateSurvivesBindingRevisions() throws IOException {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "catalog");
    MetadataObject asset = MetadataObjects.of(null, "catalog", MetadataObject.Type.CATALOG);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("term").build());
    String[] names = {live.name()};
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity draft =
        gated.alterTerm(
            LAKE,
            live.name(),
            TermChange.updateDefinition("proposal"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    manager.associateTerms(LAKE, asset, names, null);
    GlossaryTermEntity edited =
        gated.alterTerm(
            LAKE,
            live.name(),
            draft.revisionToken(),
            TermChange.setProperty("key", "value"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    manager.associateTerms(LAKE, asset, null, names);
    TermPublication submitted =
        gated.submitDraft(LAKE, live.id(), edited.publication().revisionId());
    manager.associateTerms(LAKE, asset, names, null);
    long boundVersion = manager.getTerm(LAKE, live.name()).version();
    Assertions.assertEquals(live.version() + 3, boundVersion);
    GlossaryManager filtered = gated.withTermVisibility(t -> t.version() != boundVersion + 1);
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> filtered.publishCandidate(LAKE, live.id(), submitted.revisionId()));
    GlossaryManager visiblePublishedVersion =
        gated.withTermVisibility(
            t ->
                t.publication() == null
                    || t.publication().state() != TermPublication.State.PUBLISHED
                    || t.version() == boundVersion + 1);
    visiblePublishedVersion.publishCandidate(LAKE, live.id(), submitted.revisionId());
    GlossaryTermEntity published = manager.getTerm(LAKE, live.name());
    Assertions.assertEquals("proposal", published.definition());
    Assertions.assertEquals("value", published.properties().get("key"));
    Assertions.assertEquals(boundVersion + 1, published.version());
    Assertions.assertEquals(live.id(), manager.listObjectTerms(LAKE, asset, null).get(0).id());
    GlossaryTermViews views = new GlossaryTermViews(manager);
    TermDTO history = views.getTermRevision(LAKE, live.name(), submitted.revisionId());
    Assertions.assertEquals(published.revisionToken(), history.getRevisionToken());
    GlossaryTermEntity unchanged =
        manager.alterTerm(
            LAKE, live.name(), history.getRevisionToken(), TermChange.updateDefinition("proposal"));
    Assertions.assertEquals(published.revisionToken(), unchanged.revisionToken());

    manager.associateTerms(LAKE, asset, null, names);
    Assertions.assertEquals(
        history.getRevisionToken(),
        views.getTermRevision(LAKE, live.name(), submitted.revisionId()).getRevisionToken());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            manager.alterTerm(
                LAKE,
                live.name(),
                history.getRevisionToken(),
                TermChange.updateDefinition("later")));
  }

  @TestTemplate
  void testReturnToDraftAfterPeerChangesRelated() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("term").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity submitted =
        gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("proposal"));
    long revision = submitted.publication().revisionId();
    manager.createTerm(LAKE, TermSpec.builder("peer").withRelated(live.name()).build());
    List<Long> history = gated.listTermRevisions(LAKE, live.id());

    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.returnCandidateToDraft(LAKE, live.id(), revision));
    Assertions.assertEquals(history, gated.listTermRevisions(LAKE, live.id()));
    Assertions.assertEquals(
        TermPublication.State.SUBMITTED,
        gated.getTermRevision(LAKE, live.id(), revision).term().publication().state());
    Assertions.assertEquals(
        TermPublication.State.REJECTED, gated.rejectCandidate(LAKE, live.id(), revision).state());
  }

  @TestTemplate
  void testPublishedDefinitionChangeSupersedesCandidate() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("term").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity submitted =
        gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("proposal"));
    long revision = submitted.publication().revisionId();
    manager.alterTerm(LAKE, live.name(), TermChange.updateDefinition("new live definition"));

    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.publishCandidate(LAKE, live.id(), revision));
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.returnCandidateToDraft(LAKE, live.id(), revision));
    Assertions.assertEquals(
        TermPublication.State.SUPERSEDED,
        gated.getTermRevision(LAKE, live.id(), revision).term().publication().state());
    Assertions.assertEquals("new live definition", manager.getTerm(LAKE, live.name()).definition());
  }

  @TestTemplate
  void testSubmittedCandidateSurvivesBoundAssetDeletion() throws IOException {
    createAndInsertMakeLake(LAKE);
    createAndInsertCatalog(LAKE, "asset");
    MetadataObject asset = MetadataObjects.of(null, "asset", MetadataObject.Type.CATALOG);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("term").build());
    manager.associateTerms(LAKE, asset, new String[] {live.name()}, null);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity submitted =
        gated.alterTerm(LAKE, live.name(), TermChange.updateDefinition("reviewed"));
    Assertions.assertTrue(
        backend.delete(NameIdentifier.of(LAKE, "asset"), EntityType.CATALOG, true));
    long version = manager.getTerm(LAKE, live.name()).version();
    Assertions.assertEquals(live.version() + 2, version);
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            gated.alterTerm(
                LAKE,
                live.name(),
                submitted.revisionToken(),
                TermChange.updateDefinition("other")));
    gated.publishCandidate(LAKE, live.id(), submitted.publication().revisionId());
    GlossaryTermEntity published = manager.getTerm(LAKE, live.name());
    Assertions.assertEquals("reviewed", published.definition());
    Assertions.assertEquals(version + 1, published.version());
  }

  @TestTemplate
  void testInitialContainmentIsSavedWithCandidateUntilPublication() throws IOException {
    createAndInsertMakeLake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("Part").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermViews views = new GlossaryTermViews(gated);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> views.createTerm(LAKE, TermSpec.builder("Whole").withContains("Whole").build()));
    TermDTO candidate =
        views.createTerm(LAKE, TermSpec.builder("Whole").withContains("Part").build());
    long id = candidate.getPublication().getTermId();
    long revision = candidate.getPublication().getRevisionId();
    Assertions.assertArrayEquals(new String[] {"Part"}, candidate.getContains());
    Assertions.assertArrayEquals(
        new String[] {"Part"}, views.getTermRevision(LAKE, "Whole", revision).getContains());
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "Part", GlossaryManager.Direction.CONTAINED_BY, false, null)
            .isEmpty());

    GlossaryManager restricted = gated.withTermVisibility(term -> !term.name().equals("Part"));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> restricted.publishCandidate(LAKE, id, revision));
    gated.publishCandidate(LAKE, id, revision);
    Assertions.assertArrayEquals(
        new String[] {"Part"}, views.getTerm(LAKE, "Whole", null).getContains());
    Assertions.assertEquals(
        List.of("Whole"),
        manager
            .listRelations(LAKE, "Part", GlossaryManager.Direction.CONTAINED_BY, false, null)
            .stream()
            .map(GlossaryTermEntity::name)
            .toList());
  }

  @TestTemplate
  void testCandidateDirectionalChangesPublishTogether() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity original =
        manager.createTerm(
            LAKE, TermSpec.builder("Original").withStatus(GlossaryTerm.Status.DEPRECATED).build());
    manager.createTerm(LAKE, TermSpec.builder("Part").build());
    manager.createTerm(LAKE, TermSpec.builder("Next").build());
    manager.createTerm(
        LAKE, TermSpec.builder("Draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> gated.alterTerm(LAKE, original.name(), TermChange.setReplacement("Draft")));
    GlossaryTermEntity proposed =
        gated.alterTerm(
            LAKE,
            original.name(),
            TermChange.addContains("Part"),
            TermChange.setReplacement("Next"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    GlossaryManager restricted =
        gated.withTermVisibility(endpoint -> !endpoint.name().equals("Next"));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            restricted.alterTerm(
                LAKE,
                original.name(),
                proposed.revisionToken(),
                TermChange.clearReplacement("Part"),
                TermChange.setReplacement("Part")));
    GlossaryTermViews views = new GlossaryTermViews(gated);
    Assertions.assertEquals(
        "Next",
        views
            .getTermRevision(LAKE, original.name(), proposed.publication().revisionId())
            .getReplacedBy());
    Assertions.assertTrue(
        manager
            .listRelations(
                LAKE, original.name(), GlossaryManager.Direction.REPLACED_BY, false, null)
            .isEmpty());
    GlossaryTermEntity edited =
        gated.alterTerm(
            LAKE, original.name(), proposed.revisionToken(), TermChange.updateDefinition("review"));
    gated.publishCandidate(LAKE, original.id(), edited.publication().revisionId());
    Assertions.assertArrayEquals(
        new String[] {"Part"}, views.getTerm(LAKE, original.name(), null).getContains());
    Assertions.assertEquals("Next", views.getTerm(LAKE, original.name(), null).getReplacedBy());
  }

  @TestTemplate
  void testCandidateDraftPreservesPublishedReplacement() throws IOException {
    createAndInsertMakeLake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("Old").build());
    manager.createTerm(LAKE, TermSpec.builder("Next").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermViews views = new GlossaryTermViews(gated);
    GlossaryTermEntity pending =
        gated.alterTerm(
            LAKE,
            "Old",
            TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
            TermChange.setReplacement("Next"));
    Assertions.assertNull(views.getTerm(LAKE, "Old", null).getReplacedBy());
    gated.publishCandidate(LAKE, pending.id(), pending.publication().revisionId());

    GlossaryTermEntity draft =
        gated.alterTerm(LAKE, "Old", TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertEquals(TermPublication.State.DRAFT, draft.publication().state());
    Assertions.assertEquals("Next", views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertEquals(
        "Next",
        views.getTermRevision(LAKE, "Old", draft.publication().revisionId()).getReplacedBy());
  }

  @TestTemplate
  void testMissingCandidateSuccessorCanBeClearedBySavedIdentity() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity old =
        manager.createTerm(
            LAKE, TermSpec.builder("Old").withStatus(GlossaryTerm.Status.DEPRECATED).build());
    manager.createTerm(LAKE, TermSpec.builder("Next").build());
    GlossaryTermEntity pending =
        returnToDraft(gated, gated.alterTerm(LAKE, "Old", TermChange.setReplacement("Next")));
    Assertions.assertTrue(manager.dropTerm(LAKE, "Next"));
    manager.createTerm(LAKE, TermSpec.builder("Next").build());

    NoSuchTermException missing =
        Assertions.assertThrows(
            NoSuchTermException.class,
            () ->
                gated.alterTerm(
                    LAKE, "Old", pending.revisionToken(), TermChange.updateDefinition("edited")));
    Assertions.assertEquals("Referenced term is no longer visible", missing.getMessage());
    Assertions.assertEquals(
        TermPublication.State.DRAFT,
        gated
            .getTermRevision(LAKE, old.id(), pending.publication().revisionId())
            .term()
            .publication()
            .state());
    GlossaryTermEntity repaired =
        gated.alterTerm(
            LAKE,
            "Old",
            pending.revisionToken(),
            TermChange.clearReplacement("Next"),
            TermChange.updateDefinition("edited"));
    gated.publishCandidate(LAKE, old.id(), repaired.publication().revisionId());
    TermDTO published = new GlossaryTermViews(gated).getTerm(LAKE, "Old", null);
    Assertions.assertNull(published.getReplacedBy());
    Assertions.assertEquals("edited", published.getDefinition());
  }

  @TestTemplate
  void testWriteVisibilityRejectsHiddenCreateAndRenameBeforePersistence() throws IOException {
    createAndInsertMakeLake(LAKE);
    AtomicLong writes = new AtomicLong();
    GlossaryManager filtered =
        new GlossaryManager(
                ids::incrementAndGet,
                false,
                (before, after, persist) -> {
                  writes.incrementAndGet();
                  persist.run();
                })
            .withTermVisibility(term -> !term.name().equals("hidden"));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> filtered.createTerm(LAKE, TermSpec.builder("hidden").build()));
    GlossaryTermEntity root = manager.createTerm(LAKE, TermSpec.builder("root").build());
    manager.createTerm(LAKE, TermSpec.builder("peer").build());
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            filtered.alterTerm(
                LAKE,
                "root",
                root.revisionToken(),
                TermChange.rename("hidden"),
                TermChange.addRelated("peer")));
    Assertions.assertEquals(0, writes.get());
    Assertions.assertEquals(root.revisionToken(), manager.getTerm(LAKE, "root").revisionToken());
    Assertions.assertEquals(List.of(1L), manager.listTermRevisions(LAKE, root.id()));
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "peer", GlossaryManager.Direction.RELATED, false, null)
            .isEmpty());
    Assertions.assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "hidden"));
    Assertions.assertEquals(
        "allowed",
        filtered
            .alterTerm(LAKE, "root", TermChange.rename("hidden"), TermChange.rename("allowed"))
            .name());
    Assertions.assertEquals(1, writes.get());
  }

  @TestTemplate
  void testWriteVisibilityChecksPendingVersionBeforeSupersedingCandidate() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryManager approvedOnly =
        gated.withTermVisibility(term -> term.status() == GlossaryTerm.Status.APPROVED);
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> approvedOnly.createTerm(LAKE, TermSpec.builder("candidate").build()));
    GlossaryTermEntity submitted = gated.createTerm(LAKE, TermSpec.builder("candidate").build());
    GlossaryManager submittedOnly =
        gated.withTermVisibility(
            term ->
                term.publication() == null
                    || term.publication().state() == TermPublication.State.SUBMITTED);
    Assertions.assertThrows(
        NoSuchTermException.class, () -> submittedOnly.publishCandidate(LAKE, submitted.id(), 1L));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> submittedOnly.rejectCandidate(LAKE, submitted.id(), 1L));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> approvedOnly.publishCandidate(LAKE, submitted.id(), 1L));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> approvedOnly.rejectCandidate(LAKE, submitted.id(), 1L));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> submittedOnly.returnCandidateToDraft(LAKE, submitted.id(), 1L));
    GlossaryTermEntity editable =
        gated.createTerm(
            LAKE, TermSpec.builder("editable").withStatus(GlossaryTerm.Status.DRAFT).build());
    GlossaryManager filtered = gated.withTermVisibility(term -> !term.name().equals("hidden"));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            filtered.alterTerm(
                LAKE, "editable", editable.revisionToken(), TermChange.rename("hidden")));
    Assertions.assertEquals(List.of(1L), gated.listTermRevisions(LAKE, submitted.id()));
    gated.publishCandidate(LAKE, submitted.id(), 1L);
    Assertions.assertEquals("candidate", manager.getTerm(LAKE, "candidate").name());

    GlossaryManager oneVersion =
        gated.withTermVisibility(
            term -> term.publication() == null || term.publication().revisionId() == 1);
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> oneVersion.alterTerm(LAKE, "candidate", TermChange.updateDefinition("revised")));
    Assertions.assertEquals(List.of(1L), gated.listTermRevisions(LAKE, submitted.id()));
    Assertions.assertNull(manager.getTerm(LAKE, "candidate").definition());
    GlossaryTermEntity draft =
        oneVersion.createTerm(
            LAKE, TermSpec.builder("draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertThrows(
        NoSuchTermException.class, () -> oneVersion.submitDraft(LAKE, draft.id(), 1));
    Assertions.assertEquals(
        TermPublication.State.DRAFT,
        gated.getTermRevision(LAKE, draft.id(), 1).term().publication().state());
  }

  @TestTemplate
  void testWriteVisibilityPreservesUnversionedTermInOuterTransaction() throws IOException {
    long lake = createAndInsertMakeLake(LAKE).id();
    GlossaryTermEntity legacy =
        TermEdits.create(
            ids.incrementAndGet(),
            NamespaceUtil.ofGlossaryTerm(LAKE),
            TermSpec.builder("legacy").build());
    GlossaryTermMetaService.getInstance().insert(legacy, false);
    GlossaryManager filtered =
        approvalManager().withTermVisibility(term -> term.publication() == null);
    SessionUtils.doMultipleWithCommit(
        () -> {
          Assertions.assertThrows(
              NoSuchTermException.class,
              () -> filtered.alterTerm(LAKE, "legacy", TermChange.updateDefinition(null)));
          Assertions.assertThrows(
              NoSuchTermException.class,
              () -> filtered.alterTerm(LAKE, "legacy", TermChange.updateDefinition("new")));
        });
    Assertions.assertNull(
        SessionUtils.getWithoutCommit(
            GlossaryTermRevisionMapper.class,
            mapper -> mapper.getRevisionHeadByMetalakeAndTermId(lake, legacy.id())));
    Assertions.assertEquals(
        legacy.revisionToken(), manager.getTerm(LAKE, "legacy").revisionToken());
    GlossaryManager allowsSecondVersion =
        approvalManager()
            .withTermVisibility(
                term ->
                    term.publication() == null
                        || (term.publication().revisionId() == 2
                            && Long.valueOf(1).equals(term.publication().publishedRevisionId())));
    Assertions.assertEquals(
        2L,
        allowsSecondVersion
            .alterTerm(LAKE, "legacy", TermChange.updateDefinition("new"))
            .publication()
            .revisionId());
  }

  @TestTemplate
  void testRejectCandidateRequiresVisibleLiveTerm() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("hidden").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity candidate = gated.alterTerm(LAKE, "hidden", TermChange.rename("visible"));
    long version = candidate.publication().revisionId();
    GlossaryManager filtered = gated.withTermVisibility(term -> !term.name().equals("hidden"));

    Assertions.assertThrows(
        NoSuchTermException.class, () -> filtered.getTermRevision(LAKE, live.id(), version));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> filtered.rejectCandidate(LAKE, live.id(), version));

    GlossaryTermEntity retained = gated.getTermRevision(LAKE, live.id(), version).term();
    Assertions.assertEquals("visible", retained.name());
    Assertions.assertEquals(TermPublication.State.SUBMITTED, retained.publication().state());
    Assertions.assertEquals(version, retained.publication().candidateRevisionId());
    Assertions.assertEquals(live.revisionToken(), manager.getTerm(LAKE, "hidden").revisionToken());
    Assertions.assertEquals(
        TermPublication.State.REJECTED, gated.rejectCandidate(LAKE, live.id(), version).state());
  }

  @TestTemplate
  void testPublicationFailurePreservesCandidateAndLiveGraph() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity root = manager.createTerm(LAKE, TermSpec.builder("root").build());
    manager.createTerm(LAKE, TermSpec.builder("peer").build());
    gated.alterTerm(
        LAKE, "root", TermChange.addBroader("peer"), TermChange.updateDefinition("candidate"));
    manager.alterTerm(LAKE, "peer", TermChange.addBroader("root"));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> gated.publishCandidate(LAKE, root.id(), 2));
    Assertions.assertNull(manager.getTerm(LAKE, "root").definition());
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "root", GlossaryManager.Direction.BROADER, false, null)
            .isEmpty());
    Assertions.assertEquals(
        TermPublication.State.SUBMITTED,
        gated.getTermRevision(LAKE, root.id(), 2).term().publication().state());
    gated.rejectCandidate(LAKE, root.id(), 2);
    gated.alterTerm(LAKE, "root", TermChange.updateDefinition("replacement"));
    manager.createTerm(LAKE, TermSpec.builder("neighbor").withRelated("root").build());
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.publishCandidate(LAKE, root.id(), 3));
    Assertions.assertNull(manager.getTerm(LAKE, "root").definition());
  }

  @TestTemplate
  void testWriteResponseUsesReturnedBusinessVersion() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermViews live = new GlossaryTermViews(manager);
    GlossaryManager gated = approvalManager();
    GlossaryTermViews reviewed = new GlossaryTermViews(gated);
    manager.createTerm(LAKE, TermSpec.builder("old-parent").build());
    manager.createTerm(LAKE, TermSpec.builder("next-parent").build());
    manager.createTerm(LAKE, TermSpec.builder("peer").build());
    TermDTO root =
        live.createTerm(LAKE, TermSpec.builder("root").withBroader("old-parent").build());
    manager.createTerm(LAKE, TermSpec.builder("child").withBroader("root").build());
    long id = root.getPublication().getTermId();
    Assertions.assertEquals(TermPublication.State.PUBLISHED, root.getPublication().getState());
    Assertions.assertEquals(1L, root.getPublication().getPublishedRevisionId());
    Assertions.assertNull(root.getPublication().getCandidateRevisionId());

    TermDTO proposed =
        reviewed.alterTerm(
            LAKE,
            "root",
            root.getRevisionToken(),
            new TermChange[] {
              TermChange.updateDefinition("proposed"),
              TermChange.removeBroader("old-parent"),
              TermChange.addBroader("next-parent"),
              TermChange.addRelated("peer")
            });
    Assertions.assertEquals(GlossaryTerm.Status.DRAFT, proposed.getStatus());
    Assertions.assertEquals("proposed", proposed.getDefinition());
    Assertions.assertArrayEquals(new String[] {"next-parent"}, proposed.getBroader());
    Assertions.assertArrayEquals(new String[] {"peer"}, proposed.getRelated());
    Assertions.assertArrayEquals(new String[] {"child"}, proposed.getNarrower());
    Assertions.assertEquals(id, proposed.getPublication().getTermId());
    Assertions.assertEquals(TermPublication.State.SUBMITTED, proposed.getPublication().getState());
    Assertions.assertEquals(2L, proposed.getPublication().getRevisionId());
    Assertions.assertEquals(1L, proposed.getPublication().getPublishedRevisionId());
    Assertions.assertEquals(2L, proposed.getPublication().getCandidateRevisionId());
    TermDTO visible = live.getTerm(LAKE, "root", null);
    Assertions.assertNull(visible.getDefinition());
    Assertions.assertArrayEquals(new String[] {"old-parent"}, visible.getBroader());
    Assertions.assertArrayEquals(new String[0], visible.getRelated());
    Assertions.assertFalse(JsonUtils.objectMapper().valueToTree(visible).has("publication"));

    GlossaryTermViews filtered =
        new GlossaryTermViews(gated.withTermVisibility(t -> !t.name().equals("next-parent")));
    TermPublication returned =
        gated.returnCandidateToDraft(LAKE, id, proposed.getPublication().getRevisionId());
    String draftToken =
        gated.getTermRevision(LAKE, id, returned.revisionId()).term().revisionToken();
    TermDTO continued =
        filtered.alterTerm(
            LAKE,
            "root",
            draftToken,
            new TermChange[] {
              TermChange.updateDefinition("proposed"),
              TermChange.setStatus(GlossaryTerm.Status.DRAFT)
            });
    Assertions.assertArrayEquals(new String[0], continued.getBroader());
    Assertions.assertEquals(draftToken, continued.getRevisionToken());

    TermDTO draft =
        reviewed.createTerm(
            LAKE,
            TermSpec.builder("new")
                .withStatus(GlossaryTerm.Status.DRAFT)
                .withBroader("old-parent")
                .withRelated("peer")
                .build());
    Assertions.assertEquals(TermPublication.State.DRAFT, draft.getPublication().getState());
    Assertions.assertNull(draft.getPublication().getPublishedRevisionId());
    Assertions.assertEquals(1L, draft.getPublication().getCandidateRevisionId());
    Assertions.assertArrayEquals(new String[] {"old-parent"}, draft.getBroader());
    Assertions.assertArrayEquals(new String[] {"peer"}, draft.getRelated());
    Assertions.assertArrayEquals(new String[0], draft.getNarrower());
  }

  @TestTemplate
  void testNoOpWriteReturnsRelationsOfItsPublishedVersion() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager projectionManager = Mockito.spy(manager);
    GlossaryTermViews views = new GlossaryTermViews(projectionManager);
    TermDTO root = views.createTerm(LAKE, TermSpec.builder("root").build());
    Mockito.verify(projectionManager, Mockito.never()).accessForMetalake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("peer").withRelated("root").build());
    TermDTO noOp =
        views.alterTerm(
            LAKE,
            "root",
            root.getRevisionToken(),
            new TermChange[] {TermChange.updateDefinition(root.getDefinition())});
    Assertions.assertEquals(
        root.getPublication().getRevisionId(), noOp.getPublication().getRevisionId());
    Assertions.assertArrayEquals(root.getRelated(), noOp.getRelated());
    Assertions.assertArrayEquals(
        new String[] {"peer"}, views.getTerm(LAKE, "root", null).getRelated());
  }

  @TestTemplate
  void testDirectedRelationsAndHistory() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity part = manager.createTerm(LAKE, TermSpec.builder("Part").build());
    GlossaryTermEntity whole =
        manager.createTerm(
            LAKE, TermSpec.builder("Whole").withStatus(GlossaryTerm.Status.DEPRECATED).build());
    GlossaryTermEntity other = manager.createTerm(LAKE, TermSpec.builder("Other").build());
    long lake = GlossaryManager.resolveMetalakeId(LAKE);
    GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
    Assertions.assertTrue(edges.add(lake, whole.id(), part.id(), RelationType.CONTAINS));
    Assertions.assertTrue(edges.add(lake, whole.id(), part.id(), RelationType.REPLACED_BY));
    Assertions.assertFalse(edges.add(lake, whole.id(), part.id(), RelationType.REPLACED_BY));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, whole.id(), other.id(), RelationType.REPLACED_BY));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, part.id(), other.id(), RelationType.REPLACED_BY));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, part.id(), whole.id(), RelationType.CONTAINS));
    Assertions.assertTrue(edges.listRelated(lake, whole.id()).isEmpty());
    for (GlossaryManager.Direction reverse :
        List.of(GlossaryManager.Direction.CONTAINED_BY, GlossaryManager.Direction.REPLACES)) {
      Assertions.assertEquals(
          List.of("Whole"),
          manager.listRelations(LAKE, "Part", reverse, false, null).stream()
              .map(GlossaryTermEntity::name)
              .toList());
      Assertions.assertTrue(
          manager
              .withTermVisibility(t -> !t.id().equals(whole.id()))
              .listRelations(LAKE, "Part", reverse, false, null)
              .isEmpty());
    }
    GlossaryTermViews views = new GlossaryTermViews(manager);
    TermDTO saved =
        views.alterTerm(
            LAKE, "Whole", null, new TermChange[] {TermChange.updateDefinition("with edges")});
    manager.alterTerm(LAKE, "Part", TermChange.rename("Renamed part"));
    Assertions.assertArrayEquals(new String[] {"Part"}, saved.getContains());
    Assertions.assertEquals("Part", saved.getReplacedBy());
    Assertions.assertEquals(
        "Renamed part",
        manager
            .listRelations(LAKE, "Whole", GlossaryManager.Direction.CONTAINS, false, null)
            .get(0)
            .name());
    GlossaryManager restricted = manager.withTermVisibility(t -> !t.id().equals(part.id()));
    Assertions.assertTrue(restricted.getTermRevision(LAKE, whole.id(), 2).contains().isEmpty());
    Assertions.assertNull(restricted.getTermRevision(LAKE, whole.id(), 2).replacedBy());
    TermDTO hidden = new GlossaryTermViews(restricted).getTermRevision(LAKE, "Whole", 2);
    Assertions.assertArrayEquals(new String[0], hidden.getContains());
    Assertions.assertNull(hidden.getReplacedBy());
    TermDTO afterRename =
        views.alterTerm(
            LAKE, "Whole", null, new TermChange[] {TermChange.updateDefinition("after rename")});
    Assertions.assertArrayEquals(new String[] {"Renamed part"}, afterRename.getContains());
    Assertions.assertEquals("Renamed part", afterRename.getReplacedBy());
    Assertions.assertTrue(manager.dropTerm(LAKE, "Renamed part"));
    manager.createTerm(LAKE, TermSpec.builder("Part").build());
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "Whole", GlossaryManager.Direction.REPLACED_BY, false, null)
            .isEmpty());
    Assertions.assertEquals(part.id(), manager.getTermRevision(LAKE, whole.id(), 2).replacedBy());
    TermDTO history = views.getTermRevision(LAKE, "Whole", 2);
    Assertions.assertArrayEquals(new String[] {"Part"}, history.getContains());
    Assertions.assertEquals("Part", history.getReplacedBy());
    Assertions.assertEquals(Set.of(), manager.getTermRevision(LAKE, whole.id(), 4).contains());
    Assertions.assertEquals(List.of(4L, 3L, 2L, 1L), manager.listTermRevisions(LAKE, whole.id()));
  }

  @TestTemplate
  void testReplacementAssignmentUsesPublishedStatuses() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity predecessor =
        manager.createTerm(LAKE, TermSpec.builder("Predecessor").build());
    GlossaryTermEntity successor = manager.createTerm(LAKE, TermSpec.builder("Successor").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity pendingSource =
        gated.alterTerm(
            LAKE, predecessor.name(), TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    GlossaryTermEntity pendingTarget =
        gated.alterTerm(
            LAKE, successor.name(), TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    long lake = GlossaryManager.resolveMetalakeId(LAKE);
    GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, predecessor.id(), successor.id(), RelationType.REPLACED_BY));
    Assertions.assertNull(edges.replacement(lake, predecessor.id()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            edges.validateProposedEdge(
                lake,
                predecessor.id(),
                predecessor.id(),
                RelationType.REPLACED_BY,
                GlossaryTerm.Status.DEPRECATED));

    gated.publishCandidate(LAKE, predecessor.id(), pendingSource.publication().revisionId());
    Assertions.assertTrue(
        edges.add(lake, predecessor.id(), successor.id(), RelationType.REPLACED_BY));
    gated.publishCandidate(LAKE, successor.id(), pendingTarget.publication().revisionId());
    GlossaryTermEntity edit =
        gated.alterTerm(LAKE, predecessor.name(), TermChange.updateDefinition("updated"));
    gated.publishCandidate(LAKE, predecessor.id(), edit.publication().revisionId());
    Assertions.assertEquals(successor.id(), edges.replacement(lake, predecessor.id()));
    GlossaryTermEntity other =
        manager.createTerm(
            LAKE, TermSpec.builder("Other").withStatus(GlossaryTerm.Status.DEPRECATED).build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, other.id(), successor.id(), RelationType.REPLACED_BY));
    Assertions.assertNull(edges.replacement(lake, other.id()));
  }

  @TestTemplate
  void testLegacyReapprovalDoesNotReviveAnOldReplacement() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity old = manager.createTerm(LAKE, TermSpec.builder("Old").build());
    GlossaryTermEntity next = manager.createTerm(LAKE, TermSpec.builder("Next").build());
    reapproveWithLegacyReplacement(old, next);
    long lake = GlossaryManager.resolveMetalakeId(LAKE);
    GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
    Assertions.assertEquals(next.id(), edges.replacement(lake, old.id()));
    GlossaryTermViews views = new GlossaryTermViews(manager);
    Assertions.assertNull(views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "Old", GlossaryManager.Direction.REPLACED_BY, false, null)
            .isEmpty());
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "Next", GlossaryManager.Direction.REPLACES, false, null)
            .isEmpty());
    Assertions.assertEquals("Next", views.getTermRevision(LAKE, "Old", 2).getReplacedBy());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity pending =
        gated.alterTerm(
            LAKE,
            "Next",
            TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
            TermChange.setReplacement("Old"));
    Assertions.assertNull(views.getTerm(LAKE, "Next", null).getReplacedBy());
    gated.publishCandidate(LAKE, next.id(), pending.publication().revisionId());
    Assertions.assertEquals("Old", views.getTerm(LAKE, "Next", null).getReplacedBy());
    Assertions.assertNull(views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertEquals(
        List.of("Next"),
        manager.listRelations(LAKE, "Old", GlossaryManager.Direction.REPLACES, false, null).stream()
            .map(GlossaryTermEntity::name)
            .toList());
    manager.alterTerm(LAKE, "Old", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    Assertions.assertNull(edges.replacement(lake, old.id()));
    Assertions.assertNull(views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertEquals("Old", views.getTerm(LAKE, "Next", null).getReplacedBy());
    Assertions.assertEquals("Next", views.getTermRevision(LAKE, "Old", 2).getReplacedBy());
  }

  @TestTemplate
  void testPublishRevalidatesReactivatedReplacement() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity old = manager.createTerm(LAKE, TermSpec.builder("Old").build());
    GlossaryTermEntity next = manager.createTerm(LAKE, TermSpec.builder("Next").build());
    reapproveWithLegacyReplacement(old, next);
    GlossaryManager gated = approvalManager();
    GlossaryTermViews views = new GlossaryTermViews(manager);
    long candidate =
        gated
            .alterTerm(
                LAKE,
                "Old",
                TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
                TermChange.setReplacement("Next"))
            .publication()
            .revisionId();
    manager.alterTerm(
        LAKE,
        "Next",
        TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
        TermChange.setReplacement("Old"));

    IllegalArgumentException failure =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> gated.publishCandidate(LAKE, old.id(), candidate));
    Assertions.assertTrue(failure.getMessage().contains("approved successor"));
    GlossaryManager restricted = gated.withTermVisibility(term -> !term.id().equals(next.id()));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> restricted.publishCandidate(LAKE, old.id(), candidate));
    Assertions.assertEquals(GlossaryTerm.Status.APPROVED, manager.getTerm(LAKE, "Old").status());
    Assertions.assertNull(views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertEquals("Old", views.getTerm(LAKE, "Next", null).getReplacedBy());
    Assertions.assertEquals("Next", views.getTermRevision(LAKE, "Old", 2).getReplacedBy());
    Assertions.assertEquals(
        TermPublication.State.SUBMITTED,
        gated.getTermRevision(LAKE, old.id(), candidate).term().publication().state());

    manager.alterTerm(LAKE, "Next", TermChange.setStatus(GlossaryTerm.Status.APPROVED));
    gated.publishCandidate(LAKE, old.id(), candidate);
    Assertions.assertEquals("Next", views.getTerm(LAKE, "Old", null).getReplacedBy());
    Assertions.assertNull(views.getTerm(LAKE, "Next", null).getReplacedBy());
  }

  @TestTemplate
  void testReapprovalClearsOnlyTheOutgoingReplacement() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity first =
        manager.createTerm(
            LAKE, TermSpec.builder("First").withStatus(GlossaryTerm.Status.DEPRECATED).build());
    GlossaryTermEntity second =
        manager.createTerm(
            LAKE, TermSpec.builder("Second").withStatus(GlossaryTerm.Status.DRAFT).build());
    GlossaryTermEntity third = manager.createTerm(LAKE, TermSpec.builder("Third").build());
    long lake = GlossaryManager.resolveMetalakeId(LAKE);
    GlossaryTermRelService edges = GlossaryTermRelService.getInstance();
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> edges.add(lake, first.id(), second.id(), RelationType.REPLACED_BY));
    manager.alterTerm(LAKE, "Second", TermChange.setStatus(GlossaryTerm.Status.APPROVED));
    Assertions.assertTrue(edges.add(lake, first.id(), second.id(), RelationType.REPLACED_BY));
    manager.alterTerm(LAKE, "Second", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    edges.add(lake, second.id(), third.id(), RelationType.REPLACED_BY);
    manager.alterTerm(LAKE, "Third", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    Assertions.assertEquals(second.id(), edges.replacement(lake, first.id()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.alterTerm(LAKE, "First", TermChange.setReplacement("Second")));
    manager.alterTerm(LAKE, "First", TermChange.setStatus(GlossaryTerm.Status.APPROVED));
    Assertions.assertNull(edges.replacement(lake, first.id()));
    Assertions.assertTrue(
        manager
            .listRelations(LAKE, "Second", GlossaryManager.Direction.REPLACES, false, null)
            .isEmpty());
    Assertions.assertEquals(third.id(), edges.replacement(lake, second.id()));
    Assertions.assertTrue(edges.add(lake, third.id(), first.id(), RelationType.REPLACED_BY));
  }

  @TestTemplate
  void testCandidatePublicationAndHistory() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity parent = manager.createTerm(LAKE, TermSpec.builder("parent").build());
    Assertions.assertEquals(TermPublication.State.PUBLISHED, parent.publication().state());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            gated.createTerm(
                LAKE, TermSpec.builder("child").withStatus(GlossaryTerm.Status.APPROVED).build()));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            gated.createTerm(
                LAKE,
                TermSpec.builder("retired").withStatus(GlossaryTerm.Status.DEPRECATED).build()));
    GlossaryTermEntity child =
        gated.createTerm(
            LAKE, TermSpec.builder("child").withDefinition("one").withBroader("parent").build());
    long id = child.id();
    Assertions.assertEquals(TermPublication.State.SUBMITTED, child.publication().state());
    Assertions.assertNull(child.publication().publishedRevisionId());
    Assertions.assertEquals(GlossaryTerm.Status.DRAFT, child.status());
    Assertions.assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "child"));
    Assertions.assertThrows(ForbiddenException.class, () -> manager.publishCandidate(LAKE, id, 1));
    Assertions.assertEquals(Set.of(parent.id()), gated.getTermRevision(LAKE, id, 1).broader());
    gated.publishCandidate(LAKE, id, 1);
    Assertions.assertEquals(id, manager.getTerm(LAKE, "child").id());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> gated.alterTerm(LAKE, "child", TermChange.setStatus(GlossaryTerm.Status.APPROVED)));
    GlossaryTermEntity v2 =
        gated.alterTerm(
            LAKE, "child", TermChange.updateDefinition("two"), TermChange.removeBroader("parent"));
    Assertions.assertEquals(1L, v2.publication().publishedRevisionId());
    Assertions.assertEquals(Set.of(), gated.getTermRevision(LAKE, id, 2).broader());
    Assertions.assertEquals("one", manager.getTerm(LAKE, "child").definition());
    GlossaryTermEntity v3 = gated.alterTerm(LAKE, "child", TermChange.updateDefinition("three"));
    Assertions.assertNotEquals(v2.revisionToken(), v3.revisionToken());
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.publishCandidate(LAKE, id, 2));
    Assertions.assertEquals(
        TermPublication.State.SUPERSEDED,
        gated.getTermRevision(LAKE, id, 2).term().publication().state());
    gated.rejectCandidate(LAKE, id, 3);
    Assertions.assertEquals("one", manager.getTerm(LAKE, "child").definition());
    gated.alterTerm(
        LAKE, "child", TermChange.rename("renamed"), TermChange.removeBroader("parent"));
    gated.publishCandidate(LAKE, id, 4);
    Assertions.assertEquals(id, manager.getTerm(LAKE, "renamed").id());
    Assertions.assertEquals("child", gated.getTermRevision(LAKE, id, 1).term().name());
    Assertions.assertEquals(List.of(4L, 3L, 2L, 1L), gated.listTermRevisions(LAKE, id));
    manager.dropTerm(LAKE, "parent");
    Assertions.assertEquals(Set.of(parent.id()), gated.getTermRevision(LAKE, id, 1).broader());
    GlossaryTermEntity draft =
        gated.createTerm(
            LAKE, TermSpec.builder("draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertEquals(TermPublication.State.DRAFT, draft.publication().state());
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.publishCandidate(LAKE, draft.id(), 1));
    GlossaryTermEntity revised =
        gated.alterTerm(
            LAKE,
            "draft",
            draft.revisionToken(),
            TermChange.updateDefinition("saved"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertEquals(TermPublication.State.DRAFT, revised.publication().state());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            gated.alterTerm(
                LAKE, "draft", draft.revisionToken(), TermChange.updateDefinition("stale")));
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.submitDraft(LAKE, draft.id(), 1));
    gated.submitDraft(LAKE, draft.id(), 2);
    gated.publishCandidate(LAKE, draft.id(), 3);
    Assertions.assertEquals("saved", manager.getTerm(LAKE, "draft").definition());
    Assertions.assertEquals(GlossaryTerm.Status.APPROVED, manager.getTerm(LAKE, "draft").status());
  }

  @TestTemplate
  void testSubmittingDraftPreservesDeprecatedStatus() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity live =
        manager.createTerm(
            LAKE,
            TermSpec.builder("retired")
                .withStatus(GlossaryTerm.Status.DEPRECATED)
                .withDefinition("original")
                .build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity draft =
        gated.alterTerm(
            LAKE,
            live.name(),
            TermChange.updateDefinition("revised"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertEquals(GlossaryTerm.Status.DRAFT, draft.status());
    TermPublication submitted =
        gated.submitDraft(LAKE, live.id(), draft.publication().revisionId());
    Assertions.assertEquals(TermPublication.State.SUBMITTED, submitted.state());
    Assertions.assertEquals("original", manager.getTerm(LAKE, live.name()).definition());
    gated.publishCandidate(LAKE, live.id(), submitted.revisionId());
    GlossaryTermEntity published = manager.getTerm(LAKE, live.name());
    Assertions.assertEquals(GlossaryTerm.Status.DEPRECATED, published.status());
    Assertions.assertEquals("revised", published.definition());
    Assertions.assertEquals(
        GlossaryTerm.Status.DEPRECATED,
        gated.getTermRevision(LAKE, live.id(), submitted.revisionId()).term().status());
  }

  @TestTemplate
  void testContinuingDraftPreservesProposedDeprecation() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    for (GlossaryTerm.Status status :
        List.of(GlossaryTerm.Status.DEPRECATED, GlossaryTerm.Status.APPROVED)) {
      GlossaryTermEntity live =
          manager.createTerm(LAKE, TermSpec.builder(status.name()).withStatus(status).build());
      GlossaryTermEntity draft =
          gated.alterTerm(
              LAKE,
              live.name(),
              TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
              TermChange.setStatus(GlossaryTerm.Status.DRAFT));
      GlossaryTermEntity submitted =
          gated.alterTerm(
              LAKE, live.name(), draft.revisionToken(), TermChange.updateDefinition("revised"));
      Assertions.assertEquals(TermPublication.State.SUBMITTED, submitted.publication().state());
      Assertions.assertEquals(status, manager.getTerm(LAKE, live.name()).status());
      gated.publishCandidate(LAKE, live.id(), submitted.publication().revisionId());
      GlossaryTermEntity published = manager.getTerm(LAKE, live.name());
      Assertions.assertEquals(GlossaryTerm.Status.DEPRECATED, published.status());
      Assertions.assertEquals("revised", published.definition());
    }
  }

  @TestTemplate
  void testHistoryStatusFilterHidesPendingDrafts() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity live = manager.createTerm(LAKE, TermSpec.builder("published").build());
    GlossaryManager gated = approvalManager();
    GlossaryManager approvedOnly =
        gated.withTermVisibility(term -> term.status() == GlossaryTerm.Status.APPROVED);
    GlossaryTermEntity draft =
        gated.alterTerm(LAKE, live.name(), TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    long draftVersion = draft.publication().revisionId();
    Assertions.assertEquals(
        List.of(live.publication().revisionId()), approvedOnly.listTermRevisions(LAKE, live.id()));
    Assertions.assertNull(
        new GlossaryTermViews(approvedOnly)
            .getTermRevision(LAKE, live.name(), live.publication().revisionId())
            .getPublication()
            .getCandidateRevisionId());
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> approvedOnly.getTermRevision(LAKE, live.id(), draftVersion));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> approvedOnly.submitDraft(LAKE, live.id(), draftVersion));
    GlossaryTermViews requiresVisibleCandidate =
        new GlossaryTermViews(
            gated.withTermVisibility(
                term ->
                    term.publication() == null
                        || (term.status() == GlossaryTerm.Status.APPROVED
                            && term.publication().candidateRevisionId() != null)));
    Assertions.assertArrayEquals(
        new long[0], requiresVisibleCandidate.listTermRevisions(LAKE, live.name(), null, 10));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            requiresVisibleCandidate.getTermRevision(
                LAKE, live.name(), live.publication().revisionId()));
    TermPublication submitted = gated.submitDraft(LAKE, live.id(), draftVersion);
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> approvedOnly.getTermRevision(LAKE, live.id(), submitted.revisionId()));
    gated.publishCandidate(LAKE, live.id(), submitted.revisionId());
    Assertions.assertEquals(
        List.of(submitted.revisionId(), live.publication().revisionId()),
        approvedOnly.listTermRevisions(LAKE, live.id()));
    Assertions.assertEquals(
        GlossaryTerm.Status.APPROVED,
        approvedOnly.getTermRevision(LAKE, live.id(), submitted.revisionId()).term().status());

    GlossaryManager draftsOnly =
        gated.withTermVisibility(term -> term.status() == GlossaryTerm.Status.DRAFT);
    GlossaryTermEntity liveDraft =
        manager.createTerm(
            LAKE, TermSpec.builder("draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    GlossaryTermEntity saved =
        draftsOnly.alterTerm(
            LAKE, liveDraft.name(), TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    GlossaryTermEntity revised =
        draftsOnly.alterTerm(
            LAKE,
            liveDraft.name(),
            saved.revisionToken(),
            TermChange.updateDefinition("revised"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertEquals(
        "revised",
        draftsOnly
            .getTermRevision(LAKE, liveDraft.id(), revised.publication().revisionId())
            .term()
            .definition());
  }

  @TestTemplate
  void testSubmittingOlderDraftSnapshotsUsesLiveStatus() throws IOException {
    long lakeId = createAndInsertMakeLake(LAKE).id();
    GlossaryManager gated = approvalManager();
    for (String name : List.of("submit", "continue")) {
      GlossaryTermEntity live =
          manager.createTerm(
              LAKE, TermSpec.builder(name).withStatus(GlossaryTerm.Status.DEPRECATED).build());
      // Older snapshots persisted the private DRAFT status over the proposed definition status.
      GlossaryTermEntity oldDraft =
          TermEdits.apply(
              live, new TermChange[] {TermChange.setStatus(GlossaryTerm.Status.DRAFT)}, false);
      TermPublication draft =
          GlossaryTermMetaService.getInstance()
              .withLockedTerm(
                  live.nameIdentifier(),
                  false,
                  ignored ->
                      GlossaryTermRevisions.recordTermRevision(
                          lakeId,
                          GlossaryTermRevisions.captureSnapshot(
                              lakeId, oldDraft, Set.of(), Set.of(), Set.of()),
                          live.version(),
                          TermPublication.State.DRAFT,
                          null));
      TermPublication submitted;
      if (name.equals("submit")) {
        submitted = gated.submitDraft(LAKE, live.id(), draft.revisionId());
      } else {
        String token =
            gated.getTermRevision(LAKE, live.id(), draft.revisionId()).term().revisionToken();
        submitted =
            gated.alterTerm(LAKE, name, token, TermChange.updateDefinition("edited")).publication();
      }
      gated.publishCandidate(LAKE, live.id(), submitted.revisionId());
      Assertions.assertEquals(GlossaryTerm.Status.DEPRECATED, manager.getTerm(LAKE, name).status());
    }
  }

  @TestTemplate
  void testLegacyTermAndRolledBackPublication() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity legacy =
        TermEdits.create(
            ids.incrementAndGet(),
            NamespaceUtil.ofGlossaryTerm(LAKE),
            TermSpec.builder("legacy").withDefinition("original").build());
    GlossaryTermMetaService.getInstance().insert(legacy, false);
    GlossaryManager gated = approvalManager();
    Assertions.assertEquals(List.of(1L), gated.listTermRevisions(LAKE, legacy.id()));
    GlossaryTermEntity staged =
        gated.alterTerm(LAKE, "legacy", TermChange.updateDefinition("pending"));
    long candidate = staged.publication().revisionId();
    Assertions.assertThrows(
        IllegalStateException.class,
        () ->
            SessionUtils.doWithCommit(
                OwnerMetaMapper.class,
                ignored -> {
                  gated.publishCandidate(LAKE, legacy.id(), candidate);
                  throw new IllegalStateException("roll back enclosing transaction");
                }));
    Assertions.assertEquals("original", manager.getTerm(LAKE, "legacy").definition());
    TermPublication state =
        gated.getTermRevision(LAKE, legacy.id(), candidate).term().publication();
    Assertions.assertEquals(TermPublication.State.SUBMITTED, state.state());
    Assertions.assertEquals(1L, state.publishedRevisionId());
    gated.publishCandidate(LAKE, legacy.id(), candidate);
    Assertions.assertEquals("pending", manager.getTerm(LAKE, "legacy").definition());
  }

  @TestTemplate
  void testCandidateTokenContinuesPendingEditsAndPaginatesHistory() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity term =
        manager.createTerm(LAKE, TermSpec.builder("Child").withDefinition("live").build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity first =
        gated.alterTerm(
            LAKE,
            "Child",
            TermChange.updateDefinition("pending"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    String token =
        gated
            .getTermRevision(LAKE, term.id(), first.publication().revisionId())
            .term()
            .revisionToken();
    GlossaryTermEntity next =
        gated.alterTerm(LAKE, "Child", token, TermChange.setProperty("x", "y"));
    Assertions.assertEquals("pending", next.definition());
    Assertions.assertEquals("live", manager.getTerm(LAKE, "Child").definition());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.alterTerm(LAKE, "Child", token, TermChange.updateDefinition("stale")));
    gated.publishCandidate(LAKE, term.id(), next.publication().revisionId());
    Assertions.assertEquals("pending", manager.getTerm(LAKE, "Child").definition());
    Assertions.assertEquals("y", manager.getTerm(LAKE, "Child").properties().get("x"));
    for (GlossaryManager reader : List.of(gated, gated.withTermVisibility(ignored -> true))) {
      Assertions.assertEquals(List.of(3L, 2L), reader.listTermRevisions(LAKE, term.id(), null, 2));
      Assertions.assertEquals(List.of(1L), reader.listTermRevisions(LAKE, term.id(), 2L, 2));
      Assertions.assertTrue(reader.listTermRevisions(LAKE, term.id(), 1L, 2).isEmpty());
    }
  }

  @TestTemplate
  void testCandidateConflictsDoNotSupersedeSavedDraft() throws IOException {
    createAndInsertMakeLake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("taken").withSourceRef("crm:1").build());
    GlossaryTermEntity live =
        manager.createTerm(
            LAKE, TermSpec.builder("editable").withStatus(GlossaryTerm.Status.DRAFT).build());
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity draft =
        gated.alterTerm(LAKE, "editable", TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertEquals(
        gated
            .getTermRevision(LAKE, live.id(), draft.publication().revisionId())
            .term()
            .revisionToken(),
        draft.revisionToken());
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () -> gated.alterTerm(LAKE, "editable", TermChange.rename("TAKEN")));
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () -> gated.alterTerm(LAKE, "editable", TermChange.setSourceRef("crm:1")));
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () -> gated.createTerm(LAKE, TermSpec.builder("other").withSourceRef("crm:1").build()));
    Assertions.assertEquals(
        "new",
        gated
            .alterTerm(LAKE, "editable", draft.revisionToken(), TermChange.updateDefinition("new"))
            .definition());
  }

  @TestTemplate
  void testHiddenRenamedEndpointIsNotDisclosedByCandidateRemoval() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    manager.createTerm(LAKE, TermSpec.builder("parent").build());
    gated.createTerm(
        LAKE,
        TermSpec.builder("child")
            .withBroader("parent")
            .withStatus(GlossaryTerm.Status.DRAFT)
            .build());
    manager.alterTerm(LAKE, "parent", TermChange.rename("private-name"));
    GlossaryManager restricted =
        gated.withTermVisibility(term -> !term.name().equals("private-name"));
    NoSuchTermException missing =
        Assertions.assertThrows(
            NoSuchTermException.class,
            () -> restricted.alterTerm(LAKE, "child", TermChange.removeBroader("parent")));
    Assertions.assertFalse(missing.getMessage().contains("private-name"));
  }

  @TestTemplate
  void testRemoveDeletedAndRecreatedCandidateReferences() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    manager.createTerm(LAKE, TermSpec.builder("parent").build());
    manager.createTerm(LAKE, TermSpec.builder("peer").build());
    GlossaryTermEntity child =
        gated.createTerm(
            LAKE, TermSpec.builder("child").withBroader("parent").withRelated("peer").build());
    manager.dropTerm(LAKE, "parent");
    manager.createTerm(LAKE, TermSpec.builder("parent").build());
    Assertions.assertThrows(
        NoSuchTermException.class, () -> gated.publishCandidate(LAKE, child.id(), 1));
    TermDTO submitted = new GlossaryTermViews(gated).getTermRevision(LAKE, "child", 1);
    Assertions.assertArrayEquals(new String[] {"parent"}, submitted.getBroader());
    Assertions.assertEquals(TermPublication.State.SUBMITTED, submitted.getPublication().getState());
    Assertions.assertNull(submitted.getPublication().getPublishedRevisionId());
    Assertions.assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "child"));
    GlossaryTermEntity draft = returnToDraft(gated, child);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            gated.alterTerm(LAKE, "child", draft.revisionToken(), TermChange.addBroader("parent")));
    GlossaryTermEntity addThenRemove =
        gated.alterTerm(
            LAKE,
            "child",
            draft.revisionToken(),
            TermChange.addBroader("parent"),
            TermChange.removeBroader("parent"),
            TermChange.removeBroader("parent"),
            TermChange.updateDefinition("still points to original"));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () -> gated.publishCandidate(LAKE, child.id(), addThenRemove.publication().revisionId()));
    GlossaryTermEntity repairDraft = returnToDraft(gated, addThenRemove);
    manager.dropTerm(LAKE, "peer");
    GlossaryTermEntity repaired =
        gated.alterTerm(
            LAKE,
            "child",
            repairDraft.revisionToken(),
            TermChange.removeBroader("parent"),
            TermChange.removeRelated("peer"),
            TermChange.removeRelated("peer"));
    gated.publishCandidate(LAKE, child.id(), repaired.publication().revisionId());
    Assertions.assertTrue(
        gated
            .listRelations(LAKE, "child", GlossaryManager.Direction.RELATED, false, null)
            .isEmpty());
    Assertions.assertTrue(
        gated
            .listRelations(LAKE, "child", GlossaryManager.Direction.BROADER, false, null)
            .isEmpty());
  }

  @TestTemplate
  void testNamedVersionSnapshotsAndIdentityReuse() throws IOException {
    createAndInsertMakeLake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("Parent").build());
    manager.createTerm(LAKE, TermSpec.builder("Child").withBroader("Parent").build());
    manager.alterTerm(LAKE, "Parent", TermChange.rename("Renamed parent"));
    manager.alterTerm(LAKE, "Child", TermChange.rename("Renamed child"));
    GlossaryTermViews views = new GlossaryTermViews(manager);
    TermDTO old = views.getTermRevision(LAKE, "RENAMED CHILD", 1);
    Assertions.assertEquals("Child", old.getName());
    Assertions.assertArrayEquals(new String[] {"Parent"}, old.getBroader());
    Assertions.assertArrayEquals(
        new long[] {2, 1}, views.listTermRevisions(LAKE, "Renamed child", null, 100));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> views.getTermRevision(LAKE, "Child", 1));
    manager.createTerm(LAKE, TermSpec.builder("Child").build());
    Assertions.assertArrayEquals(new long[] {1}, views.listTermRevisions(LAKE, "Child", null, 100));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> views.getTermRevision(LAKE, "Child", 2));
  }

  @TestTemplate
  void testHistoryWithoutSavedEndpointNames() throws IOException {
    createAndInsertMakeLake(LAKE);
    manager.createTerm(LAKE, TermSpec.builder("Parent").build());
    GlossaryTermEntity child =
        manager.createTerm(LAKE, TermSpec.builder("Child").withBroader("Parent").build());
    GlossaryTermRevisionMapper.Revision row =
        SessionUtils.getWithoutCommit(
            GlossaryTermRevisionMapper.class,
            m -> m.getRevisionByTermIdAndRevisionId(child.id(), 1));
    ObjectNode legacy = (ObjectNode) JsonUtils.anyFieldMapper().readTree(row.getSnapshot());
    legacy.remove("referenceNames");
    SessionUtils.doWithCommit(
        GlossaryTermRevisionMapper.class,
        m -> m.freezeLegacySnapshot(child.id(), 1L, legacy.toString()));
    manager.alterTerm(LAKE, "Parent", TermChange.rename("Current parent"));
    GlossaryTermViews views = new GlossaryTermViews(manager);
    TermDTO snapshot = views.getTermRevision(LAKE, "Child", 1);
    Assertions.assertArrayEquals(new String[] {"Current parent"}, snapshot.getBroader());
    manager.dropTerm(LAKE, "Current parent");
    manager.createTerm(LAKE, TermSpec.builder("Parent").build());
    Assertions.assertArrayEquals(
        new String[0], views.getTermRevision(LAKE, "Child", 1).getBroader());
  }

  @TestTemplate
  void testDeletedRelationTargetAndMissingMetalakeHistory() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    GlossaryTermEntity parent = manager.createTerm(LAKE, TermSpec.builder("parent").build());
    GlossaryTermEntity child =
        gated.createTerm(LAKE, TermSpec.builder("child").withBroader(parent.name()).build());
    manager.dropTerm(LAKE, parent.name());
    Assertions.assertThrows(
        NoSuchTermException.class, () -> gated.publishCandidate(LAKE, child.id(), 1));
    Assertions.assertThrows(
        NoSuchMetalakeException.class, () -> gated.listTermRevisions("no_such_lake", 1L));
    Assertions.assertThrows(
        NoSuchMetalakeException.class, () -> gated.getTermRevision("no_such_lake", 1L, 1L));
    TermPublication p1 = new TermPublication(1L, 2L, TermPublication.State.SUBMITTED, 1L, 2L);
    TermPublication p2 = new TermPublication(1L, 2L, TermPublication.State.SUBMITTED, 1L, 2L);
    Assertions.assertEquals(p1, p2);
    Assertions.assertEquals(p1.hashCode(), p2.hashCode());
    Assertions.assertTrue(p1.toString().contains("SUBMITTED"));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> new TermPublication(1L, 1L, null, null, null));
  }

  @TestTemplate
  void testCandidateStatusPromotionSelfRefStaleRelatedAndDroppedLiveTerm() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();

    // Editing a live DRAFT term under approval policy without setStatus(DRAFT) submits APPROVED.
    GlossaryTermEntity liveDraft =
        manager.createTerm(
            LAKE, TermSpec.builder("liveDraft").withStatus(GlossaryTerm.Status.DRAFT).build());
    GlossaryTermEntity submittedFromLiveDraft =
        gated.alterTerm(LAKE, "liveDraft", TermChange.updateDefinition("ready"));
    Assertions.assertEquals(
        TermPublication.State.SUBMITTED, submittedFromLiveDraft.publication().state());
    gated.publishCandidate(LAKE, liveDraft.id(), submittedFromLiveDraft.publication().revisionId());
    GlossaryTermEntity publishedLiveDraft = manager.getTerm(LAKE, "liveDraft");
    Assertions.assertEquals(GlossaryTerm.Status.APPROVED, publishedLiveDraft.status());
    Assertions.assertEquals("ready", publishedLiveDraft.definition());

    // Unpublished candidate rejects DEPRECATED and self-reference with IllegalArgumentException.
    GlossaryTermEntity unpublished =
        gated.createTerm(
            LAKE, TermSpec.builder("unpublished").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            gated.alterTerm(
                LAKE, "unpublished", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED)));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> gated.alterTerm(LAKE, "unpublished", TermChange.addBroader("unpublished")));
    Assertions.assertEquals(
        TermPublication.State.DRAFT,
        gated.getTermRevision(LAKE, unpublished.id(), 1).term().publication().state());

    // Submitted content stays frozen even if a peer changes a symmetric RELATED edge.
    GlossaryTermEntity root = manager.createTerm(LAKE, TermSpec.builder("root").build());
    GlossaryTermEntity cand = gated.alterTerm(LAKE, "root", TermChange.updateDefinition("pending"));
    manager.createTerm(LAKE, TermSpec.builder("neighbor").withRelated("root").build());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            gated.alterTerm(LAKE, "root", cand.revisionToken(), TermChange.setProperty("a", "b")));
    Assertions.assertEquals(List.of(2L, 1L), gated.listTermRevisions(LAKE, root.id()));

    // Editing or submitting a saved draft fails if a peer changed a symmetric RELATED edge.
    GlossaryTermEntity draftRoot = manager.createTerm(LAKE, TermSpec.builder("draftRoot").build());
    GlossaryTermEntity savedDraft =
        gated.alterTerm(
            LAKE,
            "draftRoot",
            TermChange.updateDefinition("drafted"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    manager.createTerm(LAKE, TermSpec.builder("peerOfDraft").withRelated("draftRoot").build());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            gated.alterTerm(
                LAKE, "draftRoot", savedDraft.revisionToken(), TermChange.setProperty("a", "b")));
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () -> gated.submitDraft(LAKE, draftRoot.id(), savedDraft.publication().revisionId()));
    Assertions.assertEquals(
        TermPublication.State.DRAFT,
        gated
            .getTermRevision(LAKE, draftRoot.id(), savedDraft.publication().revisionId())
            .term()
            .publication()
            .state());

    // Proposing and publishing DEPRECATED on an existing published term succeeds.
    GlossaryTermEntity deprecateCand =
        gated.alterTerm(LAKE, "draftRoot", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    gated.publishCandidate(LAKE, draftRoot.id(), deprecateCand.publication().revisionId());
    Assertions.assertEquals(
        GlossaryTerm.Status.DEPRECATED, manager.getTerm(LAKE, "draftRoot").status());

    // Dropping a term records a new published snapshot on surviving terms without the removed edge.
    GlossaryTermEntity dropParent =
        manager.createTerm(LAKE, TermSpec.builder("dropParent").build());
    GlossaryTermEntity dropChild =
        manager.createTerm(LAKE, TermSpec.builder("dropChild").withBroader("dropParent").build());
    Assertions.assertTrue(manager.dropTerm(LAKE, "dropParent"));
    Assertions.assertEquals(List.of(2L, 1L), manager.listTermRevisions(LAKE, dropChild.id()));
    Assertions.assertEquals(
        Set.of(dropParent.id()), manager.getTermRevision(LAKE, dropChild.id(), 1).broader());
    Assertions.assertTrue(manager.getTermRevision(LAKE, dropChild.id(), 2).broader().isEmpty());

    // Direct deletion of the approved term is rejected; dropping live term while disabled hides its
    // candidate without blaming a referenced term.
    Assertions.assertThrows(ForbiddenException.class, () -> gated.dropTerm(LAKE, "root"));
    Assertions.assertTrue(manager.dropTerm(LAKE, "root"));
    NoSuchTermException missingOnReject =
        Assertions.assertThrows(
            NoSuchTermException.class, () -> gated.rejectCandidate(LAKE, root.id(), 2));
    Assertions.assertFalse(missingOnReject.getMessage().contains("Referenced term"));
    NoSuchTermException missingOnPublish =
        Assertions.assertThrows(
            NoSuchTermException.class, () -> gated.publishCandidate(LAKE, root.id(), 2));
    Assertions.assertFalse(missingOnPublish.getMessage().contains("Referenced term"));
  }

  @TestTemplate
  void testMissingParentMakesTermAbsent() {
    TermChange change = TermChange.updateDefinition("new");
    Assertions.assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, "term"));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> manager.alterTerm(LAKE, "term", change));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> manager.alterTerm(LAKE, "term", "bad", change));
    Assertions.assertFalse(manager.dropTerm(LAKE, "term"));
  }

  @TestTemplate
  void testListDistinguishesMissingAndEmptyMetalake() throws IOException {
    NoSuchMetalakeException missing =
        Assertions.assertThrows(NoSuchMetalakeException.class, () -> manager.listTerms(LAKE));
    Assertions.assertTrue(missing.getMessage().contains(LAKE));
    Assertions.assertInstanceOf(NoSuchEntityException.class, missing.getCause());

    createAndInsertMakeLake(LAKE);
    Assertions.assertTrue(manager.listTerms(LAKE).isEmpty());
  }

  @TestTemplate
  void testCreateRequiresExistingMetalake() {
    for (TermSpec spec :
        List.of(
            TermSpec.builder("term").build(),
            TermSpec.builder("term").withBroader("parent").withRelated("peer").build())) {
      NoSuchMetalakeException missing =
          Assertions.assertThrows(
              NoSuchMetalakeException.class, () -> manager.createTerm(LAKE, spec));
      Assertions.assertTrue(missing.getMessage().contains(LAKE));
      Assertions.assertInstanceOf(NoSuchEntityException.class, missing.getCause());
    }
  }

  @TestTemplate
  void testDeferredDeletionUsesLiveStatus() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryManager gated = approvalManager();
    manager.createTerm(LAKE, TermSpec.builder("Live").build());
    gated.alterTerm(LAKE, "Live", TermChange.setStatus(GlossaryTerm.Status.DRAFT));
    Assertions.assertThrows(ForbiddenException.class, () -> gated.dropTerm(LAKE, "Live"));
    GlossaryTermEntity deprecation =
        gated.alterTerm(LAKE, "Live", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED));
    gated.publishCandidate(LAKE, deprecation.id(), deprecation.publication().revisionId());
    Assertions.assertTrue(gated.dropTerm(LAKE, "Live"));
    manager.createTerm(
        LAKE, TermSpec.builder("Live draft").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertTrue(gated.dropTerm(LAKE, "Live draft"));
    GlossaryTermEntity draft =
        gated.createTerm(
            LAKE, TermSpec.builder("Private").withStatus(GlossaryTerm.Status.DRAFT).build());
    Assertions.assertTrue(gated.dropTerm(LAKE, "Private"));
    Assertions.assertFalse(gated.dropTerm(LAKE, "Private"));
    GlossaryTermEntity submitted = gated.createTerm(LAKE, TermSpec.builder("Submitted").build());
    Assertions.assertTrue(gated.dropTerm(LAKE, "Submitted"));
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> gated.publishCandidate(LAKE, submitted.id(), 1));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> gated.getTermRevision(LAKE, draft.id(), 1));
    Assertions.assertNotEquals(
        draft.id(), manager.createTerm(LAKE, TermSpec.builder("Private").build()).id());
  }

  @TestTemplate
  void testCreateOwnerAndDropInEveryStatus() throws IOException {
    long lakeId = createAndInsertMakeLake(LAKE).id();
    String user = PrincipalUtils.getCurrentUserName();
    backend.insert(
        createUserEntity(90L, AuthorizationUtils.ofUserNamespace(LAKE), user, AUDIT_INFO), false);
    GlossaryManager owned = managerForMetalakeOwner();
    GlossaryTermEntity neighbor = manager.createTerm(LAKE, TermSpec.builder("neighbor").build());
    for (GlossaryTerm.Status status : GlossaryTerm.Status.values()) {
      GlossaryTermEntity term =
          owned.createTerm(
              LAKE, TermSpec.builder("a.b/c").withStatus(status).withSynonyms("alias").build());
      Assertions.assertEquals(status, term.status());
      Assertions.assertEquals(
          user,
          OwnerMetaService.getInstance()
              .getOwner(term.nameIdentifier(), EntityType.GLOSSARY_TERM)
              .map(UserEntity.class::cast)
              .orElseThrow()
              .name());
      GlossaryTermRelService relations = GlossaryTermRelService.getInstance();
      relations.add(lakeId, term.id(), neighbor.id(), RelationType.RELATED);
      GlossaryTermEntity renamed =
          owned.alterTerm(LAKE, term.name(), TermChange.rename("new.name"));
      Assertions.assertEquals(term.id(), renamed.id());
      Assertions.assertEquals(Set.of(neighbor.id()), relations.listRelated(lakeId, term.id()));
      Assertions.assertTrue(owned.dropTerm(LAKE, renamed.name()));
      // Looking up the retired term by name would also hide a leaked owner relation.
      Assertions.assertNull(
          SessionUtils.getWithoutCommit(
              OwnerMetaMapper.class,
              mapper ->
                  mapper.selectOwnerByMetadataObjectIdAndType(
                      term.id(), EntityType.GLOSSARY_TERM.name())));
      Assertions.assertFalse(owned.dropTerm(LAKE, renamed.name()));
      Assertions.assertTrue(relations.listRelated(lakeId, neighbor.id()).isEmpty());
    }
    Assertions.assertEquals(1, manager.listTerms(LAKE).size());
  }

  @TestTemplate
  void testCreatorOwnershipRollsBackAndFollowsNewIdentity() throws Exception {
    createAndInsertMakeLake(LAKE);
    GlossaryManager owned = managerForMetalakeOwner();
    TermSpec spec =
        TermSpec.builder("Account").withSynonyms("client").withSourceRef("import:1").build();
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> PrincipalUtils.doAs(new UserPrincipal("alice"), () -> owned.createTerm(LAKE, spec)));
    GlossaryManager gated = new GlossaryManager(ids::incrementAndGet, true, lake -> true);
    Assertions.assertThrows(
        NoSuchEntityException.class,
        () -> PrincipalUtils.doAs(new UserPrincipal("alice"), () -> gated.createTerm(LAKE, spec)));
    Assertions.assertTrue(owned.listTerms(LAKE).isEmpty());

    for (String user : List.of("alice", "bob")) {
      backend.insert(
          createUserEntity(
              ids.incrementAndGet(), AuthorizationUtils.ofUserNamespace(LAKE), user, AUDIT_INFO),
          false);
      GlossaryTermEntity term =
          PrincipalUtils.doAs(new UserPrincipal(user), () -> owned.createTerm(LAKE, spec));
      Assertions.assertEquals(
          user,
          OwnerMetaService.getInstance()
              .getOwner(term.nameIdentifier(), EntityType.GLOSSARY_TERM)
              .map(UserEntity.class::cast)
              .orElseThrow()
              .name());
      Assertions.assertTrue(owned.dropTerm(LAKE, term.name()));
      Assertions.assertNull(
          SessionUtils.getWithoutCommit(
              OwnerMetaMapper.class,
              mapper ->
                  mapper.selectOwnerByMetadataObjectIdAndType(
                      term.id(), EntityType.GLOSSARY_TERM.name())));
    }
  }

  @TestTemplate
  void testReservedNameCannotBeCreatedOrRenamed() throws IOException {
    createAndInsertMakeLake(LAKE);
    String user = PrincipalUtils.getCurrentUserName();
    backend.insert(
        createUserEntity(90L, AuthorizationUtils.ofUserNamespace(LAKE), user, AUDIT_INFO), false);
    for (boolean authorization : List.of(false, true)) {
      GlossaryManager scoped = authorization ? managerForMetalakeOwner() : manager;
      String name = authorization ? "owned" : "unowned";
      GlossaryTermEntity term = scoped.createTerm(LAKE, TermSpec.builder(name).build());
      for (String reserved : List.of(" * ", ".", " .. ")) {
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> scoped.createTerm(LAKE, TermSpec.builder(reserved).build()));
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> scoped.alterTerm(LAKE, name, TermChange.rename(reserved)));
        Assertions.assertThrows(NoSuchTermException.class, () -> scoped.getTerm(LAKE, reserved));
      }
      Assertions.assertEquals(term.revisionToken(), scoped.getTerm(LAKE, name).revisionToken());
      if (authorization) {
        Assertions.assertEquals(
            user,
            OwnerMetaService.getInstance()
                .getOwner(term.nameIdentifier(), EntityType.GLOSSARY_TERM)
                .map(UserEntity.class::cast)
                .orElseThrow()
                .name());
      }
    }
  }

  @TestTemplate
  void testRenameExistingDotSegmentTerm() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity legacy =
        GlossaryTermEntity.builder()
            .withId(84L)
            .withNamespace(NamespaceUtil.ofGlossaryTerm(LAKE))
            .withName("..")
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(legacy, false);
    GlossaryTermEntity renamed = manager.alterTerm(LAKE, "..", TermChange.rename("cost.net/unit"));
    Assertions.assertEquals(legacy.id(), manager.getTerm(LAKE, renamed.name()).id());
    Assertions.assertThrows(NoSuchTermException.class, () -> manager.getTerm(LAKE, ".."));
  }

  @TestTemplate
  void testEffectiveChangesAndConflicts() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity term =
        manager.createTerm(LAKE, TermSpec.builder("Customer").withSynonyms("client").build());
    Assertions.assertEquals(GlossaryTerm.Status.APPROVED, term.status());
    Assertions.assertEquals(1, term.version());
    manager.createTerm(
        LAKE, TermSpec.builder("Account").withSynonyms("Client").withSourceRef("import:1").build());
    TermLink a = TermLink.of(null, "HtTpS://example.org/a");
    TermLink b = TermLink.of("b", "http://example.org/b");
    GlossaryTermEntity changed =
        manager.alterTerm(
            LAKE,
            " customer ",
            TermChange.rename("CUSTOMER"),
            TermChange.setStatus(GlossaryTerm.Status.DRAFT),
            TermChange.updateDefinition("new"),
            TermChange.setProperty("team", "A"),
            TermChange.setSourceRef("import:2"),
            TermChange.updateLinks(new TermLink[] {a, b}));
    Assertions.assertEquals(2, changed.version());
    GlossaryTermEntity loaded = manager.getTerm(LAKE, "customer");
    Assertions.assertEquals("CUSTOMER", loaded.name());
    Assertions.assertEquals("new", loaded.definition());
    Assertions.assertEquals(GlossaryTerm.Status.DRAFT, loaded.status());
    Assertions.assertEquals(Map.of("team", "A"), loaded.properties());
    Assertions.assertEquals("import:2", loaded.sourceRef());
    Assertions.assertArrayEquals(new TermLink[] {a, b}, loaded.links());
    Assertions.assertEquals(
        2,
        manager
            .alterTerm(
                LAKE,
                "customer",
                TermChange.addSynonym(" CLIENT "),
                TermChange.removeSynonym("absent"),
                TermChange.removeProperty("team"),
                TermChange.setProperty("team", "A"))
            .version());
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.alterTerm(LAKE, "customer", TermChange.addSynonym(" CUSTOMer ")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.alterTerm(LAKE, "customer", TermChange.addSynonym("account")));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.createTerm(LAKE, TermSpec.builder(" client ").build()));
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () ->
            manager.alterTerm(
                LAKE, "customer", TermChange.removeProperty("team"), TermChange.rename("account")));
    Assertions.assertThrows(
        TermAlreadyExistsException.class,
        () -> manager.alterTerm(LAKE, "customer", TermChange.setSourceRef("import:1")));
    Assertions.assertEquals(2, manager.getTerm(LAKE, "customer").version());
    Assertions.assertEquals(Map.of("team", "A"), manager.getTerm(LAKE, "customer").properties());
    Assertions.assertEquals(
        3,
        manager
            .alterTerm(LAKE, "customer", TermChange.updateLinks(new TermLink[] {b, a}))
            .version());
  }

  @TestTemplate
  void testRenamingTermCanKeepItsOwnFormerNameAsSynonym() throws IOException {
    createAndInsertMakeLake(LAKE);
    GlossaryTermEntity original = manager.createTerm(LAKE, TermSpec.builder("Customer").build());
    manager.createTerm(LAKE, TermSpec.builder("Account").build());

    manager.alterTerm(
        LAKE, "Customer", TermChange.rename("Client"), TermChange.addSynonym("Customer"));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.alterTerm(LAKE, "Client", TermChange.addSynonym("Account")));
    GlossaryTermEntity stored = manager.getTerm(LAKE, "Client");
    Assertions.assertEquals(original.id(), stored.id());
    Assertions.assertArrayEquals(new String[] {"Customer"}, stored.synonyms());
  }

  @TestTemplate
  void testCancelledSynonymEditPreservesSpelling() throws IOException {
    createAndInsertMakeLake(LAKE);
    String name = "Account";
    String alias = "Active   Customer";
    GlossaryTermEntity created =
        manager.createTerm(LAKE, TermSpec.builder(name).withSynonyms(alias, "Former").build());
    TermChange remove = TermChange.removeSynonym("active customer");
    TermChange restore = TermChange.addSynonym("ACTIVE CUSTOMER");

    GlossaryTermEntity unchanged = manager.alterTerm(LAKE, name, remove, restore);
    Assertions.assertEquals(created.revisionToken(), unchanged.revisionToken());
    Assertions.assertEquals(Set.of(alias, "Former"), Set.of(unchanged.synonyms()));

    GlossaryTermEntity changed =
        manager.alterTerm(
            LAKE,
            name,
            remove,
            restore,
            TermChange.removeSynonym("former"),
            TermChange.addSynonym("New Alias"),
            TermChange.updateDefinition("Updated"));
    Assertions.assertEquals(created.version() + 1, changed.version());
    Assertions.assertEquals(Set.of(alias, "New Alias"), Set.of(changed.synonyms()));
    GlossaryTermEntity loaded = manager.getTerm(LAKE, name);
    Assertions.assertEquals("Updated", loaded.definition());
    Assertions.assertEquals(Set.of(alias, "New Alias"), Set.of(loaded.synonyms()));
  }

  @TestTemplate
  void testConditionalEditAndNameReuse() throws IOException {
    createAndInsertMakeLake(LAKE);
    createAndInsertMakeLake("other");
    String name = "word";
    TermSpec spec = TermSpec.builder(name).build();
    String token = manager.createTerm(LAKE, spec).revisionToken();
    String other = manager.createTerm("other", spec).revisionToken();
    TermChange noop = TermChange.updateDefinition(null);
    Assertions.assertEquals(token, manager.alterTerm(LAKE, name, token, noop).revisionToken());
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> manager.alterTerm(LAKE, name, other, noop));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> manager.alterTerm(LAKE, name, "bad", noop));
    Assertions.assertThrows(
        NoSuchTermException.class, () -> manager.alterTerm(LAKE, "missing", "bad", noop));
    manager.alterTerm(LAKE, name, token, TermChange.rename("new"));
    manager.createTerm(LAKE, spec);
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> manager.alterTerm(LAKE, name, token, noop));
    String replaced = manager.getTerm(LAKE, name).revisionToken();
    manager.dropTerm(LAKE, name);
    manager.createTerm(LAKE, spec);
    Assertions.assertThrows(
        TermVersionConflictException.class, () -> manager.alterTerm(LAKE, name, replaced, noop));
  }

  @TestTemplate
  void testValidationAndBounds() throws IOException {
    createAndInsertMakeLake(LAKE);
    String limit = "😀".repeat(128);
    String definition = "😀".repeat(4096);
    String[] aliases =
        IntStream.range(0, 100).mapToObj(i -> i == 0 ? limit : "alias" + i).toArray(String[]::new);
    TermSpec spec =
        TermSpec.builder("A")
            .withDefinition(definition)
            .withSourceRef(limit)
            .withSynonyms(aliases)
            .build();
    manager.createTerm(LAKE, spec);
    for (String url :
        List.of(
            "data:text/plain,x",
            "javascript:alert(1)",
            "file:///tmp/x",
            "/relative",
            "http:///example",
            "https://a b")) {
      TermLink[] links = {TermLink.of(null, url)};
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> manager.createTerm(LAKE, TermSpec.builder("B").withLinks(links).build()));
      Assertions.assertThrows(
          IllegalArgumentException.class,
          () -> manager.alterTerm(LAKE, "A", TermChange.updateLinks(links)));
    }
    for (TermChange change :
        List.of(
            TermChange.updateDefinition(definition + "a"),
            TermChange.setSourceRef(limit + "a"),
            TermChange.addSynonym("extra"),
            TermChange.addSynonym(limit + "a"),
            TermChange.rename(limit + "a"))) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> manager.alterTerm(LAKE, "A", change));
    }
    for (TermSpec invalid :
        List.of(
            TermSpec.builder(limit + "a").build(),
            TermSpec.builder("B").withDefinition(definition + "a").build(),
            TermSpec.builder("B").withSourceRef(limit + "a").build(),
            TermSpec.builder("B").withSynonyms(limit + "a").build())) {
      Assertions.assertThrows(
          IllegalArgumentException.class, () -> manager.createTerm(LAKE, invalid));
    }
    Assertions.assertEquals(1, manager.getTerm(LAKE, "A").version());
  }

  @TestTemplate
  void testInputBoundsOnAlterAndRequestRollback() throws IOException {
    createAndInsertMakeLake(LAKE);
    String name = "😀".repeat(128);
    String definition = "😀".repeat(4096);
    String ref = "界".repeat(128);
    String[] synonyms = IntStream.range(0, 101).mapToObj(i -> "alias" + i).toArray(String[]::new);
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> manager.createTerm(LAKE, TermSpec.builder("tooMany").withSynonyms(synonyms).build()));
    Assertions.assertThrows(
        NoSuchDomainException.class,
        () ->
            manager.createTerm(LAKE, TermSpec.builder("needsDomain").withDomains("sales").build()));
    String token = manager.createTerm(LAKE, TermSpec.builder("A").build()).revisionToken();
    GlossaryTermEntity term =
        manager.alterTerm(
            LAKE,
            "A",
            token,
            TermChange.rename(name),
            TermChange.updateDefinition(definition),
            TermChange.setSourceRef(ref),
            TermChange.addSynonym("x".repeat(128)));
    Assertions.assertEquals(ref, term.sourceRef());
    Assertions.assertEquals(definition, manager.getTerm(LAKE, name).definition());
    Assertions.assertThrows(
        TermVersionConflictException.class,
        () ->
            manager.alterTerm(
                LAKE,
                name,
                token,
                TermChange.setSourceRef(ref),
                TermChange.updateDefinition(definition)));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            manager.alterTerm(
                LAKE,
                name,
                TermChange.updateDefinition(definition + "a"),
                TermChange.updateDefinition(definition)));
    Assertions.assertThrows(
        NoSuchTermException.class,
        () ->
            manager.alterTerm(
                LAKE, name, TermChange.setProperty("x", "y"), TermChange.addBroader("someTerm")));
    Assertions.assertEquals(term.revisionToken(), manager.getTerm(LAKE, name).revisionToken());
    Assertions.assertTrue(manager.getTerm(LAKE, name).properties().isEmpty());
  }

  @TestTemplate
  void testHandlerAndRollback() throws IOException {
    createAndInsertMakeLake(LAKE);
    List<String> calls = new ArrayList<>();
    GlossaryManager observed =
        new GlossaryManager(
            ids::incrementAndGet,
            false,
            (before, after, persist) -> {
              calls.add(before == null ? "create" : after == null ? "drop" : "alter");
              persist.run();
              if (after != null && after.status() == GlossaryTerm.Status.DEPRECATED) {
                throw new IllegalStateException("Rejected");
              }
            });
    observed.createTerm(LAKE, TermSpec.builder("A").build());
    observed.alterTerm(LAKE, "A", TermChange.setStatus(GlossaryTerm.Status.APPROVED));
    Assertions.assertThrows(
        IllegalStateException.class,
        () -> observed.alterTerm(LAKE, "A", TermChange.setStatus(GlossaryTerm.Status.DEPRECATED)));
    Assertions.assertEquals(1, observed.getTerm(LAKE, "A").version());
    observed.dropTerm(LAKE, "A");
    Assertions.assertEquals(List.of("create", "alter", "drop"), calls);
  }

  @TestTemplate
  void testConcurrentNameAndSynonymChecks() throws Exception {
    createAndInsertMakeLake(LAKE);
    for (boolean rename : List.of(false, true)) {
      for (boolean initialSynonym : List.of(false, true)) {
        for (boolean nameWins : List.of(false, true)) {
          String suffix = Long.toString(ids.incrementAndGet());
          String target = "X" + suffix;
          String alias = " x" + suffix + " ";
          String original = "original" + suffix;
          String other = "other" + suffix;
          if (rename) manager.createTerm(LAKE, TermSpec.builder(original).build());
          if (!initialSynonym) manager.createTerm(LAKE, TermSpec.builder(other).build());
          race(
              (m) ->
                  rename
                      ? m.alterTerm(LAKE, original, TermChange.rename(target))
                      : m.createTerm(LAKE, TermSpec.builder(target).build()),
              (m) ->
                  initialSynonym
                      ? m.createTerm(LAKE, TermSpec.builder(other).withSynonyms(alias).build())
                      : m.alterTerm(LAKE, other, TermChange.addSynonym(alias)),
              nameWins,
              IllegalArgumentException.class);
          if (nameWins) {
            Assertions.assertEquals(target, manager.getTerm(LAKE, target).name());
          } else {
            Assertions.assertEquals(alias.trim(), manager.getTerm(LAKE, other).synonyms()[0]);
            if (rename) Assertions.assertEquals(1, manager.getTerm(LAKE, original).version());
          }
        }
      }
    }
  }

  @TestTemplate
  void testConcurrentRevisions() throws Exception {
    createAndInsertMakeLake(LAKE);
    String token = manager.createTerm(LAKE, TermSpec.builder("A").build()).revisionToken();
    race(
        m ->
            m.alterTerm(
                LAKE,
                "A",
                token,
                TermChange.updateLinks(new TermLink[] {TermLink.of(null, "https://one.org")})),
        m ->
            m.alterTerm(
                LAKE,
                "A",
                token,
                TermChange.updateLinks(new TermLink[] {TermLink.of(null, "https://two.org")})),
        true,
        TermVersionConflictException.class);
    race(
        m -> m.alterTerm(LAKE, "A", TermChange.addSynonym("one")),
        m -> m.alterTerm(LAKE, "A", TermChange.addSynonym("two")),
        true,
        null);
    Assertions.assertEquals(4, manager.getTerm(LAKE, "A").version());
    Assertions.assertArrayEquals(
        new String[] {"one", "two"}, manager.getTerm(LAKE, "A").synonyms());
  }

  private void race(
      Function<GlossaryManager, GlossaryTermEntity> first,
      Function<GlossaryManager, GlossaryTermEntity> second,
      boolean firstWins,
      @Nullable Class<? extends Throwable> failure)
      throws Exception {
    CountDownLatch checked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch started = new CountDownLatch(1);
    GlossaryManager winner =
        new GlossaryManager(
            ids::incrementAndGet,
            false,
            (before, after, persist) -> {
              checked.countDown();
              try {
                Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              }
              persist.run();
            });
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> winning = pool.submit(() -> (firstWins ? first : second).apply(winner));
      Assertions.assertTrue(checked.await(10, TimeUnit.SECONDS));
      Future<?> waiting =
          pool.submit(
              () -> {
                started.countDown();
                return (firstWins ? second : first).apply(manager);
              });
      Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
      Assertions.assertThrows(
          TimeoutException.class, () -> waiting.get(150, TimeUnit.MILLISECONDS));
      release.countDown();
      winning.get(10, TimeUnit.SECONDS);
      if (failure == null) waiting.get(10, TimeUnit.SECONDS);
      else
        Assertions.assertInstanceOf(
            failure,
            Assertions.assertThrows(
                    ExecutionException.class, () -> waiting.get(10, TimeUnit.SECONDS))
                .getCause());
    } finally {
      release.countDown();
      pool.shutdownNow();
      Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  private void reapproveWithLegacyReplacement(
      GlossaryTermEntity source, GlossaryTermEntity successor) throws IOException {
    manager.alterTerm(
        LAKE,
        source.name(),
        TermChange.setStatus(GlossaryTerm.Status.DEPRECATED),
        TermChange.setReplacement(successor.name()));
    // Earlier development builds updated the source status and kept the live outgoing edge.
    GlossaryTermMetaService.getInstance()
        .<GlossaryTermEntity>update(
            source.nameIdentifier(),
            term ->
                TermEdits.apply(
                    term,
                    new TermChange[] {TermChange.setStatus(GlossaryTerm.Status.APPROVED)},
                    false));
  }
}
