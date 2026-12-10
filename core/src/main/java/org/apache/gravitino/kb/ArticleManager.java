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

import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.Owner;
import org.apache.gravitino.exceptions.ArticleRevisionConflictException;
import org.apache.gravitino.exceptions.KnowledgeBaseArticleAlreadyExistsException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchKnowledgeBaseArticleException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.OptimisticLockException;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity.Binding;
import org.apache.gravitino.listener.ArticleEventDispatcher;
import org.apache.gravitino.listener.EventBus;
import org.apache.gravitino.listener.api.event.OperationType;
import org.apache.gravitino.listener.api.event.article.ArticleEvent;
import org.apache.gravitino.listener.api.event.article.ArticleListEvent;
import org.apache.gravitino.listener.api.event.article.ArticleMutationEvent;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.relational.mapper.KnowledgeBaseArticleMapper;
import org.apache.gravitino.storage.relational.po.GlossaryTermPO;
import org.apache.gravitino.storage.relational.po.KnowledgeBaseArticlePO;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.ArticleIdentityAndStatus;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.ExpectedRevision;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.NameConflictException;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.ScopedArticle;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.StoredContent;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.TransactionHook;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.service.OwnerMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/** Manages current Knowledge Base Articles in a metalake. */
public final class ArticleManager {
  private static final int MAX_NAME_RETRIES = 5;
  private static final int NAME_LOOKUP_BATCH = 32;
  private static final int TOKEN_BYTES = 3 * Long.BYTES;

  private final IdGenerator ids;
  private final ArticleEdits edits;
  private final TransactionHook policy;
  private final ArticleEventDispatcher events;
  private final boolean authorizationEnabled;
  private final KnowledgeBaseArticleMetaService articles =
      KnowledgeBaseArticleMetaService.getInstance();

  /** Creates a manager that applies changes directly. */
  public ArticleManager(IdGenerator ids, int maxBodyBytes) {
    this(ids, maxBodyBytes, false);
  }

  /** Creates the server manager with the configured Article authorization mode. */
  public ArticleManager(IdGenerator ids, int maxBodyBytes, boolean authorizationEnabled) {
    this(ids, maxBodyBytes, authorizationEnabled, (before, after) -> {}, null);
  }

  /**
   * Creates the server manager with Article lifecycle notifications.
   *
   * @param ids the Article ID generator
   * @param maxBodyBytes the configured body size limit
   * @param authorizationEnabled whether to enforce Article authorization
   * @param eventBus the configured listener bus
   * @return the Article manager that dispatches lifecycle events
   */
  public static ArticleManager withEventBus(
      IdGenerator ids,
      int maxBodyBytes,
      boolean authorizationEnabled,
      @Nullable EventBus eventBus) {
    return new ArticleManager(
        ids, maxBodyBytes, authorizationEnabled, (before, after) -> {}, eventBus);
  }

  /** Creates a manager with a transactional write policy and authorization disabled. */
  public ArticleManager(IdGenerator ids, int maxBodyBytes, TransactionHook policy) {
    this(ids, maxBodyBytes, false, policy, null);
  }

  /** Creates a manager with the configured authorization mode and transactional write policy. */
  public ArticleManager(
      IdGenerator ids, int maxBodyBytes, boolean authorizationEnabled, TransactionHook policy) {
    this(ids, maxBodyBytes, authorizationEnabled, policy, null);
  }

  private ArticleManager(
      IdGenerator ids,
      int maxBodyBytes,
      boolean authorizationEnabled,
      TransactionHook policy,
      @Nullable EventBus eventBus) {
    this.authorizationEnabled = authorizationEnabled;
    this.ids = Preconditions.checkNotNull(ids, "ids");
    this.edits = new ArticleEdits(maxBodyBytes);
    this.policy = Preconditions.checkNotNull(policy, "policy");
    this.events = new ArticleEventDispatcher(eventBus);
  }

  /** The Article metadata and its opaque editing token from the same transaction. */
  public record Result(KnowledgeBaseArticleEntity article, String revisionToken) {
    private static Result from(ScopedArticle state) {
      KnowledgeBaseArticleEntity article = state.article();
      return new Result(article, encode(state.metalakeId(), article.id(), article.revision()));
    }
  }

  /**
   * Creates an Article, allocating an available name when none is supplied.
   *
   * @throws OptimisticLockException if a concurrent writer claims the generated name in a
   *     caller-owned transaction. The caller can then retry the transaction.
   */
  public Result createArticle(String metalake, ArticleCreate request) {
    return write(
        OperationType.CREATE_ARTICLE,
        requested(metalake, request.name()),
        hook -> createArticle(metalake, request, hook));
  }

  private Result createArticle(String metalake, ArticleCreate request, TransactionHook hook) {
    String name = request.name();
    boolean generated = name == null;
    boolean allocateInCallerTransaction = generated && SqlSessions.hasActiveSession();
    Long expectedMetalakeId = null;
    if (allocateInCallerTransaction) {
      // Fence the metalake observed during name selection against replacement before the insert.
      SessionUtils.clearSessionCache();
      try {
        expectedMetalakeId = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);
      } catch (NoSuchEntityException missing) {
        throw new NoSuchMetalakeException(missing, "Metalake %s does not exist", metalake);
      }
      name = nextAvailableName(metalake, request.title(), 0);
    } else if (generated) {
      name = ArticleEdits.generatedName(request.title(), 0);
    }
    ArticleDomains domains = new ArticleDomains(metalake, authorizationEnabled);
    ArticleTerms terms = new ArticleTerms(metalake, authorizationEnabled);
    ArticleAssets assets = new ArticleAssets(metalake, authorizationEnabled);
    Supplier<ArticleAssets.Plan> assetPlan =
        Suppliers.memoize(
            () -> assets.plan(List.of(new ArticleAssets.Edit(true, request.objects()))));
    Supplier<ArticleTerms.Plan> termPlan =
        Suppliers.memoize(
            () ->
                terms.resolve(terms.lake(), List.of(new ArticleTerms.Edit(true, request.terms()))));
    Supplier<ArticleDomains.Replacement> plan =
        Suppliers.memoize(() -> domains.resolve(List.of(request.domains())));
    Supplier<ArticleBody> body = Suppliers.memoize(() -> edits.storedBody(request.body()));
    for (int attempt = 0; ; attempt++) {
      NameIdentifier ident = ident(metalake, name);
      long articleId = ids.nextId();
      try {
        return Result.from(
            articles.createScoped(
                ident,
                () -> {
                  if (authorizationEnabled
                      && (!request.objects().isEmpty() || !request.terms().isEmpty())) {
                    domains.check(plan.get(), Set.of(), false);
                  }
                  Set<Binding> bindings = Set.of();
                  if (!request.objects().isEmpty()) {
                    bindings = assets.lock(terms.lake(), assetPlan.get());
                  }
                  Collection<ArticleTerms.CheckedEdit> checkedTerms = List.of();
                  if (!request.terms().isEmpty()) {
                    long lake = terms.lake();
                    ArticleTerms.Plan resolved = termPlan.get();
                    articles.lockTermTargets(lake, resolved.targets());
                    checkedTerms = terms.check(lake, resolved, bindings);
                  }
                  Set<Long> initial = domains.check(plan.get(), Set.of(), true);
                  return edits
                      .create(metalake, articleId, ident.name(), request, initial, body)
                      .toBuilder()
                      .withBindings(ArticleTerms.apply(checkedTerms, bindings))
                      .build();
                },
                expectedMetalakeId,
                (before, created) -> {
                  if (authorizationEnabled) {
                    OwnerMetaService.getInstance()
                        .setOwner(
                            created.nameIdentifier(),
                            EntityType.KNOWLEDGE_BASE_ARTICLE,
                            NameIdentifierUtil.ofUser(metalake, created.auditInfo().creator()),
                            EntityType.USER);
                  }
                  hook.onChange(before, created, true);
                },
                TargetNameConflict::new,
                article -> visible(article, domains, terms, assets)));
      } catch (TargetNameConflict conflict) {
        if (allocateInCallerTransaction) {
          throw new OptimisticLockException(
              conflict.getCause(),
              "Article name %s was claimed in %s; retry the transaction",
              name,
              metalake);
        }
        if (!generated || attempt == MAX_NAME_RETRIES) {
          throw new KnowledgeBaseArticleAlreadyExistsException(
              conflict.getCause(), "Article name %s already exists in %s", name, metalake);
        }
        expectedMetalakeId = conflict.metalakeId;
        name = SqlSessions.readSnapshot(() -> nextAvailableName(metalake, request.title(), 1));
      } catch (IOException failure) {
        throw new UncheckedIOException(failure);
      }
    }
  }

  /** Reads one Article and its token from a single database snapshot. */
  public Result loadArticle(String metalake, String name) {
    return loadArticle(metalake, name, ArticleListFilter.DEFAULT_LIMIT, 0);
  }

  /**
   * Loads Article metadata and the requested Term and asset binding previews from the same
   * snapshot.
   *
   * @param metalake the Article's metalake
   * @param name the Article name
   * @param limit the maximum number of readable bindings per preview
   * @param offset the number of readable bindings to skip per preview
   * @return the Article and its editing token
   */
  public Result loadArticle(String metalake, String name, int limit, int offset) {
    return load(
        OperationType.LOAD_ARTICLE,
        requested(metalake, name),
        () -> loadArticle(metalake, ident(metalake, name), limit, offset));
  }

  private Result loadArticle(String metalake, NameIdentifier ident, int limit, int offset) {
    ArticleTerms.checkPage(limit, offset);
    ArticleTerms terms = new ArticleTerms(metalake, authorizationEnabled);
    ScopedArticle state =
        readArticle(
            ident,
            () -> articles.getForPreview(ident),
            (access, current) ->
                access.requireRead(ident, current.article().id(), current.article().status()),
            current -> {
              long lake = current.metalakeId();
              var article =
                  new ArticleDomains(metalake, authorizationEnabled).visible(current.article());
              var withTerms = terms.preview(lake, article, limit, offset);
              var assets = new ArticleAssets(metalake, authorizationEnabled);
              return new ScopedArticle(
                  lake, withOwner(assets.preview(lake, withTerms, limit, offset)));
            });
    return Result.from(state);
  }

  /** A revision summary read from an authorized Article snapshot. */
  public record RevisionSummary(
      long revision, String title, ArticleStatus status, AuditInfo auditInfo)
      implements ArticleRevisionSummary {}

  /** Metadata and body read from one committed revision. */
  public record Revision(KnowledgeBaseArticleEntity article, ArticleBody body) {}

  /**
   * Lists visible effective revisions in descending order.
   *
   * @param metalake the metalake name
   * @param name the Article name
   * @param limit the maximum number of entries
   * @param offset the number of visible entries to skip
   * @return the requested page
   */
  public ArticleRevisionPage listArticleRevisions(
      String metalake, String name, int limit, int offset) {
    return list(
        OperationType.LIST_ARTICLE_REVISIONS,
        requested(metalake, name),
        () -> listArticleRevisions(ident(metalake, name), limit, offset),
        page -> page.revisions().size());
  }

  private ArticleRevisionPage listArticleRevisions(NameIdentifier id, int limit, int offset) {
    ArticleTerms.checkPage(limit, offset);
    return readArticle(
        id,
        () -> articles.getForPreview(id),
        (access, state) -> access.requireRead(id, state.article().id(), state.article().status()),
        state -> {
          var row = state.article();
          return ArticleRevisionPage.of(
              offset == 0
                  ? List.of(
                      new RevisionSummary(
                          row.revision(), row.title(), row.status(), row.auditInfo()))
                  : List.of(),
              false);
        });
  }

  /**
   * Loads metadata, visible relations and stored source in one database snapshot.
   *
   * @param metalake the metalake name
   * @param name the Article name
   * @param revision the positive revision number
   * @return the committed snapshot
   */
  public Revision getArticleRevision(String metalake, String name, long revision) {
    return load(
        OperationType.LOAD_ARTICLE_REVISION,
        requested(metalake, name),
        () -> getArticleRevision(metalake, ident(metalake, name), revision));
  }

  private Revision getArticleRevision(String metalake, NameIdentifier id, long revision) {
    Preconditions.checkArgument(revision > 0, "revision must be positive");
    return SqlSessions.readSnapshotOrJoin(
        () -> {
          var row = loadArticle(metalake, id, ArticleListFilter.DEFAULT_LIMIT, 0).article();
          if (row.revision() != revision) {
            throw new NoSuchKnowledgeBaseArticleException(
                "Article %s has no visible revision %s", id.name(), revision);
          }
          return new Revision(row, articles.getContent(id).body());
        });
  }

  /** Reads the stored body and its token from the same row. */
  public ArticleContent getArticleContent(String metalake, String name) {
    return load(
        OperationType.LOAD_ARTICLE_CONTENT,
        requested(metalake, name),
        () -> getArticleContent(ident(metalake, name)));
  }

  private ArticleContent getArticleContent(NameIdentifier ident) {
    Supplier<StoredContent> fetch = () -> articles.getContent(ident);
    var content =
        authorizationEnabled
            ? readArticle(
                ident,
                fetch,
                (access, current) ->
                    access.requireRead(ident, current.revision().articleId(), current.status()),
                UnaryOperator.identity())
            : loadStored(ident, fetch);
    var revision = content.revision();
    return new ArticleContent(
        content.body(), encode(revision.metalakeId(), revision.articleId(), revision.revision()));
  }

  /** Lists the current stored Articles in stable ID order. */
  public List<KnowledgeBaseArticleEntity> listArticles(String metalake) {
    return listArticles(metalake, null);
  }

  /** Lists readable Articles in the requested Domain and its readable direct subdomains. */
  public List<KnowledgeBaseArticleEntity> listArticles(String metalake, @Nullable String domain) {
    return list(
        OperationType.LIST_ARTICLES,
        NameIdentifier.of(metalake),
        () -> listCurrentArticles(metalake, domain),
        List::size);
  }

  private List<KnowledgeBaseArticleEntity> listCurrentArticles(
      String metalake, @Nullable String domain) {
    Namespace namespace = Namespace.of(metalake);
    return SqlSessions.readSnapshotOrJoin(
        () -> {
          long lake;
          try {
            lake = MetalakeMetaService.getInstance().getMetalakeIdByName(metalake);
          } catch (NoSuchEntityException missing) {
            throw new NoSuchMetalakeException(missing, "Metalake %s does not exist", metalake);
          }
          ArticleAccess access = authorizationEnabled ? ArticleAccess.forRequest(metalake) : null;
          if (access != null && access.lakeViewDenied()) return List.of();
          ArticleDomains domains = new ArticleDomains(metalake, authorizationEnabled);
          List<KnowledgeBaseArticleEntity> candidates =
              articles.listForPreview(namespace, domain == null ? null : domains.scope(domain));
          ArticleTerms terms = new ArticleTerms(metalake, authorizationEnabled);
          List<KnowledgeBaseArticleEntity> visible =
              access == null ? candidates : access.visibleArticles(candidates);
          return visible.stream()
              .map(domains::visible)
              .map(article -> terms.preview(lake, article, ArticleListFilter.DEFAULT_LIMIT, 0))
              .toList();
        });
  }

  /**
   * Lists readable Article summaries in title and name order using all supplied filters.
   *
   * @param metalake the Article metalake
   * @param filter the search criteria and requested window
   * @return the matching page and whether another readable match follows it
   */
  public ArticlePage listArticleSummaries(String metalake, ArticleListFilter filter) {
    return listArticleSummaries(metalake, () -> filter);
  }

  private ArticlePage listArticleSummaries(String metalake, Supplier<ArticleListFilter> filter) {
    return list(
        OperationType.LIST_ARTICLES,
        NameIdentifier.of(metalake),
        () -> search(metalake, filter.get()),
        page -> page.articles().size());
  }

  private ArticlePage search(String metalake, ArticleListFilter filter) {
    Preconditions.checkNotNull(filter, "filter");
    Owner owner = filter.owner();
    if (owner != null) {
      Preconditions.checkArgument(owner.type() != null, "Owner type must be set");
      Preconditions.checkArgument(
          StringUtils.isNotBlank(owner.name()), "Owner name must not be blank");
    }
    return SqlSessions.readSnapshotOrJoin(
        () -> new ArticleSearch(metalake, authorizationEnabled).list(filter));
  }

  /**
   * Lists live, readable Term bindings in stable ID order.
   *
   * @param metalake the Article's metalake
   * @param name the Article name
   * @param limit the maximum number of readable Terms to return
   * @param offset the number of readable Terms to skip
   * @return the binding page
   */
  public TermBindingPage listTermBindings(String metalake, String name, int limit, int offset) {
    return list(
        OperationType.LIST_ARTICLE_TERMS,
        requested(metalake, name),
        () ->
            bindingPage(
                metalake,
                name,
                limit,
                offset,
                row ->
                    new ArticleTerms(metalake, authorizationEnabled)
                        .page(row.getMetalakeId(), row.getArticleId(), limit, offset)),
        page -> page.terms().size());
  }

  /** A page of live Term names for editing an Article's bindings. */
  public record TermNamePage(List<String> names, @Nullable String nextCursor) {}

  /** Lists bound Term names for a caller authorized to edit the Article. */
  public TermNamePage listTermNamesForEdit(
      String metalake, String name, int limit, @Nullable String cursor) {
    return listTermNamesForEdit(metalake, name, limit, null, cursor);
  }

  /** Lists live bound Term names using an offset or a continuation from an earlier page. */
  public TermNamePage listTermNamesForEdit(
      String metalake, String name, int limit, @Nullable Integer offset, @Nullable String cursor) {
    return list(
        OperationType.LIST_ARTICLE_TERMS,
        requested(metalake, name),
        () -> {
          Preconditions.checkArgument(
              offset == null || cursor == null, "Specify either offset or cursor");
          int skip = offset == null ? 0 : offset;
          ArticleTerms.checkPage(limit, skip);
          Long after = cursor == null ? null : Long.valueOf(cursor);
          Preconditions.checkArgument(after == null || after >= 0, "cursor must not be negative");
          return editorBindingPage(
              metalake,
              name,
              current -> {
                var rows =
                    SessionUtils.getWithoutCommit(
                        KnowledgeBaseArticleMapper.class,
                        mapper ->
                            mapper.boundTerms(
                                current.metalakeId(), current.articleId(), after, limit + 1, skip));
                return new TermNamePage(
                    rows.stream().limit(limit).map(GlossaryTermPO::getName).toList(),
                    rows.size() > limit ? Long.toString(rows.get(limit - 1).getTermId()) : null);
              });
        },
        page -> page.names().size());
  }

  /** Lists identifiers of all live bound assets for an Article editor. */
  public AssetBindingPage listAssetIdentifiersForEdit(
      String metalake, String name, int limit, int offset) {
    return list(
        OperationType.LIST_ARTICLE_ASSETS,
        requested(metalake, name),
        () -> {
          ArticleTerms.checkPage(limit, offset);
          return editorBindingPage(
              metalake,
              name,
              current ->
                  new ArticleAssets(metalake, authorizationEnabled)
                      .identifiersForEdit(
                          current.metalakeId(), current.articleId(), limit, offset));
        },
        page -> page.objects().size());
  }

  private <T> T editorBindingPage(
      String metalake, String name, Function<ArticleIdentityAndStatus, T> page) {
    NameIdentifier ident = ident(metalake, name);
    return readArticle(
        ident,
        () -> articles.getIdentityAndStatus(ident),
        (access, current) -> access.requireEdit(ident, current.articleId(), current.status()),
        page);
  }

  /** Lists the requested window of live, readable assets in stable binding order. */
  public AssetBindingPage listAssetBindings(String metalake, String name, int limit, int offset) {
    return list(
        OperationType.LIST_ARTICLE_ASSETS,
        requested(metalake, name),
        () ->
            bindingPage(
                metalake,
                name,
                limit,
                offset,
                row ->
                    new ArticleAssets(metalake, authorizationEnabled)
                        .window(row.getMetalakeId(), row.getArticleId(), limit, offset)
                        .page()),
        page -> page.objects().size());
  }

  private <T> T bindingPage(
      String metalake,
      String name,
      int limit,
      int offset,
      Function<KnowledgeBaseArticlePO, T> page) {
    ArticleTerms.checkPage(limit, offset);
    NameIdentifier ident = ident(metalake, name);
    return readArticle(
        ident,
        () -> {
          var row =
              SessionUtils.getWithoutCommitFresh(
                  KnowledgeBaseArticleMapper.class, mapper -> mapper.ids(metalake, ident.name()));
          if (row == null) {
            throw new NoSuchKnowledgeBaseArticleException("Article %s does not exist", ident);
          }
          return row;
        },
        (access, row) ->
            access.requireRead(ident, row.getArticleId(), ArticleStatus.valueOf(row.getStatus())),
        page);
  }

  /**
   * Lists Articles directly bound to a readable Term in title and name order.
   *
   * @param metalake the Term's metalake
   * @param term the Term name
   * @param includeDeprecated whether to include deprecated Articles alongside published ones
   * @param limit the maximum number of Articles to return
   * @param offset the number of matching Articles to skip
   * @return the Article summary page
   */
  public ArticlePage listArticlesForTerm(
      String metalake, String term, boolean includeDeprecated, int limit, int offset) {
    return listArticleSummaries(
        metalake,
        () ->
            ArticleListFilter.builder()
                .withTerm(term)
                .withIncludeDeprecated(includeDeprecated)
                .withLimit(limit)
                .withOffset(offset)
                .build());
  }

  /** Lists Article summaries directly bound to a readable asset. */
  public ArticlePage listArticlesForObject(
      String metalake,
      ArticleObjectIdentifier object,
      boolean includeDeprecated,
      int limit,
      int offset) {
    return listArticleSummaries(
        metalake,
        () ->
            ArticleListFilter.builder()
                .withObject(object)
                .withIncludeDeprecated(includeDeprecated)
                .withLimit(limit)
                .withOffset(offset)
                .build());
  }

  /** Applies the changes atomically, optionally checking the editing token before any change. */
  public Result alterArticle(
      String metalake,
      String name,
      @Nullable String expectedRevision,
      KnowledgeBaseArticleChange... changes) {
    boolean bindingsOnly =
        changes != null
            && changes.length > 0
            && Arrays.stream(changes)
                .allMatch(
                    change ->
                        change instanceof KnowledgeBaseArticleChange.AddTerms
                            || change instanceof KnowledgeBaseArticleChange.RemoveTerms
                            || change instanceof KnowledgeBaseArticleChange.AddObjects
                            || change instanceof KnowledgeBaseArticleChange.RemoveObjects);
    return write(
        bindingsOnly ? OperationType.ALTER_ARTICLE_BINDINGS : OperationType.ALTER_ARTICLE,
        requested(metalake, name),
        hook -> alterArticle(metalake, ident(metalake, name), expectedRevision, changes, hook));
  }

  private Result alterArticle(
      String metalake,
      NameIdentifier ident,
      @Nullable String expectedRevision,
      KnowledgeBaseArticleChange[] changes,
      TransactionHook hook) {
    Preconditions.checkNotNull(changes, "changes");
    ArticleDomains domains = new ArticleDomains(metalake, authorizationEnabled);
    var replacements =
        Arrays.stream(changes)
            .filter(KnowledgeBaseArticleChange.UpdateDomains.class::isInstance)
            .map(KnowledgeBaseArticleChange.UpdateDomains.class::cast)
            .map(change -> List.of(change.getNewDomains()))
            .toList();
    ArticleTerms terms = new ArticleTerms(metalake, authorizationEnabled);
    List<ArticleTerms.Edit> termEdits = ArticleTerms.edits(changes);
    ArticleAssets assets = new ArticleAssets(metalake, authorizationEnabled);
    var assetEdits = ArticleAssets.edits(changes);
    ArticleAssets.Plan assetPlan;
    ArticleTerms.Plan termPlan;
    ArticleDomains.Replacement plan;
    Long originalId;
    if (replacements.isEmpty() && termEdits.isEmpty() && assetEdits.isEmpty()) {
      assetPlan = null;
      termPlan = null;
      plan = null;
      originalId = null;
    } else {
      ScopedArticle observed = loadStored(ident, () -> articles.getForPreview(ident));
      requireEdit(metalake, observed.article());
      originalId = observed.article().id();
      assetPlan = assetEdits.isEmpty() ? null : assets.plan(assetEdits);
      termPlan = termEdits.isEmpty() ? null : terms.resolve(observed.metalakeId(), termEdits);
      plan = replacements.isEmpty() ? null : domains.resolve(replacements);
      if (plan != null) {
        domains.check(plan, observed.article().domainIds(), false);
      }
    }
    return Result.from(
        articles.editScoped(
            ident,
            plan == null ? (authorizationEnabled ? Set.of() : null) : plan.named().keySet(),
            termPlan == null ? Set.of() : termPlan.targets(),
            lake -> assetPlan == null ? Set.of() : assets.lockTargets(assetPlan),
            state -> {
              KnowledgeBaseArticleEntity before = state.article();
              requireEdit(metalake, before);
              if (originalId != null && !originalId.equals(before.id())) {
                throw new ArticleRevisionConflictException("Article %s was replaced", ident);
              }
              if (assetPlan != null) {
                assets.checkEdits(state.metalakeId(), assetPlan, before.bindings());
              }
              Set<Long> desired =
                  plan == null
                      ? before.domainIds()
                      : domains.check(plan, before.domainIds(), false);
              var checkedTerms =
                  termPlan == null
                      ? List.<ArticleTerms.CheckedEdit>of()
                      : terms.check(state.metalakeId(), termPlan, before.bindings());
              if (expectedRevision != null
                  && !decode(expectedRevision)
                      .equals(
                          new ExpectedRevision(
                              state.metalakeId(), before.id(), before.revision()))) {
                throw new ArticleRevisionConflictException("Article %s has changed", ident);
              }
              var after = edits.apply(before, desired, changes);
              Set<Binding> bindings = ArticleTerms.apply(checkedTerms, before.bindings());
              return after.toBuilder()
                  .withBindings(assetPlan == null ? bindings : assetPlan.apply(bindings))
                  .build();
            },
            hook,
            article -> visible(article, domains, terms, assets),
            missing ->
                new NoSuchKnowledgeBaseArticleException(
                    missing, "Article %s does not exist", ident)));
  }

  /** Moves a matching Article to General using the ordinary conditional edit path. */
  public void detachDomain(String metalake, String name, String domain) {
    write(
        OperationType.DETACH_ARTICLE_DOMAIN,
        requested(metalake, name),
        hook -> {
          detachDomain(metalake, ident(metalake, name), domain, hook);
          return null;
        });
  }

  private void detachDomain(
      String metalake, NameIdentifier article, String domain, TransactionHook hook) {
    ScopedArticle observed = loadStored(article, () -> articles.getForPreview(article));
    requireEdit(metalake, observed.article());
    ArticleDomains domains = new ArticleDomains(metalake, authorizationEnabled);
    if (!domains.matchesSource(domain, observed.article().domainIds())) return;
    Preconditions.checkArgument(
        observed.article().domainIds().size() == 1,
        "Select the governing domain with updateDomains to normalize a legacy Article");
    alterArticle(
        metalake,
        article,
        Result.from(observed).revisionToken(),
        new KnowledgeBaseArticleChange[] {KnowledgeBaseArticleChange.updateDomains(new String[0])},
        hook);
  }

  /** Deletes the Article and its relations, returning false when the Article is absent. */
  public boolean deleteArticle(String metalake, String name) {
    return write(
        OperationType.DROP_ARTICLE,
        requested(metalake, name),
        hook -> deleteArticle(metalake, ident(metalake, name), hook));
  }

  private boolean deleteArticle(String metalake, NameIdentifier ident, TransactionHook hook) {
    return articles
        .deleteAndGet(
            ident,
            article ->
                !authorizationEnabled
                    || ArticleAccess.forRequest(metalake)
                        .authorizeMutation(article.id(), article.status()),
            hook)
        .isPresent();
  }

  private static final class TargetNameConflict extends RuntimeException {
    private final long metalakeId;

    private TargetNameConflict(long metalakeId, NameConflictException cause) {
      super(cause);
      this.metalakeId = metalakeId;
    }
  }

  private <T> T load(OperationType op, NameIdentifier ident, Supplier<T> read) {
    return events.execute(op, ident, read, (user, ignored) -> new ArticleEvent(user, ident, op));
  }

  private <T> T list(
      OperationType op, NameIdentifier ident, Supplier<T> read, ToIntFunction<T> count) {
    return events.execute(
        op,
        ident,
        read,
        (user, result) -> new ArticleListEvent(user, ident, op, count.applyAsInt(result)));
  }

  private <T> T write(OperationType op, NameIdentifier ident, Function<TransactionHook, T> action) {
    if (!events.enabled()) {
      return action.apply(policy);
    }
    var hook = new MutationHook(op);
    return events.execute(
        op,
        ident,
        () -> action.apply(hook),
        (user, ignored) -> {
          ArticleMutationEvent event = hook.event;
          if (event != null && SqlSessions.hasActiveSession()) {
            // Nested writes belong to their caller's transaction, which can still roll back.
            SqlSessions.afterCompletion(committed -> events.complete(event, committed));
            return null;
          }
          return event;
        });
  }

  /** Captures the effective, locked relation sets before the response projection filters them. */
  private final class MutationHook implements TransactionHook {
    private final OperationType operation;
    @Nullable private ArticleMutationEvent event;

    private MutationHook(OperationType operation) {
      this.operation = operation;
    }

    @Override
    public void beforeChange(
        KnowledgeBaseArticleEntity before, @Nullable KnowledgeBaseArticleEntity after) {
      policy.beforeChange(before, after);
    }

    @Override
    public void onChange(
        @Nullable KnowledgeBaseArticleEntity before, @Nullable KnowledgeBaseArticleEntity after) {
      onChange(before, after, before == null);
    }

    @Override
    public void onChange(
        @Nullable KnowledgeBaseArticleEntity before,
        @Nullable KnowledgeBaseArticleEntity after,
        boolean bodyChanged) {
      policy.onChange(before, after, bodyChanged);
      var article = after == null ? before : after;
      String initialOwner =
          before == null && authorizationEnabled ? article.auditInfo().creator() : null;
      event =
          new ArticleMutationEvent(
              PrincipalUtils.getCurrentUserName(),
              article.nameIdentifier(),
              operation,
              before,
              after,
              bodyChanged,
              initialOwner);
    }
  }

  private static KnowledgeBaseArticleEntity visible(
      KnowledgeBaseArticleEntity article,
      ArticleDomains domains,
      ArticleTerms terms,
      ArticleAssets assets) {
    var projected = terms.visible(domains.visible(article), ArticleListFilter.DEFAULT_LIMIT, 0);
    if (article.bindings().stream().anyMatch(b -> !"GLOSSARY_TERM".equals(b.targetType()))) {
      projected = assets.preview(terms.lake(), projected, ArticleListFilter.DEFAULT_LIMIT, 0);
    }
    return withOwner(projected);
  }

  private static KnowledgeBaseArticleEntity withOwner(KnowledgeBaseArticleEntity article) {
    var relations =
        OwnerMetaService.getInstance()
            .listOwnersByObjectIds(
                article.namespace().level(0),
                Map.of(article.id(), article.nameIdentifier()),
                article.type());
    if (relations.isEmpty()) {
      return article;
    }
    var owner = relations.get(0).targetEntity();
    return article.toBuilder()
        .withOwner(
            new ArticleSearch.DirectOwner(owner.name(), Owner.Type.valueOf(owner.type().name())))
        .build();
  }

  private void requireEdit(String metalake, KnowledgeBaseArticleEntity article) {
    if (authorizationEnabled) {
      ArticleAccess.forRequest(metalake)
          .requireEdit(article.nameIdentifier(), article.id(), article.status());
    }
  }

  private <T, R> R readArticle(
      NameIdentifier ident,
      Supplier<T> fetch,
      BiConsumer<ArticleAccess, T> checkVisibility,
      Function<T, R> project) {
    return SqlSessions.readSnapshotOrJoin(
        () -> {
          if (!authorizationEnabled) {
            return project.apply(loadStored(ident, fetch));
          }
          ArticleAccess access = ArticleAccess.forRequest(NameIdentifierUtil.getMetalake(ident));
          if (access.lakeViewDenied()) {
            throw new NoSuchKnowledgeBaseArticleException("Article %s does not exist", ident);
          }
          T result = loadStored(ident, fetch);
          checkVisibility.accept(access, result);
          return project.apply(result);
        });
  }

  private static <T> T loadStored(NameIdentifier ident, Supplier<T> fetch) {
    try {
      return fetch.get();
    } catch (NoSuchEntityException missing) {
      throw new NoSuchKnowledgeBaseArticleException(missing, "Article %s does not exist", ident);
    }
  }

  private static NameIdentifier ident(String metalake, String name) {
    return NameIdentifier.of(metalake, KnowledgeBaseArticle.normalizeName(name));
  }

  private static NameIdentifier requested(String metalake, @Nullable String name) {
    // A listener can observe failed validation of an addressable name.
    return StringUtils.isEmpty(name)
        ? NameIdentifier.of(metalake)
        : NameIdentifier.of(metalake, Normalizer.normalize(name, Normalizer.Form.NFC));
  }

  private String nextAvailableName(String metalake, String title, long start) {
    for (long offset = start; ; offset += NAME_LOOKUP_BATCH) {
      List<String> candidates = new ArrayList<>(NAME_LOOKUP_BATCH);
      for (int i = 0; i < NAME_LOOKUP_BATCH; i++) {
        candidates.add(ArticleEdits.generatedName(title, offset + i));
      }
      Set<String> occupied = articles.occupiedNames(metalake, candidates);
      for (String candidate : candidates) {
        if (!occupied.contains(candidate)) {
          return candidate;
        }
      }
    }
  }

  private static String encode(long metalakeId, long articleId, long revision) {
    byte[] token =
        ByteBuffer.allocate(TOKEN_BYTES)
            .putLong(metalakeId)
            .putLong(articleId)
            .putLong(revision)
            .array();
    return Base64.getUrlEncoder().withoutPadding().encodeToString(token);
  }

  private static ExpectedRevision decode(String token) {
    Preconditions.checkArgument(
        token.length() == TOKEN_BYTES * 4 / 3, "Invalid Article revision token");
    ByteBuffer bytes = ByteBuffer.wrap(Base64.getUrlDecoder().decode(token));
    Preconditions.checkArgument(bytes.remaining() == TOKEN_BYTES, "Invalid Article revision token");
    long lake = bytes.getLong();
    long article = bytes.getLong();
    long revision = bytes.getLong();
    Preconditions.checkArgument(revision > 0, "Invalid Article revision token");
    return new ExpectedRevision(lake, article, revision);
  }
}
