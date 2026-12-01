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

import com.google.common.collect.Lists;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege.Name;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchKnowledgeBaseArticleException;
import org.apache.gravitino.glossary.GlossaryAccess;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.storage.relational.mapper.ArticleSummaryMapper;
import org.apache.gravitino.storage.relational.mapper.DomainMetaMapper;
import org.apache.gravitino.storage.relational.po.DomainPO;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.ArticleIdentityAndStatus;
import org.apache.gravitino.storage.relational.service.MetalakeMetaService;
import org.apache.gravitino.storage.relational.session.SqlSessions;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/** Checks governing domain definition privileges and ownership of the observed Article ID. */
public final class ArticleAccess {
  private final GravitinoAuthorizer authorizer;
  private final Principal principal;
  private final String metalake;
  private final AuthorizationRequestContext context;
  private final GlossaryAccess definitions;
  private final Map<Long, List<String>> domains = new HashMap<>();
  private final Map<Long, Boolean> owners = new HashMap<>();

  private ArticleAccess(
      GravitinoAuthorizer authorizer,
      Principal principal,
      String metalake,
      AuthorizationRequestContext context) {
    this.authorizer = authorizer;
    this.principal = principal;
    this.metalake = metalake;
    this.context = context;
    definitions = GlossaryAccess.forArticles(authorizer, principal, metalake, context);
  }

  static ArticleAccess forRequest(String metalake) {
    return new ArticleAccess(
        GravitinoEnv.getInstance().gravitinoAuthorizer(),
        PrincipalUtils.getCurrentPrincipal(),
        metalake,
        new AuthorizationRequestContext());
  }

  /** Applies ordinary Article visibility to a generic metadata read. */
  public static boolean canRead(
      GravitinoAuthorizer authorizer,
      Principal principal,
      String metalake,
      MetadataObject object,
      AuthorizationRequestContext context) {
    if (object == null || object.type() != MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE) {
      return false;
    }
    ArticleAccess access = new ArticleAccess(authorizer, principal, metalake, context);
    NameIdentifier ident = NameIdentifier.of(metalake, object.name());
    return SqlSessions.hasActiveSession()
        ? access.canRead(ident)
        : SqlSessions.readSnapshot(() -> access.canRead(ident));
  }

  void preload(long lakeId, Collection<Long> ids) {
    // List/search callers preload one complete window at a time.
    domains.clear();
    owners.clear();
    if (ids.isEmpty()) return;
    for (List<Long> batch : Lists.partition(List.copyOf(ids), 500)) {
      for (long id : batch) domains.put(id, new ArrayList<>());
      SessionUtils.getWithoutCommit(ArticleSummaryMapper.class, m -> m.domains(lakeId, batch))
          .forEach(row -> domains.get(row.articleId()).add(row.name()));
    }
  }

  boolean lakeViewDenied() {
    return definitions.lakeViewDenied();
  }

  boolean canCreate(DomainEntity domain) {
    return definitions.effective(Name.VIEW_DEFINITION, domain)
        && definitions.effective(Name.CREATE_DEFINITION, domain);
  }

  @Nullable
  Set<Long> readableDomainIds(@Nullable Set<Long> filter) {
    var rows =
        SessionUtils.getWithoutCommit(
            DomainMetaMapper.class, mapper -> mapper.listDomainPOsByMetalake(metalake));
    Set<Long> visible = new HashSet<>();
    for (var row : rows) {
      if ((filter == null || filter.contains(row.domainId()))
          && definitions.effective(
              Name.VIEW_DEFINITION, DomainPO.fromDomainPO(row, NamespaceUtil.ofDomain(metalake)))) {
        visible.add(row.domainId());
      }
    }
    // Large selections use the per-Article check without exceeding the backend parameter limit.
    if (visible.size() == rows.size() || visible.size() > 1000) return filter;
    return visible;
  }

  void preloadOwners(List<Long> draftIds) {
    List<Long> eligible =
        draftIds.stream()
            .filter(
                id ->
                    allowed(id, Name.VIEW_DEFINITION)
                        && !allowed(id, Name.MANAGE_DEFINITIONS)
                        && allowed(id, Name.CREATE_DEFINITION))
            .toList();
    if (eligible.isEmpty()) return;
    Set<Long> owned = authorizer.ownedArticleIds(principal, metalake, eligible, context);
    eligible.forEach(id -> owners.put(id, owned.contains(id)));
  }

  boolean canRead(long id, ArticleStatus status) {
    return allowed(id, Name.VIEW_DEFINITION) && (status != ArticleStatus.DRAFT || canEdit(id));
  }

  List<KnowledgeBaseArticleEntity> visibleArticles(List<KnowledgeBaseArticleEntity> articles) {
    if (articles.isEmpty()) return List.of();
    preload(
        MetalakeMetaService.getInstance().getMetalakeIdByName(metalake),
        articles.stream().map(KnowledgeBaseArticleEntity::id).toList());
    preloadOwners(
        articles.stream()
            .filter(a -> a.status() == ArticleStatus.DRAFT)
            .map(KnowledgeBaseArticleEntity::id)
            .toList());
    return articles.stream().filter(a -> canRead(a.id(), a.status())).toList();
  }

  void requireRead(NameIdentifier ident, long id, ArticleStatus status) {
    if (!canRead(id, status)) {
      throw new NoSuchKnowledgeBaseArticleException("Article %s does not exist", ident);
    }
  }

  void requireEdit(KnowledgeBaseArticleEntity article) {
    if (!authorizeMutation(article)) {
      throw new NoSuchKnowledgeBaseArticleException(
          "Article %s does not exist", article.nameIdentifier());
    }
  }

  /** Returns false for hidden Articles and rejects writes to visible read-only Articles. */
  boolean authorizeMutation(KnowledgeBaseArticleEntity article) {
    if (!allowed(article.id(), Name.VIEW_DEFINITION)) {
      return false;
    }
    if (canEdit(article.id())) {
      return true;
    }
    if (article.status() == ArticleStatus.DRAFT) {
      return false;
    }
    throw new ForbiddenException(
        "Editing or deleting an Article requires MANAGE_DEFINITIONS or ownership with CREATE_DEFINITION");
  }

  private boolean canRead(NameIdentifier ident) {
    if (lakeViewDenied()) return false;
    ArticleIdentityAndStatus article;
    try {
      article = KnowledgeBaseArticleMetaService.getInstance().getIdentityAndStatus(ident);
    } catch (NoSuchEntityException absent) {
      return false;
    }
    return canRead(article.articleId(), article.status());
  }

  private boolean canEdit(long id) {
    return allowed(id, Name.MANAGE_DEFINITIONS)
        || (allowed(id, Name.CREATE_DEFINITION)
            && owners.computeIfAbsent(
                id, key -> authorizer.isArticleOwner(principal, metalake, key, context)));
  }

  private boolean allowed(long id, Name privilege) {
    if (!domains.containsKey(id)) {
      preload(MetalakeMetaService.getInstance().getMetalakeIdByName(metalake), List.of(id));
    }
    List<String> names = domains.get(id);
    return !names.isEmpty() && definitions.effective(privilege, names);
  }
}
