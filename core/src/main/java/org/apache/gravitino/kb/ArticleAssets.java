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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity.EntityType;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.CapabilityHelpers;
import org.apache.gravitino.connector.capability.Capability;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity.Binding;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.storage.relational.RelationalEntityStoreIdResolver;
import org.apache.gravitino.storage.relational.mapper.KnowledgeBaseArticleMapper;
import org.apache.gravitino.storage.relational.mapper.KnowledgeBaseArticleMapper.AssetRow;
import org.apache.gravitino.storage.relational.service.LiveEndpointService;
import org.apache.gravitino.storage.relational.service.LiveEndpointService.Endpoint;
import org.apache.gravitino.storage.relational.utils.SessionUtils;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;

/** Plans Article asset edits and projects live, readable bindings in stable ID order. */
final class ArticleAssets {
  private static final int BATCH_SIZE = 128;
  private final String metalake;
  private final boolean authorization;

  ArticleAssets(String metalake, boolean authorization) {
    this.metalake = metalake;
    this.authorization = authorization;
  }

  record Edit(boolean add, List<ArticleObjectIdentifier> objects) {}

  record Plan(List<Edit> edits, Map<ArticleObjectIdentifier, Endpoint> targets) {
    Set<Binding> apply(Set<Binding> before) {
      Set<Binding> result = new HashSet<>(before);
      for (Edit edit : edits) {
        for (var object : edit.objects()) {
          Binding binding = new Binding(object.type().name(), targets.get(object).ids().entityId());
          if (edit.add()) {
            result.add(binding);
          } else {
            result.remove(binding);
          }
        }
      }
      return result;
    }
  }

  static List<Edit> edits(KnowledgeBaseArticleChange[] changes) {
    List<Edit> result = new ArrayList<>();
    for (var change : changes) {
      if (change instanceof KnowledgeBaseArticleChange.AddObjects add) {
        result.add(new Edit(true, add.getObjects()));
      } else if (change instanceof KnowledgeBaseArticleChange.RemoveObjects remove) {
        result.add(new Edit(false, remove.getObjects()));
      }
    }
    return result;
  }

  Plan plan(List<Edit> edits) {
    if (authorization) {
      ArticleAssetAccess.bindingAuthorizer();
    }
    var objects = edits.stream().flatMap(edit -> edit.objects().stream()).distinct().toList();
    return new Plan(edits, resolve(objects));
  }

  Set<Binding> lock(long lake, Plan plan) {
    Set<Binding> locked = lockTargets(plan);
    checkEdits(lake, plan, Set.of());
    return locked;
  }

  Set<Binding> lockTargets(Plan plan) {
    if (plan.targets().isEmpty()) {
      return Set.of();
    }
    try {
      LiveEndpointService.lockLiveEndpoints(plan.targets().values());
    } catch (NoSuchEntityException missing) {
      throw new NoSuchMetadataObjectException(
          missing, "Article binding target no longer exists: %s", missing.getMessage());
    }
    Set<Binding> locked = new HashSet<>();
    for (var endpoint : plan.targets().values()) {
      locked.add(new Binding(endpoint.type().name(), endpoint.ids().entityId()));
    }
    return locked;
  }

  void checkEdits(long lake, Plan plan, Set<Binding> before) {
    if (plan.targets().isEmpty()) {
      return;
    }
    var access = ArticleAssetAccess.forSnapshot(metalake, authorization);
    Set<Endpoint> checked = new HashSet<>();
    for (Edit edit : plan.edits()) {
      for (var object : edit.objects()) {
        var endpoint = plan.targets().get(object);
        var binding = new Binding(endpoint.type().name(), endpoint.ids().entityId());
        // Only a removal of the same stable ID already bound under the Article lock is exempt.
        if ((edit.add() || !before.contains(binding)) && checked.add(endpoint)) {
          check(lake, endpoint, access);
        }
      }
    }
  }

  Binding readableTarget(long lake, ArticleObjectIdentifier object) {
    var access = ArticleAssetAccess.forSnapshot(metalake, authorization);
    return check(lake, resolve(List.of(object)).get(object), access);
  }

  record Window(AssetBindingPage page, Set<Binding> ids) {}

  KnowledgeBaseArticleEntity preview(
      long lake, KnowledgeBaseArticleEntity article, int limit, int offset) {
    // An Article may have bindings created before switching to a different authorizer.
    boolean canPreview =
        !authorization
            || GravitinoEnv.getInstance()
                .gravitinoAuthorizer()
                .supportsResolvedTargetAuthorization();
    var window =
        canPreview
            ? window(lake, article.id(), limit, offset)
            : new Window(new AssetBindingPage(List.of(), false), Set.of());
    Set<Binding> bindings = new HashSet<>(window.ids());
    article.bindings().stream()
        .filter(b -> "GLOSSARY_TERM".equals(b.targetType()))
        .forEach(bindings::add);
    return article.toBuilder()
        .withBindings(bindings)
        .withObjects(window.page().objects())
        .withObjectsHasMore(window.page().hasMore())
        .build();
  }

  Window window(long lake, long article, int limit, int offset) {
    return window(
        lake,
        article,
        limit,
        offset,
        ArticleAssetAccess.forSnapshot(metalake, authorization),
        this::readableIdentifier);
  }

  AssetBindingPage identifiersForEdit(long lake, long article, int limit, int offset) {
    if (authorization) {
      ArticleAssetAccess.bindingAuthorizer();
    }
    return window(lake, article, limit, offset, (object, ids) -> true, this::pageIdentifier).page();
  }

  private Window window(
      long lake,
      long article,
      int limit,
      int offset,
      BiPredicate<ArticleObjectIdentifier, NamespacedEntityId> access,
      BiFunction<Target, Map<String, Capability>, ArticleObjectIdentifier> identifier) {
    List<ArticleObjectIdentifier> objects = new ArrayList<>();
    Set<Binding> visible = new HashSet<>();
    Binding cursor = null;
    int remaining = offset;
    Map<String, Capability> capabilities = new HashMap<>();
    while (true) {
      Binding after = cursor;
      List<Binding> rows;
      Map<Binding, Target> live;
      try {
        rows =
            SessionUtils.getWithoutCommit(
                KnowledgeBaseArticleMapper.class,
                mapper -> mapper.boundAssets(lake, article, after, BATCH_SIZE));
        live = liveTargets(lake, rows);
      } finally {
        // Each keyset cursor is used only once. Keep the caller's JDBC snapshot, but release
        // the mapper results before advancing to another batch or returning a partial page.
        SessionUtils.clearSessionCache();
      }
      for (Binding binding : rows) {
        Target target = live.get(binding);
        if (target == null || !access.test(target.object(), target.ids())) {
          continue;
        }
        if (remaining > 0) {
          remaining--;
        } else if (objects.size() == limit) {
          return new Window(new AssetBindingPage(objects, true), visible);
        } else {
          objects.add(identifier.apply(target, capabilities));
          visible.add(binding);
        }
      }
      if (rows.size() < BATCH_SIZE) {
        return new Window(new AssetBindingPage(objects, false), visible);
      }
      cursor = rows.get(rows.size() - 1);
    }
  }

  record Target(ArticleObjectIdentifier object, NamespacedEntityId ids) {}

  private Map<ArticleObjectIdentifier, Endpoint> resolve(List<ArticleObjectIdentifier> objects) {
    Map<ArticleObjectIdentifier, Endpoint> targets = new HashMap<>();
    Map<ArticleObjectIdentifier, NameIdentifier> columns = new HashMap<>();
    var resolver = new RelationalEntityStoreIdResolver();
    for (var object : objects) {
      var type = EntityType.valueOf(object.type().name());
      try {
        var name = normalizedName(object);
        if (type == EntityType.COLUMN) {
          columns.put(object, name);
        } else {
          targets.put(object, new Endpoint(name, type, resolver.getEntityIds(name, type)));
        }
      } catch (NotFoundException missing) {
        throw new NoSuchMetadataObjectException(
            missing, "Article binding target %s does not exist", object);
      }
    }
    try {
      var ids = LiveEndpointService.resolveColumnIds(columns.values());
      columns.forEach(
          (object, name) ->
              targets.put(object, new Endpoint(name, EntityType.COLUMN, ids.get(name))));
    } catch (NoSuchEntityException missing) {
      throw new NoSuchMetadataObjectException(
          missing, "Article binding target does not exist: %s", missing.getMessage());
    }
    return targets;
  }

  private NameIdentifier normalizedName(ArticleObjectIdentifier object) {
    List<String> components = new ArrayList<>();
    components.add(metalake);
    components.addAll(object.namespace());
    components.add(object.name());
    var name = NameIdentifier.of(components.toArray(String[]::new));
    if (object.type() == MetadataObject.Type.CATALOG) {
      return name;
    }
    var env = GravitinoEnv.getInstance();
    return CapabilityHelpers.normalizeMetadataIdentifier(
        name,
        Capability.Scope.valueOf(object.type().name()),
        env.catalogManager(),
        env::entityStore);
  }

  private ArticleObjectIdentifier readableIdentifier(
      Target target, Map<String, Capability> capabilities) {
    return switch (target.object().type()) {
      case TABLE, COLUMN -> pageIdentifier(target, capabilities);
      default -> target.object();
    };
  }

  private ArticleObjectIdentifier pageIdentifier(
      Target target, Map<String, Capability> capabilities) {
    var stored = target.object();
    if (stored.type() == MetadataObject.Type.CATALOG) {
      return stored;
    }
    var parts = new ArrayList<>(stored.namespace());
    parts.add(stored.name());
    String catalog = parts.get(0);
    var capability =
        capabilities.computeIfAbsent(
            catalog,
            key ->
                GravitinoEnv.getInstance()
                    .catalogManager()
                    .doWithCatalog(NameIdentifier.of(metalake, key), c -> c.capability()));
    // Schema is the second component of every non-catalog identifier. Columns use the
    // containing table's input name; semantic model and column leaf names retain their spelling.
    boolean exact = encodeInputName(parts, 1, capability, Capability.Scope.SCHEMA);
    if (parts.size() > 2 && stored.type() != MetadataObject.Type.SEMANTIC_MODEL) {
      Capability.Scope scope =
          stored.type() == MetadataObject.Type.COLUMN
              ? Capability.Scope.TABLE
              : Capability.Scope.valueOf(stored.type().name());
      exact &= encodeInputName(parts, 2, capability, scope);
    }
    String leaf = parts.remove(parts.size() - 1);
    var result = ArticleObjectIdentifier.of(stored.type(), parts, leaf);
    if (!exact) {
      // Some connectors resolve a folded table name back to a unique physical name.
      var resolved = resolve(List.of(result)).get(result);
      if (!Arrays.equals(resolved.ids().fullIds(), target.ids().fullIds())) {
        throw new IllegalStateException(
            "Catalog cannot represent Article binding target " + stored);
      }
    }
    return result;
  }

  private static boolean encodeInputName(
      List<String> parts, int index, Capability capability, Capability.Scope scope) {
    String stored = parts.get(index);
    if (stored.equals(capability.normalizeName(scope, stored))) {
      return true;
    }
    // Quote only when the catalog recognizes SQL identifier quoting and recovers the exact
    // stored name. Other catalogs use their normal physical-name resolution.
    String quoted = "\"" + stored.replace("\"", "\"\"") + "\"";
    if (stored.equals(capability.normalizeName(scope, quoted))) {
      parts.set(index, quoted);
      return true;
    }
    return false;
  }

  private static Binding check(
      long lake,
      Endpoint endpoint,
      BiPredicate<ArticleObjectIdentifier, NamespacedEntityId> access) {
    var ident = endpoint.identifier();
    var parents = Arrays.asList(ident.namespace().levels());
    var object =
        ArticleObjectIdentifier.of(
            MetadataObject.Type.valueOf(endpoint.type().name()),
            parents.subList(1, parents.size()),
            ident.name());
    var ids = endpoint.ids();
    if (ids.namespaceIds()[0] != lake || !access.test(object, ids)) {
      throw new NoSuchMetadataObjectException("Article binding target %s does not exist", object);
    }
    return new Binding(object.type().name(), ids.entityId());
  }

  private static Map<Binding, Target> liveTargets(long lake, List<Binding> rows) {
    Map<Binding, Target> result = new HashMap<>();
    String separator = HierarchicalSchemaUtil.schemaSeparator();
    var groups =
        rows.stream()
            .collect(
                Collectors.groupingBy(
                    Binding::targetType,
                    Collectors.mapping(Binding::targetId, Collectors.toList())));
    groups.forEach(
        (name, ids) -> {
          MetadataObject.Type type = MetadataObject.Type.valueOf(name);
          for (AssetRow row :
              SessionUtils.getWithoutCommit(
                  KnowledgeBaseArticleMapper.class, mapper -> mapper.liveAssets(lake, type, ids))) {
            List<String> parents = new ArrayList<>();
            List<Long> chain = new ArrayList<>(List.of(lake));
            if (row.catalogId() != null) {
              parents.add(row.catalogName());
              chain.add(row.catalogId());
            }
            if (row.schemaId() != null) {
              parents.add(HierarchicalSchemaUtil.physicalToLogical(row.schemaName(), separator));
              chain.add(row.schemaId());
            }
            if (row.tableId() != null) {
              parents.add(row.tableName());
              chain.add(row.tableId());
            }
            String targetName =
                type == MetadataObject.Type.SCHEMA
                    ? HierarchicalSchemaUtil.physicalToLogical(row.name(), separator)
                    : row.name();
            result.put(
                new Binding(name, row.id()),
                new Target(
                    ArticleObjectIdentifier.of(type, parents, targetName),
                    new NamespacedEntityId(
                        row.id(), chain.stream().mapToLong(Long::longValue).toArray())));
          }
        });
    return result;
  }
}
