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

import java.security.Principal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege.Name;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.meta.NamespacedEntityId;
import org.apache.gravitino.storage.relational.service.SchemaMetaService;
import org.apache.gravitino.utils.HierarchicalSchemaUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/** Applies the ordinary asset load privileges to IDs observed in the binding operation. */
final class ArticleAssetAccess {
  private final String metalake;
  private final GravitinoAuthorizer authorizer;
  private final Principal principal;
  private final AuthorizationRequestContext context;
  private final Map<MetadataObject, Long> observed = new HashMap<>();

  private ArticleAssetAccess(String metalake) {
    this.metalake = metalake;
    authorizer = bindingAuthorizer();
    principal = PrincipalUtils.getCurrentPrincipal();
    context =
        new AuthorizationRequestContext(
            metalake, scope -> Optional.ofNullable(observed.get(scope)));
  }

  static GravitinoAuthorizer bindingAuthorizer() {
    var authorizer = GravitinoEnv.getInstance().gravitinoAuthorizer();
    if (!authorizer.supportsResolvedTargetAuthorization()) {
      throw new ForbiddenException("The configured authorizer cannot check asset bindings by ID");
    }
    return authorizer;
  }

  static BiPredicate<ArticleObjectIdentifier, NamespacedEntityId> forSnapshot(
      String metalake, boolean enabled) {
    return enabled ? new ArticleAssetAccess(metalake)::readable : (object, ids) -> true;
  }

  private boolean readable(ArticleObjectIdentifier object, NamespacedEntityId ids) {
    List<MetadataObject> scopes = new ArrayList<>();
    scopes.add(MetadataObjects.of(List.of(metalake), MetadataObject.Type.METALAKE));
    List<String> names = new ArrayList<>(object.namespace());
    names.add(object.name());
    scopes.add(MetadataObjects.of(names.subList(0, 1), MetadataObject.Type.CATALOG));
    if (names.size() >= 2) {
      scopes.add(MetadataObjects.of(names.subList(0, 2), MetadataObject.Type.SCHEMA));
      // JCasbin also evaluates ownership, grants and denies on logical ancestor schemas.
      String catalog = names.get(0);
      var ancestors =
          HierarchicalSchemaUtil.getAncestorNames(
                  names.get(1), HierarchicalSchemaUtil.schemaSeparator())
              .stream()
              .map(name -> NameIdentifier.of(metalake, catalog, name))
              .toList();
      if (!observed.containsKey(scopes.get(2)) && !ancestors.isEmpty()) {
        for (var ancestor : SchemaMetaService.getInstance().batchGetSchemaByIdentifier(ancestors)) {
          observed.put(
              MetadataObjects.of(List.of(catalog, ancestor.name()), MetadataObject.Type.SCHEMA),
              ancestor.id());
        }
      }
    }
    if (names.size() >= 3) {
      MetadataObject.Type leaf =
          object.type() == MetadataObject.Type.COLUMN ? MetadataObject.Type.TABLE : object.type();
      scopes.add(MetadataObjects.of(names.subList(0, 3), leaf));
    }
    long[] chain = ids.fullIds();
    for (int i = 0; i < scopes.size(); i++) {
      observed.put(scopes.get(i), chain[i]);
    }
    if (owns(scopes.get(0)) || owns(scopes.get(1))) {
      return true;
    }
    if (!effective(Name.USE_CATALOG, scopes.subList(0, 2))) {
      return false;
    }
    if (scopes.size() == 2 || owns(scopes.get(2))) {
      return true;
    }
    if (!effective(Name.USE_SCHEMA, scopes.subList(0, 3))) {
      return false;
    }
    if (scopes.size() == 3 || owns(scopes.get(3))) {
      return true;
    }
    return switch (scopes.get(3).type()) {
      case TABLE -> effective(Name.SELECT_TABLE, scopes) || effective(Name.MODIFY_TABLE, scopes);
      case VIEW -> effective(Name.SELECT_VIEW, scopes);
      case FILESET -> effective(Name.READ_FILESET, scopes) || effective(Name.WRITE_FILESET, scopes);
      case TOPIC -> effective(Name.CONSUME_TOPIC, scopes) || effective(Name.PRODUCE_TOPIC, scopes);
      case MODEL -> effective(Name.USE_MODEL, scopes);
      case SEMANTIC_MODEL ->
          effective(Name.USE_SEMANTIC_MODEL, scopes)
              || effective(Name.MODIFY_SEMANTIC_MODEL, scopes);
      default -> throw new IllegalStateException("Unexpected asset scope " + scopes.get(3).type());
    };
  }

  private boolean owns(MetadataObject scope) {
    return authorizer.isOwner(principal, metalake, scope, context);
  }

  private boolean effective(Name privilege, List<MetadataObject> scopes) {
    boolean allowed = false;
    for (MetadataObject scope : scopes) {
      if (authorizer.deny(principal, metalake, scope, privilege, context)) {
        return false;
      }
      allowed = allowed || authorizer.authorize(principal, metalake, scope, privilege, context);
    }
    return allowed;
  }
}
