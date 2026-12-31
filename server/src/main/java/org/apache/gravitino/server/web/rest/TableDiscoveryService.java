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
package org.apache.gravitino.server.web.rest;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import javax.inject.Inject;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.catalog.CatalogDispatcher;
import org.apache.gravitino.catalog.SchemaDispatcher;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.discovery.TableAccessRequest;
import org.apache.gravitino.discovery.TableSummary;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.server.authorization.GravitinoAuthorizerProvider;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Service for opt-in {@code BROWSE} discovery of approved table summaries and routing table access
 * requests to administrator-configured approval destinations.
 */
public class TableDiscoveryService {

  private static final int DEFAULT_LIMIT = 50;
  private static final int MAX_LIMIT = 200;

  private final CatalogDispatcher catalogs;
  private final SchemaDispatcher schemas;
  private final TableDispatcher tables;
  private final Supplier<GravitinoAuthorizer> authorizer;

  /**
   * Creates a {@link TableDiscoveryService} wired to server dispatchers.
   *
   * @param catalogs The catalog dispatcher.
   * @param schemas The schema dispatcher.
   * @param tables The table dispatcher.
   */
  @Inject
  public TableDiscoveryService(
      CatalogDispatcher catalogs, SchemaDispatcher schemas, TableDispatcher tables) {
    this(
        catalogs,
        schemas,
        tables,
        () -> GravitinoAuthorizerProvider.getInstance().getGravitinoAuthorizer());
  }

  TableDiscoveryService(
      CatalogDispatcher catalogs,
      SchemaDispatcher schemas,
      TableDispatcher tables,
      Supplier<GravitinoAuthorizer> authorizer) {
    this.catalogs = catalogs;
    this.schemas = schemas;
    this.tables = tables;
    this.authorizer = authorizer;
  }

  /**
   * Searches discoverable tables in a metalake, returning only qualified names and explicitly
   * approved descriptions. Hidden columns, tags, and raw comments never affect matches or counts.
   *
   * @param metalake The metalake name.
   * @param query Optional case-insensitive substring filter over qualified name and approved
   *     description.
   * @param catalogFilter Optional catalog name filter.
   * @param schemaFilter Optional schema name filter (requires {@code catalogFilter}).
   * @param limit Maximum number of summaries to return.
   * @return List of visible {@link TableSummary} entries.
   */
  public List<TableSummary> searchTableSummaries(
      String metalake,
      @Nullable String query,
      @Nullable String catalogFilter,
      @Nullable String schemaFilter,
      int limit) {
    int effectiveLimit = limit <= 0 ? DEFAULT_LIMIT : Math.min(limit, MAX_LIMIT);
    String normalizedQuery =
        StringUtils.isBlank(query) ? null : query.trim().toLowerCase(Locale.ROOT);

    List<TableSummary> results = new ArrayList<>();
    NameIdentifier[] catalogIdents =
        StringUtils.isNotBlank(catalogFilter)
            ? new NameIdentifier[] {NameIdentifierUtil.ofCatalog(metalake, catalogFilter)}
            : catalogs.listCatalogs(NamespaceUtil.ofCatalog(metalake));

    for (NameIdentifier catalogIdent : catalogIdents) {
      Catalog catalog = catalogs.loadCatalog(catalogIdent);
      if (catalog.type() != Catalog.Type.RELATIONAL) {
        continue;
      }
      NameIdentifier[] schemaIdents =
          StringUtils.isNotBlank(schemaFilter)
              ? new NameIdentifier[] {
                NameIdentifierUtil.ofSchema(metalake, catalogIdent.name(), schemaFilter)
              }
              : schemas.listSchemas(NamespaceUtil.ofSchema(metalake, catalogIdent.name()));

      for (NameIdentifier schemaIdent : schemaIdents) {
        NameIdentifier[] tableIdents =
            tables.listTables(
                NamespaceUtil.ofTable(metalake, catalogIdent.name(), schemaIdent.name()));
        for (NameIdentifier tableIdent : tableIdents) {
          if (!canDiscoverTable(tableIdent)) {
            continue;
          }
          Table table = tables.loadTable(tableIdent);
          String approvedDescription =
              table.properties() == null
                  ? null
                  : table.properties().get(Table.PROPERTY_APPROVED_DESCRIPTION);
          NameIdentifier qualifiedName =
              NameIdentifier.of(catalogIdent.name(), schemaIdent.name(), tableIdent.name());
          if (matchesSummary(qualifiedName, approvedDescription, normalizedQuery)) {
            results.add(new TableSummary(qualifiedName, approvedDescription));
            if (results.size() >= effectiveLimit) {
              return results;
            }
          }
        }
      }
    }
    return results;
  }

  /**
   * Routes an access request for a discoverable table to an administrator-configured approval
   * destination without granting access or overriding any {@code DENY}.
   *
   * @param metalake The metalake name.
   * @param catalogName The catalog name.
   * @param schemaName The schema name.
   * @param tableName The table name.
   * @param requestedAction The requested privilege/action (defaults to {@code SELECT_TABLE}).
   * @return The {@link TableAccessRequest} routing result and missing-privilege explanation.
   * @throws ForbiddenException If the table is hidden (not discoverable by the caller).
   */
  public TableAccessRequest routeAccessRequest(
      String metalake,
      String catalogName,
      String schemaName,
      String tableName,
      @Nullable String requestedAction) {
    NameIdentifier fullTableIdent =
        NameIdentifierUtil.ofTable(metalake, catalogName, schemaName, tableName);
    if (!canDiscoverTable(fullTableIdent)) {
      throw new ForbiddenException(
          "Table %s.%s.%s is not discoverable by the current user",
          catalogName, schemaName, tableName);
    }

    String action =
        StringUtils.isBlank(requestedAction)
            ? Privilege.Name.SELECT_TABLE.name()
            : requestedAction.trim().toUpperCase(Locale.ROOT);

    Catalog catalog = catalogs.loadCatalog(NameIdentifierUtil.ofCatalog(metalake, catalogName));
    Table table = tables.loadTable(fullTableIdent);

    List<String> missingPrivileges = computeMissingPrivileges(fullTableIdent, action);
    String template = resolveUrlTemplate(catalog, table);
    NameIdentifier qualified = NameIdentifier.of(catalogName, schemaName, tableName);

    if (StringUtils.isBlank(template)) {
      return new TableAccessRequest(
          qualified,
          action,
          null,
          missingPrivileges,
          "No approval destination URL is configured for this table or catalog");
    }

    String renderedUrl = renderApprovalUrl(template, qualified, action);
    return new TableAccessRequest(
        qualified,
        action,
        renderedUrl,
        missingPrivileges,
        "Submit an access request through the configured approval destination");
  }

  private boolean canDiscoverTable(NameIdentifier fullTableIdent) {
    GravitinoAuthorizer auth = authorizer.get();
    Principal principal = PrincipalUtils.getCurrentPrincipal();
    String metalake = fullTableIdent.namespace().level(0);
    MetadataObject tableObj =
        MetadataObjects.of(
            List.of(
                fullTableIdent.namespace().level(1),
                fullTableIdent.namespace().level(2),
                fullTableIdent.name()),
            MetadataObject.Type.TABLE);
    AuthorizationRequestContext ctx = new AuthorizationRequestContext();

    if (auth.authorize(principal, metalake, tableObj, Privilege.Name.BROWSE, ctx)) {
      return true;
    }

    AuthorizationExpressionEvaluator loadEvaluator =
        new AuthorizationExpressionEvaluator(
            AuthorizationExpressionConstants.LOAD_TABLE_AUTHORIZATION_EXPRESSION, auth);
    Map<Entity.EntityType, NameIdentifier> context = buildEntityContext(fullTableIdent);
    return loadEvaluator.evaluate(context, ctx);
  }

  private List<String> computeMissingPrivileges(NameIdentifier fullTableIdent, String action) {
    GravitinoAuthorizer auth = authorizer.get();
    Principal principal = PrincipalUtils.getCurrentPrincipal();
    String metalake = fullTableIdent.namespace().level(0);
    String catalogName = fullTableIdent.namespace().level(1);
    String schemaName = fullTableIdent.namespace().level(2);
    AuthorizationRequestContext ctx = new AuthorizationRequestContext();

    List<String> missing = new ArrayList<>();
    MetadataObject catalogObj =
        MetadataObjects.of(List.of(catalogName), MetadataObject.Type.CATALOG);
    if (!auth.authorize(principal, metalake, catalogObj, Privilege.Name.USE_CATALOG, ctx)) {
      missing.add(Privilege.Name.USE_CATALOG.name());
    }

    MetadataObject schemaObj =
        MetadataObjects.of(List.of(catalogName, schemaName), MetadataObject.Type.SCHEMA);
    if (!auth.authorize(principal, metalake, schemaObj, Privilege.Name.USE_SCHEMA, ctx)) {
      missing.add(Privilege.Name.USE_SCHEMA.name());
    }

    Privilege.Name targetPrivilege;
    try {
      targetPrivilege = Privilege.Name.valueOf(action);
    } catch (IllegalArgumentException e) {
      targetPrivilege = Privilege.Name.SELECT_TABLE;
    }

    MetadataObject tableObj =
        MetadataObjects.of(
            List.of(catalogName, schemaName, fullTableIdent.name()), MetadataObject.Type.TABLE);
    if (!auth.authorize(principal, metalake, tableObj, targetPrivilege, ctx)) {
      missing.add(targetPrivilege.name());
    }
    return missing;
  }

  private static boolean matchesSummary(
      NameIdentifier qualifiedName,
      @Nullable String approvedDescription,
      @Nullable String normalizedQuery) {
    if (normalizedQuery == null) {
      return true;
    }
    if (qualifiedName.toString().toLowerCase(Locale.ROOT).contains(normalizedQuery)) {
      return true;
    }
    return approvedDescription != null
        && approvedDescription.toLowerCase(Locale.ROOT).contains(normalizedQuery);
  }

  @Nullable
  private static String resolveUrlTemplate(Catalog catalog, Table table) {
    if (table.properties() != null) {
      String tableTemplate = table.properties().get(Table.PROPERTY_ACCESS_REQUEST_URL_TEMPLATE);
      if (StringUtils.isNotBlank(tableTemplate)) {
        return tableTemplate;
      }
    }
    if (catalog.properties() != null) {
      String catalogTemplate = catalog.properties().get(Table.PROPERTY_ACCESS_REQUEST_URL_TEMPLATE);
      if (StringUtils.isNotBlank(catalogTemplate)) {
        return catalogTemplate;
      }
    }
    return null;
  }

  private static String renderApprovalUrl(
      String template, NameIdentifier qualifiedTable, String action) {
    String encodedTable = URLEncoder.encode(qualifiedTable.toString(), StandardCharsets.UTF_8);
    String encodedAction = URLEncoder.encode(action, StandardCharsets.UTF_8);
    String rendered = template.replace("{table}", encodedTable).replace("{action}", encodedAction);
    URI uri = URI.create(rendered);
    String scheme = uri.getScheme();
    if (!"https".equalsIgnoreCase(scheme) && !"http".equalsIgnoreCase(scheme)) {
      throw new IllegalArgumentException("Approval destination URL must use http or https scheme");
    }
    if (StringUtils.isNotBlank(uri.getUserInfo())) {
      throw new IllegalArgumentException("Approval destination URL must not contain credentials");
    }
    return rendered;
  }

  private static Map<Entity.EntityType, NameIdentifier> buildEntityContext(
      NameIdentifier fullTableIdent) {
    Map<Entity.EntityType, NameIdentifier> context = new HashMap<>();
    Namespace ns = fullTableIdent.namespace();
    context.put(Entity.EntityType.METALAKE, NameIdentifier.of(ns.level(0)));
    context.put(Entity.EntityType.CATALOG, NameIdentifier.of(ns.level(0), ns.level(1)));
    context.put(Entity.EntityType.SCHEMA, NameIdentifier.of(ns.level(0), ns.level(1), ns.level(2)));
    context.put(Entity.EntityType.TABLE, fullTableIdent);
    return context;
  }
}
