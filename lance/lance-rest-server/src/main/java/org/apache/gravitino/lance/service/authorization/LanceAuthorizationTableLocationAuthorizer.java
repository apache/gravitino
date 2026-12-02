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
package org.apache.gravitino.lance.service.authorization;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Schema;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.lance.common.ops.LanceTableLocationAuthorizer;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Authorizes caller-provided Lance table locations when metadata authorization is enabled.
 *
 * <p>Metalake and catalog owners may specify arbitrary external locations. Other callers (for
 * example users holding {@code CREATE_TABLE} or schema ownership) are restricted to locations
 * strictly inside the target schema's configured or catalog-derived root directory.
 */
public class LanceAuthorizationTableLocationAuthorizer implements LanceTableLocationAuthorizer {

  private static final String CATALOG_OR_METALAKE_OWNER_EXPRESSION =
      "ANY(OWNER, METALAKE, CATALOG)";
  private static final String FILE_SCHEME = "file";
  private static final String LOCALHOST = "localhost";

  private final Predicate<String> isCatalogOrMetalakeOwner;

  /**
   * Creates an authorizer bound to a metalake.
   *
   * @param metalakeName the metalake Lance REST is bound to.
   */
  public LanceAuthorizationTableLocationAuthorizer(String metalakeName) {
    this(catalogName -> evaluateCatalogOrMetalakeOwner(metalakeName, catalogName));
  }

  @VisibleForTesting
  LanceAuthorizationTableLocationAuthorizer(Predicate<String> isCatalogOrMetalakeOwner) {
    this.isCatalogOrMetalakeOwner = isCatalogOrMetalakeOwner;
  }

  @Override
  public void authorizeTableLocation(Catalog catalog, Schema schema, String tableLocation)
      throws ForbiddenException {
    if (isCatalogOrMetalakeOwner.test(catalog.name())) {
      return;
    }

    String schemaRoot = resolveSchemaRootLocation(catalog, schema);
    if (schemaRoot == null) {
      throw new ForbiddenException(
          "User '%s' is not authorized to specify custom table location '%s' under '%s.%s' "
              + "because neither the catalog nor the schema has a configured location",
          PrincipalUtils.getCurrentUserName(), tableLocation, catalog.name(), schema.name());
    }

    if (!isStrictlyWithinSchemaRoot(schemaRoot, tableLocation)) {
      throw new ForbiddenException(
          "User '%s' is not authorized to use table location '%s' outside schema '%s.%s' "
              + "location '%s'",
          PrincipalUtils.getCurrentUserName(),
          tableLocation,
          catalog.name(),
          schema.name(),
          schemaRoot);
    }
  }

  private static boolean evaluateCatalogOrMetalakeOwner(String metalakeName, String catalogName) {
    Map<Entity.EntityType, NameIdentifier> identifiers = new HashMap<>();
    identifiers.put(Entity.EntityType.METALAKE, NameIdentifierUtil.ofMetalake(metalakeName));
    identifiers.put(
        Entity.EntityType.CATALOG, NameIdentifierUtil.ofCatalog(metalakeName, catalogName));
    return new AuthorizationExpressionEvaluator(CATALOG_OR_METALAKE_OWNER_EXPRESSION)
        .evaluate(
            identifiers,
            new HashMap<>(),
            new AuthorizationRequestContext(),
            Optional.of(Entity.EntityType.CATALOG.name()));
  }

  @VisibleForTesting
  @Nullable
  static String resolveSchemaRootLocation(Catalog catalog, Schema schema) {
    String schemaLocation =
        schema.properties() == null ? null : schema.properties().get(Schema.PROPERTY_LOCATION);
    if (StringUtils.isNotBlank(schemaLocation)) {
      return schemaLocation.trim();
    }
    String catalogLocation =
        catalog.properties() == null ? null : catalog.properties().get(Catalog.PROPERTY_LOCATION);
    if (StringUtils.isBlank(catalogLocation)) {
      return null;
    }
    String trimmed = catalogLocation.trim();
    return trimmed.endsWith("/") ? trimmed + schema.name() : trimmed + "/" + schema.name();
  }

  @VisibleForTesting
  static boolean isStrictlyWithinSchemaRoot(String schemaRoot, String requestedLocation) {
    if (StringUtils.isBlank(schemaRoot) || StringUtils.isBlank(requestedLocation)) {
      return false;
    }
    URI rootUri = parseUri(schemaRoot.trim());
    URI requestedUri = parseUri(requestedLocation.trim());
    if (rootUri == null || requestedUri == null) {
      return false;
    }
    if (requestedUri.getQuery() != null || requestedUri.getFragment() != null) {
      return false;
    }

    boolean rootIsLocal = isLocalUri(rootUri);
    boolean requestedIsLocal = isLocalUri(requestedUri);
    if (rootIsLocal != requestedIsLocal) {
      return false;
    }
    if (rootIsLocal) {
      return isStrictlyWithinLocalRoot(rootUri, requestedUri);
    }
    return isStrictlyWithinRemoteRoot(rootUri, requestedUri);
  }

  @Nullable
  private static URI parseUri(String raw) {
    try {
      return URI.create(raw);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean isLocalUri(URI uri) {
    return uri.getScheme() == null || FILE_SCHEME.equalsIgnoreCase(uri.getScheme());
  }

  private static boolean isStrictlyWithinLocalRoot(URI rootUri, URI requestedUri) {
    Path rootPath = toLocalPath(rootUri);
    Path requestedPath = toLocalPath(requestedUri);
    if (rootPath == null || requestedPath == null) {
      return false;
    }
    Path resolvedRoot = resolveWithRealExistingAncestor(rootPath);
    Path resolvedRequested = resolveWithRealExistingAncestor(requestedPath);
    if (resolvedRoot == null || resolvedRequested == null) {
      return false;
    }
    return resolvedRequested.startsWith(resolvedRoot) && !resolvedRequested.equals(resolvedRoot);
  }

  @Nullable
  private static Path toLocalPath(URI uri) {
    String authority = uri.getAuthority();
    if (authority != null && !authority.isEmpty() && !LOCALHOST.equalsIgnoreCase(authority)) {
      return null;
    }
    String path = uri.getPath();
    if (StringUtils.isBlank(path)) {
      return null;
    }
    try {
      return Paths.get(path);
    } catch (InvalidPathException e) {
      return null;
    }
  }

  /**
   * Resolves symlinks along the deepest existing ancestor of {@code path} and appends any remaining
   * non-existent segments. Fails closed (returns {@code null}) on dangling symlinks or I/O errors.
   */
  @Nullable
  private static Path resolveWithRealExistingAncestor(Path path) {
    Path normalized = path.toAbsolutePath().normalize();
    Deque<Path> missingSegments = new ArrayDeque<>();
    Path current = normalized;
    while (current != null && !Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
      Path fileName = current.getFileName();
      if (fileName != null) {
        missingSegments.push(fileName);
      }
      current = current.getParent();
    }
    if (current == null) {
      return null;
    }
    Path resolved;
    try {
      resolved = current.toRealPath();
    } catch (IOException e) {
      return null;
    }
    while (!missingSegments.isEmpty()) {
      resolved = resolved.resolve(missingSegments.pop());
    }
    return resolved.normalize();
  }

  private static boolean isStrictlyWithinRemoteRoot(URI rootUri, URI requestedUri) {
    if (rootUri.getScheme() == null
        || requestedUri.getScheme() == null
        || !rootUri.getScheme().equalsIgnoreCase(requestedUri.getScheme())) {
      return false;
    }
    if (!sameAuthority(rootUri, requestedUri)) {
      return false;
    }
    List<String> rootSegments = normalizePathSegments(rootUri.getPath());
    List<String> requestedSegments = normalizePathSegments(requestedUri.getPath());
    if (rootSegments == null || requestedSegments == null) {
      return false;
    }
    return requestedSegments.size() > rootSegments.size()
        && requestedSegments.subList(0, rootSegments.size()).equals(rootSegments);
  }

  private static boolean sameAuthority(URI a, URI b) {
    if (!Objects.equals(a.getUserInfo(), b.getUserInfo()) || a.getPort() != b.getPort()) {
      return false;
    }
    String hostA = a.getHost();
    String hostB = b.getHost();
    if (hostA != null || hostB != null) {
      return Objects.equals(
          hostA == null ? null : hostA.toLowerCase(Locale.ROOT),
          hostB == null ? null : hostB.toLowerCase(Locale.ROOT));
    }
    return Objects.equals(a.getAuthority(), b.getAuthority());
  }

  @Nullable
  private static List<String> normalizePathSegments(@Nullable String path) {
    if (path == null) {
      return null;
    }
    List<String> segments = new ArrayList<>();
    for (String segment : path.split("/")) {
      if (segment.isEmpty() || ".".equals(segment)) {
        continue;
      }
      if ("..".equals(segment)) {
        if (segments.isEmpty()) {
          return null;
        }
        segments.remove(segments.size() - 1);
      } else {
        segments.add(segment);
      }
    }
    return segments;
  }
}
