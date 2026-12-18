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
package org.apache.gravitino.server.authorization;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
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
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.AuthorizationRequestContext;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionEvaluator;
import org.apache.gravitino.utils.NameIdentifierUtil;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Authorizes effective Lance table locations against the catalog-derived schema root when metadata
 * authorization is enabled.
 *
 * <p>Metalake and catalog owners may specify arbitrary external locations. Other callers (including
 * users with {@code CREATE_TABLE} or schema ownership) are restricted to locations strictly inside
 * {@code <catalog.location>/<schema>}. Because {@code schema.properties().location} is mutable by a
 * schema owner, it is intentionally not trusted as an authorization boundary, and omitted table
 * locations are resolved to their effective path before validation.
 */
public final class TableLocationScopeAuthorizer {

  private static final String CATALOG_OR_METALAKE_OWNER_EXPRESSION =
      "ANY(OWNER, METALAKE, CATALOG)";
  private static final String FILE_SCHEME = "file";
  private static final String LOCALHOST = "localhost";
  private static final Pattern URI_SCHEME_PATTERN = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*:.*");

  private final Predicate<String> isCatalogOrMetalakeOwner;

  /**
   * Creates an authorizer bound to a metalake.
   *
   * @param metalakeName the metalake name.
   */
  public TableLocationScopeAuthorizer(String metalakeName) {
    this(catalogName -> evaluateCatalogOrMetalakeOwner(metalakeName, catalogName));
  }

  /**
   * Creates an authorizer with a caller-supplied ownership check for tests.
   *
   * @param isCatalogOrMetalakeOwner checks whether the current user owns the named catalog or its
   *     metalake.
   */
  @VisibleForTesting
  public TableLocationScopeAuthorizer(Predicate<String> isCatalogOrMetalakeOwner) {
    this.isCatalogOrMetalakeOwner = isCatalogOrMetalakeOwner;
  }

  /**
   * Checks the schema root and, when present, the requested or provisioned table location.
   *
   * @param catalogName the target catalog name.
   * @param schemaName the target schema name.
   * @param catalogLocation the catalog location from the provider context, or null if unset.
   * @param location the requested or provisioned location. A blank request leaves allocation to the
   *     provider, whose nonblank result is checked separately.
   * @throws ForbiddenException if the root or location is outside the caller's scope.
   */
  public void authorize(
      String catalogName,
      String schemaName,
      @Nullable String catalogLocation,
      @Nullable String location) {
    if (isCatalogOrMetalakeOwner.test(catalogName)) {
      return;
    }
    String trustedSchemaRoot = resolveTrustedSchemaRoot(catalogLocation, schemaName);
    if (trustedSchemaRoot == null) {
      throw new ForbiddenException(
          "User '%s' is not authorized to create or register a table under '%s.%s' "
              + "without a valid catalog-derived schema location",
          PrincipalUtils.getCurrentUserName(), catalogName, schemaName);
    }
    if (StringUtils.isNotBlank(location)
        && !isStrictlyWithinSchemaRoot(trustedSchemaRoot, location)) {
      throw new ForbiddenException(
          "User '%s' is not authorized to use a table location outside schema '%s.%s'",
          PrincipalUtils.getCurrentUserName(), catalogName, schemaName);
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

  @Nullable
  private static String resolveTrustedSchemaRoot(
      @Nullable String catalogLocation, String schemaName) {
    if (StringUtils.isBlank(catalogLocation)) {
      return null;
    }
    boolean uriCatalogLocation = URI_SCHEME_PATTERN.matcher(catalogLocation).matches();
    if (!isSafeSinglePathSegment(schemaName, uriCatalogLocation)) {
      return null;
    }
    return catalogLocation.endsWith("/")
        ? catalogLocation + schemaName
        : catalogLocation + "/" + schemaName;
  }

  private static boolean isSafeSinglePathSegment(
      @Nullable String name, boolean rejectUriDelimiters) {
    if (StringUtils.isBlank(name) || !name.equals(name.trim())) {
      return false;
    }
    if (".".equals(name) || "..".equals(name)) {
      return false;
    }
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      if (c == '/' || c == '\\' || Character.isISOControl(c)) {
        return false;
      }
      if (rejectUriDelimiters && (c == '?' || c == '#' || c == '%')) {
        return false;
      }
    }
    return true;
  }

  @VisibleForTesting
  static boolean isStrictlyWithinSchemaRoot(String schemaRoot, String requestedLocation) {
    if (StringUtils.isBlank(schemaRoot) || StringUtils.isBlank(requestedLocation)) {
      return false;
    }
    // Reject surrounding whitespace so the validated string matches what storage uses verbatim.
    if (!requestedLocation.equals(requestedLocation.trim())) {
      return false;
    }

    boolean rootIsLocal = isLocalLocation(schemaRoot);
    boolean requestedIsLocal = isLocalLocation(requestedLocation);
    if (rootIsLocal != requestedIsLocal) {
      return false;
    }
    if (rootIsLocal) {
      return isStrictlyWithinLocalRoot(schemaRoot, requestedLocation);
    }
    return isStrictlyWithinRemoteRoot(schemaRoot, requestedLocation);
  }

  private static boolean isLocalLocation(String raw) {
    if (!URI_SCHEME_PATTERN.matcher(raw).matches()) {
      return true;
    }
    URI uri = parseUri(raw);
    return uri != null && FILE_SCHEME.equalsIgnoreCase(uri.getScheme());
  }

  @Nullable
  private static URI parseUri(String raw) {
    try {
      return URI.create(raw);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean isStrictlyWithinLocalRoot(String rawRoot, String rawRequested) {
    Path rootPath = toLocalPath(rawRoot);
    Path requestedPath = toLocalPath(rawRequested);
    if (rootPath == null || requestedPath == null) {
      return false;
    }
    if (!rootPath.isAbsolute() || !requestedPath.isAbsolute()) {
      return false;
    }
    // Reject any ".." segment before symlink resolution so lexical normalization can never
    // diverge from OS path resolution (e.g. symlink/..).
    if (containsParentSegment(rootPath) || containsParentSegment(requestedPath)) {
      return false;
    }

    Path resolvedRoot = resolveWithRealExistingAncestor(rootPath);
    Path resolvedRequested = resolveWithRealExistingAncestor(requestedPath);
    if (resolvedRoot == null || resolvedRequested == null) {
      return false;
    }
    return resolvedRequested.startsWith(resolvedRoot) && !resolvedRequested.equals(resolvedRoot);
  }

  private static boolean containsParentSegment(Path path) {
    for (Path segment : path) {
      if ("..".equals(segment.toString())) {
        return true;
      }
    }
    return false;
  }

  @Nullable
  private static Path toLocalPath(String raw) {
    if (!URI_SCHEME_PATTERN.matcher(raw).matches()) {
      try {
        return Paths.get(raw);
      } catch (InvalidPathException e) {
        return null;
      }
    }
    URI uri = parseUri(raw);
    if (uri == null || !FILE_SCHEME.equalsIgnoreCase(uri.getScheme())) {
      return null;
    }
    if (uri.getQuery() != null || uri.getFragment() != null) {
      return null;
    }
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
   * Resolves symlinks along the deepest existing ancestor of {@code path} (which contains no {@code
   * ".."} segments) and appends any remaining non-existent segments. Fails closed (returns {@code
   * null}) on dangling symlinks or I/O errors.
   */
  @Nullable
  private static Path resolveWithRealExistingAncestor(Path path) {
    Deque<Path> missingSegments = new ArrayDeque<>();
    Path current = path;
    while (current != null) {
      try {
        Files.readAttributes(current, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        break;
      } catch (NoSuchFileException e) {
        // Only confirmed missing segments can be appended to the real ancestor.
      } catch (IOException e) {
        return null;
      }
      Path fileName = current.getFileName();
      if (fileName != null && !".".equals(fileName.toString())) {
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
    return resolved;
  }

  private static boolean isStrictlyWithinRemoteRoot(String rawRoot, String rawRequested) {
    URI rootUri = parseUri(rawRoot);
    URI requestedUri = parseUri(rawRequested);
    if (rootUri == null || requestedUri == null) {
      return false;
    }
    if (rootUri.getQuery() != null
        || rootUri.getFragment() != null
        || requestedUri.getQuery() != null
        || requestedUri.getFragment() != null) {
      return false;
    }
    String rawRequestedPath = requestedUri.getRawPath();
    if (rawRequestedPath != null) {
      String lowerRaw = rawRequestedPath.toLowerCase(Locale.ROOT);
      if (lowerRaw.contains("%2f") || lowerRaw.contains("%5c")) {
        return false;
      }
    }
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
        return null;
      }
      segments.add(segment);
    }
    return segments;
  }
}
