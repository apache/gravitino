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
package org.apache.gravitino.utils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/**
 * A storage location reduced to what decides whether two locations share files. This class is the
 * only place that decides whether two locations overlap.
 *
 * <p>Two locations overlap if they are the same, or if one is inside the other. Spellings that
 * address the same storage are treated alike: {@code s3}, {@code s3a} and {@code s3n}; {@code
 * abfs}, {@code abfss}, {@code wasb} and {@code wasbs}, including the {@code blob} and {@code dfs}
 * endpoints of an account; the case of the scheme and host; default ports; and redundant slashes. A
 * location without a scheme or without an authority matches any scheme or authority, because what
 * it resolves to depends on the configuration of whoever reads it.
 *
 * <p>Parsing never fails. A location that cannot be understood is compared by its literal segments.
 */
public final class StorageLocationPath {

  // As Hadoop's Path reads it: a scheme is whatever precedes a colon that comes before any slash.
  private static final Pattern SCHEME_PATTERN = Pattern.compile("^([^/:]+):(.*)$", Pattern.DOTALL);

  @Nullable private final String scheme;

  @Nullable private final String authority;

  private final List<String> segments;

  private final boolean blank;

  private final boolean wellFormed;

  private StorageLocationPath(
      @Nullable String scheme,
      @Nullable String authority,
      List<String> segments,
      boolean blank,
      boolean wellFormed) {
    this.scheme = scheme;
    this.authority = authority;
    this.segments = Collections.unmodifiableList(segments);
    this.blank = blank;
    this.wellFormed = wellFormed;
  }

  /**
   * Parses a storage location.
   *
   * @param location the storage location as stored in the fileset
   * @return the parsed location
   */
  public static StorageLocationPath of(@Nullable String location) {
    if (StringUtils.isBlank(location)) {
      return new StorageLocationPath(null, null, Collections.emptyList(), true, false);
    }

    Matcher matcher = SCHEME_PATTERN.matcher(location);
    if (!matcher.matches()) {
      return new StorageLocationPath(
          null, null, toSegments(location), false, location.startsWith("/"));
    }

    String scheme = matcher.group(1).toLowerCase(Locale.ROOT);
    String rest = matcher.group(2);
    if (!rest.startsWith("/")) {
      return new StorageLocationPath(null, null, toSegments(location), false, false);
    }

    String authority = "";
    String path = rest;
    if (rest.startsWith("//")) {
      int slash = rest.indexOf('/', 2);
      authority = slash < 0 ? rest.substring(2) : rest.substring(2, slash);
      path = slash < 0 ? "" : rest.substring(slash);
    }
    String normalizedAuthority = normalizeAuthority(scheme, authority);
    return new StorageLocationPath(
        schemeFamily(scheme),
        normalizedAuthority.isEmpty() ? null : normalizedAuthority,
        toSegments(path),
        false,
        true);
  }

  /**
   * Returns whether the two locations are the same or one is inside the other. A blank location
   * addresses no storage and overlaps nothing.
   *
   * @param other the location to compare with
   * @return true if deleting one of the locations recursively can delete files of the other
   */
  public boolean overlaps(StorageLocationPath other) {
    if (blank || other.blank) {
      return false;
    }
    if (scheme != null && other.scheme != null && !scheme.equals(other.scheme)) {
      return false;
    }
    if (authority != null && other.authority != null && !authority.equals(other.authority)) {
      return false;
    }
    int common = Math.min(segments.size(), other.segments.size());
    return segments.subList(0, common).equals(other.segments.subList(0, common));
  }

  /**
   * Returns the normalized path segments, without scheme and authority.
   *
   * @return the segments, empty for a root
   */
  public List<String> segments() {
    return segments;
  }

  /**
   * Returns whether the location is an absolute path or a hierarchical URI.
   *
   * @return false if the location is compared by its literal segments, or is blank
   */
  public boolean isWellFormed() {
    return wellFormed;
  }

  private static List<String> toSegments(String path) {
    List<String> segments = new ArrayList<>();
    for (String segment : path.split("/")) {
      if (segment.isEmpty() || ".".equals(segment)) {
        continue;
      }
      if ("..".equals(segment)) {
        if (!segments.isEmpty()) {
          segments.remove(segments.size() - 1);
        }
        continue;
      }
      segments.add(segment);
    }
    return segments;
  }

  private static String schemeFamily(String scheme) {
    switch (scheme) {
      case "s3":
      case "s3a":
      case "s3n":
        return "s3";
      case "abfs":
      case "abfss":
      case "wasb":
      case "wasbs":
        return "azure";
      default:
        return scheme;
    }
  }

  private static String normalizeAuthority(String scheme, String authority) {
    int at = authority.lastIndexOf('@');
    String userInfo = at < 0 ? "" : authority.substring(0, at);
    String host = authority.substring(at + 1);
    String port = "";
    // The colon of an IPv6 address is inside brackets and is not a port separator.
    int colon = host.lastIndexOf(':');
    if (colon > host.lastIndexOf(']')) {
      port = host.substring(colon + 1);
      host = host.substring(0, colon);
    }
    host = host.toLowerCase(Locale.ROOT);
    if (!port.isEmpty() && !port.equals(defaultPort(scheme))) {
      host = host + ":" + port;
    }

    switch (schemeFamily(scheme)) {
      case "azure":
        // The user info of an Azure location is the container, so it is part of the identity.
        // Without an authority the location matches any, as for other schemes.
        return authority.isEmpty()
            ? ""
            : userInfo + "@" + host.replace(".blob.core.", ".dfs.core.");
      case "file":
        return "localhost".equals(host) ? "" : host;
      default:
        return host;
    }
  }

  private static String defaultPort(String scheme) {
    switch (scheme) {
      case "hdfs":
        return "8020";
      case "webhdfs":
        return "9870";
      case "swebhdfs":
        return "9871";
      case "http":
      case "abfs":
      case "wasb":
        return "80";
      case "https":
      case "abfss":
      case "wasbs":
        return "443";
      case "ftp":
        return "21";
      case "sftp":
        return "22";
      default:
        return "";
    }
  }
}
