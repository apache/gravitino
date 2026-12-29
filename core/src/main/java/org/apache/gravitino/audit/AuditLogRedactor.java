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

package org.apache.gravitino.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.collect.ImmutableSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.gravitino.utils.JsonObjectRedactor;
import org.apache.gravitino.utils.RequestContext;

/**
 * Utility methods for redacting sensitive values in audit logs.
 *
 * <p>The audit formatters apply these rules to the merged {@code customInfo()} map. Request header
 * capture also applies the same rules before passing values to the logging context. The rules are
 * safe to apply again when a captured header is included in an audit event.
 */
public final class AuditLogRedactor {

  /** Redacted value used for sensitive audit fields. */
  public static final String REDACTED_VALUE = "***";

  /** Case-insensitive exact matches against known internal semantic keys. */
  private static final Set<String> MASKED_CUSTOM_INFO_KEYS =
      ImmutableSet.of(
          "authorization", "cookie", "x-amz-security-token", "s3.access-key-id", "jdbc-password");

  /**
   * Parameter keys whose values are expected to carry nested key-value maps (such as JSON objects).
   * If parsing fails on one of these keys, fail closed by redacting the entire value.
   */
  private static final Set<String> NESTED_MAP_BAG_KEYS =
      ImmutableSet.of(
          "storage_options",
          "properties",
          "x-lance-table-properties",
          RequestContext.REQUEST_HEADER_PREFIX + "x-lance-table-properties");

  /**
   * Case-insensitive substrings of a {@code customInfo} key that mark it as sensitive, checked
   * (against a separator-stripped form of the key — see {@link #isSensitiveKey(String)}) in
   * addition to the exact-match {@link #MASKED_CUSTOM_INFO_KEYS}. This exists because some keys —
   * notably request query-parameter names, which become {@code customInfo} entries via {@link
   * org.apache.gravitino.listener.api.event.Event#customInfo()} — are supplied by the caller and
   * can use arbitrary naming conventions (e.g. {@code accessToken}, {@code s3-secret-access-key},
   * {@code api-key}, {@code x_api_key}) that an exact-match list alone would miss. Extend this set
   * as new sensitive key names are identified.
   */
  private static final Set<String> SENSITIVE_KEY_SUBSTRINGS =
      ImmutableSet.of(
          "password",
          "secret",
          "token",
          "credential",
          "apikey",
          "accesskey",
          "accountkey",
          "privatekey",
          "auth",
          "signature");

  /**
   * Case-insensitive exact matches that are never sensitive, checked before {@link
   * #SENSITIVE_KEY_SUBSTRINGS}. These are fixed key names the codebase itself chooses (e.g. {@code
   * ownCustomInfo()} in {@code AuthorizationDenialFailureEvent}, {@code HttpRequestEvent}), not
   * caller-supplied data — unlike query-parameter names, a coincidental substring match here (e.g.
   * {@code auth.method} contains "auth") is always a false positive that would destroy genuinely
   * useful audit data instead of protecting anything. Add a key here only when it is a fixed string
   * literal in the codebase, never for a name that could come from external input.
   */
  private static final Set<String> NEVER_SENSITIVE_KEYS =
      ImmutableSet.of("http.method", "http.uri", "http.status", "auth.method", "auth.expression");

  private AuditLogRedactor() {}

  /**
   * Redacts sensitive custom information values while preserving the original key order.
   *
   * @param customInfo the original custom information
   * @return a copy with sensitive values redacted
   */
  public static Map<String, String> redactCustomInfo(Map<String, String> customInfo) {
    Map<String, String> redacted = new LinkedHashMap<>();
    if (customInfo == null) {
      return redacted;
    }

    customInfo.forEach((key, value) -> redacted.put(key, redactValue(key, value)));
    return redacted;
  }

  /**
   * Redacts sensitive values identified by the key or by fields in a nested JSON object.
   *
   * @param key the custom information key
   * @param value the original value
   * @return the sanitized value or the original value when no redaction applies
   */
  public static String redactValue(String key, String value) {
    if (isSensitiveKey(key)) {
      return REDACTED_VALUE;
    }
    if (value == null) {
      return null;
    }
    boolean isMapBagKey = key != null && NESTED_MAP_BAG_KEYS.contains(key.toLowerCase(Locale.ROOT));
    String trimmed = value.trim();
    if (!isMapBagKey && !trimmed.startsWith("{")) {
      return value;
    }
    if (trimmed.isEmpty()) {
      return value;
    }
    try {
      return JsonObjectRedactor.redact(value, (name, node) -> isSensitiveKey(name), REDACTED_VALUE);
    } catch (JsonProcessingException | RuntimeException ignored) {
      // Only known map parameters are required to be JSON. Never log parser input.
      return isMapBagKey ? REDACTED_VALUE : value;
    }
  }

  private static boolean isSensitiveKey(String key) {
    if (key == null) {
      return false;
    }
    // Exact-match checks run against the raw (only case-folded) key: NEVER_SENSITIVE_KEYS and
    // MASKED_CUSTOM_INFO_KEYS are fixed literals, so there is nothing to normalize away.
    String lowerCaseKey = key.toLowerCase(Locale.ROOT);
    if (NEVER_SENSITIVE_KEYS.contains(lowerCaseKey)) {
      return false;
    }
    if (MASKED_CUSTOM_INFO_KEYS.contains(lowerCaseKey)) {
      return true;
    }
    // Caller-supplied key names vary in separator style (api-key, api_key, x-api-key, ...), so the
    // substring check strips everything but letters and digits before matching; otherwise a
    // hyphenated or underscored spelling of a multi-word entry like "apikey" would never match.
    String normalizedKey = lowerCaseKey.replaceAll("[^a-z0-9]", "");
    return SENSITIVE_KEY_SUBSTRINGS.stream().anyMatch(normalizedKey::contains);
  }
}
