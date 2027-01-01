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
package org.apache.gravitino.client;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.requests.TermCreateRequest;
import org.apache.gravitino.dto.requests.TermUpdateRequest;
import org.apache.gravitino.dto.requests.TermUpdatesRequest;
import org.apache.gravitino.dto.responses.DropResponse;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.TermListResponse;
import org.apache.gravitino.dto.responses.TermResponse;
import org.apache.gravitino.dto.responses.TermRevisionListResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.LookupTooBroadException;
import org.apache.gravitino.exceptions.NoSuchMetalakeException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.exceptions.NotFoundException;
import org.apache.gravitino.exceptions.TermAlreadyExistsException;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.gravitino.glossary.GlossaryOperations;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.TermChange;
import org.apache.gravitino.glossary.TermSpec;
import org.apache.gravitino.rest.RESTUtils;

/** Client-side implementation of {@link GlossaryOperations} over REST. */
class GlossaryClientOperations implements GlossaryOperations {
  private static final int MAX_MATCH_WORDS = 20;
  private static final int MAX_REVISION_LIMIT = 100;

  private final RESTClient restClient;
  private final String metalake;

  GlossaryClientOperations(RESTClient restClient, String metalake) {
    this.restClient = Preconditions.checkNotNull(restClient, "restClient must not be null");
    Preconditions.checkArgument(StringUtils.isNotBlank(metalake), "metalake must not be blank");
    this.metalake = metalake;
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listTermRelations(
      String name, RelationDirection direction, @Nullable GlossaryTerm.Status status) {
    Preconditions.checkArgument(direction != null, "direction must not be null");
    Map<String, String> params = new HashMap<>();
    params.put("direction", direction.name());
    if (status != null) {
      params.put("status", status.name());
    }
    TermListResponse response =
        restClient.get(
            termPath(metalake, name) + "/relations",
            params,
            TermListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return toTerms(response.getTerms(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public String[] listTerms() throws NoSuchMetalakeException {
    NameListResponse response =
        restClient.get(
            termsPath(metalake),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getNames();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listTermsInfo() throws NoSuchMetalakeException {
    TermListResponse response =
        restClient.get(
            termsPath(metalake),
            ImmutableMap.of("details", "true"),
            TermListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return toTerms(response.getTerms(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm getTerm(String name) throws NoSuchTermException {
    TermResponse response =
        restClient.get(
            termPath(metalake, name),
            TermResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return new GenericGlossaryTerm(response.getTerm(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm createTerm(TermSpec spec)
      throws TermAlreadyExistsException,
          NoSuchTermException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException {
    Preconditions.checkArgument(spec != null, "Term spec must not be null");
    TermCreateRequest request = new TermCreateRequest(spec);
    request.validate();
    TermResponse response =
        restClient.post(
            termsPath(metalake),
            request,
            TermResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return new GenericGlossaryTerm(response.getTerm(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm alterTerm(String name, TermChange... changes)
      throws NoSuchTermException,
          TermAlreadyExistsException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException {
    return alterTermWithExpectedRevision(name, null, changes);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm alterTerm(String name, String expectedRevision, TermChange... changes)
      throws NoSuchTermException,
          TermAlreadyExistsException,
          NotFoundException,
          ForbiddenException,
          IllegalArgumentException,
          TermVersionConflictException {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(expectedRevision), "expectedRevision must not be blank");
    return alterTermWithExpectedRevision(name, expectedRevision, changes);
  }

  /** {@inheritDoc} */
  @Override
  public boolean dropTerm(String name) throws ForbiddenException {
    DropResponse response =
        restClient.delete(
            termPath(metalake, name),
            DropResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.dropped();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] matchTerms(String[] words, @Nullable String domain)
      throws NotFoundException, IllegalArgumentException, LookupTooBroadException {
    return matchTerms(words, domain, true);
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] matchTerms(String[] words, @Nullable String domain, boolean includeBindings)
      throws NotFoundException, IllegalArgumentException, LookupTooBroadException {
    Preconditions.checkArgument(
        words != null && words.length > 0 && words.length <= MAX_MATCH_WORDS,
        "words must contain 1 to %s entries",
        MAX_MATCH_WORDS);
    for (String word : words) {
      Preconditions.checkArgument(StringUtils.isNotBlank(word), "Match word must not be blank");
    }
    Preconditions.checkArgument(
        domain == null || StringUtils.isNotBlank(domain), "domain must not be blank");

    // RESTClient's query map is single-valued, so repeated match keys go in the path.
    String requestPath =
        Arrays.stream(words)
            .map(word -> "match=" + RESTUtils.encodeString(word))
            .collect(Collectors.joining("&", termsPath(metalake) + "?", ""));
    Map<String, String> params = new HashMap<>();
    params.put("details", "true");
    params.put("bindings", String.valueOf(includeBindings));
    if (domain != null) {
      params.put("domain", domain);
    }
    TermListResponse response =
        restClient.get(
            requestPath,
            params,
            TermListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return toTerms(response.getTerms(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public long[] listTermRevisions(String name, @Nullable Long beforeRevisionId, int limit) {
    Preconditions.checkArgument(
        beforeRevisionId == null || beforeRevisionId >= 1, "beforeRevisionId must be positive");
    Preconditions.checkArgument(
        limit >= 1 && limit <= MAX_REVISION_LIMIT,
        "limit must be between 1 and %s",
        MAX_REVISION_LIMIT);
    Map<String, String> params = new HashMap<>();
    params.put("limit", String.valueOf(limit));
    if (beforeRevisionId != null) {
      params.put("beforeRevisionId", String.valueOf(beforeRevisionId));
    }
    TermRevisionListResponse response =
        restClient.get(
            termPath(metalake, name) + "/revisions",
            params,
            TermRevisionListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getRevisions();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm getTermRevision(String name, long revisionId) {
    Preconditions.checkArgument(revisionId >= 1, "revisionId must be positive");
    TermResponse response =
        restClient.get(
            termPath(metalake, name) + "/revisions/" + revisionId,
            TermResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return new GenericGlossaryTerm(response.getTerm(), restClient, metalake);
  }

  static String termsPath(String metalake) {
    return "api/metalakes/" + RESTUtils.encodeString(metalake) + "/terms";
  }

  static String termPath(String metalake, String name) {
    return termsPath(metalake) + "/" + encodeLiteralPathSegment(name, "glossary term");
  }

  static String encodeLiteralPathSegment(String value, String segmentType) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(value) && !".".equals(value) && !"..".equals(value),
        "Unsafe %s path segment: %s",
        segmentType,
        value);
    return RESTUtils.encodeString(value);
  }

  static GlossaryTerm[] toTerms(TermDTO[] termDTOs, RESTClient restClient, String metalake) {
    return Arrays.stream(termDTOs)
        .map(dto -> new GenericGlossaryTerm(dto, restClient, metalake))
        .toArray(GlossaryTerm[]::new);
  }

  private GlossaryTerm alterTermWithExpectedRevision(
      String name, @Nullable String expectedRevision, TermChange... changes) {
    Preconditions.checkArgument(
        changes != null && changes.length > 0, "changes must contain one or more changes");
    TermUpdateRequest[] updates =
        Arrays.stream(changes)
            .map(DTOConverters::toTermUpdateRequest)
            .toArray(TermUpdateRequest[]::new);
    TermUpdatesRequest request = new TermUpdatesRequest(expectedRevision, updates);
    TermResponse response =
        restClient.put(
            termPath(metalake, name),
            request,
            TermResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return new GenericGlossaryTerm(response.getTerm(), restClient, metalake);
  }
}
