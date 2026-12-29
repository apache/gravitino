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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.dto.glossary.TermDTO;
import org.apache.gravitino.dto.requests.TermsAssociateRequest;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.ObjectTermsResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.SupportsTerms;
import org.apache.gravitino.rest.RESTUtils;

/** Client-side {@link SupportsTerms} delegate for a metadata object. */
class MetadataObjectTermOperations implements SupportsTerms {
  private final RESTClient restClient;
  private final String metalake;
  private final MetadataObject metadataObject;
  private final String termRequestPath;

  MetadataObjectTermOperations(
      String metalake, MetadataObject metadataObject, RESTClient restClient) {
    Preconditions.checkArgument(StringUtils.isNotBlank(metalake), "metalake must not be blank");
    this.metadataObject =
        Preconditions.checkNotNull(metadataObject, "metadataObject must not be null");
    this.restClient = Preconditions.checkNotNull(restClient, "restClient must not be null");
    this.metalake = metalake;
    this.termRequestPath =
        String.format(
            "api/metalakes/%s/objects/%s/%s/terms",
            RESTUtils.encodeString(metalake),
            metadataObject.type().name().toLowerCase(Locale.ROOT),
            RESTUtils.encodeMetadataObjectName(metadataObject));
  }

  /** {@inheritDoc} */
  @Override
  public String[] listTerms() {
    NameListResponse response =
        restClient.get(
            termRequestPath,
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getNames();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listTermsInfo() {
    ObjectTermsResponse response =
        restClient.get(
            termRequestPath,
            ImmutableMap.of("details", "true"),
            ObjectTermsResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return GlossaryClientOperations.toTerms(response.getTerms(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public String[] associateTerms(String[] termsToAdd, String[] termsToRemove)
      throws NoSuchTermException, IllegalArgumentException, ForbiddenException {
    TermsAssociateRequest request = new TermsAssociateRequest(termsToAdd, termsToRemove);
    request.validate();
    NameListResponse response =
        restClient.post(
            termRequestPath,
            request,
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getNames();
  }

  /** {@inheritDoc} */
  @Override
  public Map<String, GlossaryTerm[]> listColumnTerms() {
    if (metadataObject.type() != MetadataObject.Type.TABLE) {
      throw new UnsupportedOperationException("Table-column term operations are not supported.");
    }
    ObjectTermsResponse response =
        restClient.get(
            termRequestPath,
            ImmutableMap.of("children", "true"),
            ObjectTermsResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    Map<String, GlossaryTerm[]> columnTerms = new LinkedHashMap<>();
    for (ObjectTermsResponse.Child child : response.getChildren()) {
      GlossaryTerm[] terms =
          GlossaryClientOperations.toTerms(
              child.getTerms().toArray(new TermDTO[0]), restClient, metalake);
      columnTerms.put(child.getName(), terms);
    }
    return Collections.unmodifiableMap(columnTerms);
  }
}
