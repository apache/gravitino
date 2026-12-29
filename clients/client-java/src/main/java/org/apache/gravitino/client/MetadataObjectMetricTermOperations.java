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
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.dto.requests.TermsAssociateRequest;
import org.apache.gravitino.dto.responses.NameListResponse;
import org.apache.gravitino.dto.responses.TermListResponse;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.exceptions.NoSuchMetadataObjectException;
import org.apache.gravitino.exceptions.NoSuchTermException;
import org.apache.gravitino.glossary.GlossaryTerm;
import org.apache.gravitino.glossary.SupportsMetricTerms;
import org.apache.gravitino.rest.RESTUtils;

/** Client-side {@link SupportsMetricTerms} delegate for a semantic model. */
class MetadataObjectMetricTermOperations implements SupportsMetricTerms {
  private final RESTClient restClient;
  private final String metalake;
  private final String objectPathPrefix;

  MetadataObjectMetricTermOperations(
      String metalake, MetadataObject semanticModelObject, RESTClient restClient) {
    Preconditions.checkArgument(StringUtils.isNotBlank(metalake), "metalake must not be blank");
    Preconditions.checkArgument(
        semanticModelObject != null
            && semanticModelObject.type() == MetadataObject.Type.SEMANTIC_MODEL,
        "semanticModelObject must be a SEMANTIC_MODEL metadata object");
    this.restClient = Preconditions.checkNotNull(restClient, "restClient must not be null");
    this.metalake = metalake;
    this.objectPathPrefix =
        String.format(
            "api/metalakes/%s/objects/semantic_model/%s/metrics",
            RESTUtils.encodeString(metalake),
            RESTUtils.encodeMetadataObjectName(semanticModelObject));
  }

  /** {@inheritDoc} */
  @Override
  public String[] listMetricTerms(String metric) throws NoSuchMetadataObjectException {
    NameListResponse response =
        restClient.get(
            metricTermsPath(metric),
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getNames();
  }

  /** {@inheritDoc} */
  @Override
  public GlossaryTerm[] listMetricTermsInfo(String metric) throws NoSuchMetadataObjectException {
    TermListResponse response =
        restClient.get(
            metricTermsPath(metric),
            ImmutableMap.of("details", "true"),
            TermListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return GlossaryClientOperations.toTerms(response.getTerms(), restClient, metalake);
  }

  /** {@inheritDoc} */
  @Override
  public String[] associateMetricTerms(String metric, String[] termsToAdd, String[] termsToRemove)
      throws NoSuchMetadataObjectException,
          NoSuchTermException,
          IllegalArgumentException,
          ForbiddenException {
    TermsAssociateRequest request = new TermsAssociateRequest(termsToAdd, termsToRemove);
    request.validate();
    NameListResponse response =
        restClient.post(
            metricTermsPath(metric),
            request,
            NameListResponse.class,
            Collections.emptyMap(),
            ErrorHandlers.glossaryErrorHandler());
    response.validate();
    return response.getNames();
  }

  private String metricTermsPath(String metric) {
    return objectPathPrefix
        + "/"
        + GlossaryClientOperations.encodeLiteralPathSegment(metric, "metric")
        + "/terms";
  }
}
