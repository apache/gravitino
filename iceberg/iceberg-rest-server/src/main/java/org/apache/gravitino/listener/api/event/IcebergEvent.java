/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package org.apache.gravitino.listener.api.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.DeveloperApi;
import org.apache.gravitino.iceberg.service.IcebergObjectMapper;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Represents an abstract post event in Gravitino Iceberg REST server. */
@DeveloperApi
public abstract class IcebergEvent extends Event {

  /** Catalog name from the Iceberg REST request context. */
  public static final String CATALOG = "iceberg.catalog";

  /** {@code true} when the request asked for credential vending. */
  public static final String CREDENTIAL_VENDING = "iceberg.credential-vending";

  /**
   * JSON serialization of the Iceberg REST request body carried by the event. Absent when the
   * operation has no request object.
   */
  public static final String REQUEST = "iceberg.request";

  /**
   * JSON serialization of the Iceberg REST response carried by a successful event. Absent when the
   * operation has no response object. Table and view load responses omit credential fields.
   */
  public static final String RESPONSE = "iceberg.response";

  private static final Logger LOG = LoggerFactory.getLogger(IcebergEvent.class);

  private static final String[] SENSITIVE_RESPONSE_FIELDS = {
    "config", "credentials", "storage-credentials", "remote-signing-config"
  };

  private IcebergRequestContext icebergRequestContext;

  protected IcebergEvent(
      IcebergRequestContext icebergRequestContext, NameIdentifier resourceIdentifier) {
    super(icebergRequestContext.userName(), resourceIdentifier);
    this.icebergRequestContext = icebergRequestContext;
  }

  @Override
  public EventSource eventSource() {
    return EventSource.GRAVITINO_ICEBERG_REST_SERVER;
  }

  @Override
  public OperationStatus operationStatus() {
    return OperationStatus.SUCCESS;
  }

  public IcebergRequestContext icebergRequestContext() {
    return icebergRequestContext;
  }

  @Override
  public String remoteAddress() {
    return icebergRequestContext.remoteHostName();
  }

  /**
   * Returns the Iceberg REST request object carried by this event, or {@code null} when the
   * operation has no request body.
   *
   * @return the request object, or {@code null}
   */
  @Nullable
  protected Object requestPayload() {
    return null;
  }

  /**
   * Returns the Iceberg REST response object carried by this event, or {@code null} when the
   * operation has no response body.
   *
   * @return the response object, or {@code null}
   */
  @Nullable
  protected Object responsePayload() {
    return null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Adds the generic Iceberg request-context facts, and the serialized request or response when
   * {@link #requestPayload()} or {@link #responsePayload()} is present, so listeners can read them
   * from {@link #customInfo()} without loading Iceberg REST classes.
   */
  @Override
  protected Map<String, String> ownCustomInfo() {
    return buildCustomInfo(
        icebergRequestContext.customInfo(),
        icebergRequestContext,
        requestPayload(),
        responsePayload());
  }

  /**
   * Copies {@code base} and adds the generic Iceberg request-context facts. A non-null {@code
   * request} is serialized as JSON under {@link #REQUEST}.
   */
  static Map<String, String> buildCustomInfo(
      Map<String, String> base, IcebergRequestContext context, @Nullable Object request) {
    return buildCustomInfo(base, context, request, null);
  }

  /**
   * Copies {@code base} and adds the generic Iceberg request-context facts. A non-null {@code
   * request} is serialized as JSON under {@link #REQUEST}. A non-null {@code response} is
   * serialized as JSON under {@link #RESPONSE}, with credential fields removed from table and view
   * load responses.
   */
  static Map<String, String> buildCustomInfo(
      Map<String, String> base,
      IcebergRequestContext context,
      @Nullable Object request,
      @Nullable Object response) {
    Map<String, String> info = new LinkedHashMap<>();
    if (base != null) {
      info.putAll(base);
    }
    if (StringUtils.isNotBlank(context.catalogName())) {
      info.put(CATALOG, context.catalogName());
    }
    info.put(CREDENTIAL_VENDING, Boolean.toString(context.requestCredentialVending()));
    putSerialized(info, REQUEST, request, false);
    putSerialized(info, RESPONSE, response, true);
    return ImmutableMap.copyOf(info);
  }

  private static void putSerialized(
      Map<String, String> info, String key, @Nullable Object payload, boolean response) {
    if (payload == null) {
      return;
    }
    try {
      info.put(key, response ? serializeResponse(payload) : serialize(payload));
    } catch (JsonProcessingException e) {
      LOG.warn("Failed to serialize Iceberg {} custom info: {}", key, e.toString());
    }
  }

  private static String serialize(Object payload) throws JsonProcessingException {
    return IcebergObjectMapper.getInstance().writeValueAsString(payload);
  }

  private static String serializeResponse(Object response) throws JsonProcessingException {
    ObjectMapper mapper = IcebergObjectMapper.getInstance();
    if (!(response instanceof LoadTableResponse) && !(response instanceof LoadViewResponse)) {
      return mapper.writeValueAsString(response);
    }
    JsonNode node = mapper.valueToTree(response);
    if (node instanceof ObjectNode) {
      ObjectNode object = (ObjectNode) node;
      for (String field : SENSITIVE_RESPONSE_FIELDS) {
        object.remove(field);
      }
    }
    return mapper.writeValueAsString(node);
  }
}
