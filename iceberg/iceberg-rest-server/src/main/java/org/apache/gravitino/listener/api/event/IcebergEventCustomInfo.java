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
import com.google.common.collect.ImmutableMap;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.annotation.DeveloperApi;
import org.apache.gravitino.iceberg.service.IcebergObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds the generic {@code customInfo} facts shared by every Iceberg REST event.
 *
 * <p>The map is a flat {@code Map<String, String>}. Values that are structured, such as the
 * original REST request, are stored as JSON strings so a listener can parse them without loading
 * Iceberg REST classes.
 */
@DeveloperApi
public final class IcebergEventCustomInfo {

  /** Catalog name from the Iceberg REST request context. */
  public static final String CATALOG = "iceberg.catalog";

  /** {@code true} when the request asked for credential vending. */
  public static final String CREDENTIAL_VENDING = "iceberg.credential-vending";

  /**
   * JSON serialization of the Iceberg REST request body carried by the event. Absent when the
   * operation has no request object.
   */
  public static final String REQUEST = "iceberg.request";

  private static final Logger LOG = LoggerFactory.getLogger(IcebergEventCustomInfo.class);

  private IcebergEventCustomInfo() {}

  /**
   * Copies {@code base} and adds the generic Iceberg request-context facts. A non-null {@code
   * request} is serialized as JSON under {@link #REQUEST}.
   *
   * @param base existing custom-info entries, such as HTTP headers
   * @param context the Iceberg REST request context
   * @param request the Iceberg REST request object, or {@code null}
   * @return an immutable custom-info map
   */
  public static Map<String, String> build(
      Map<String, String> base, IcebergRequestContext context, @Nullable Object request) {
    Map<String, String> info = new LinkedHashMap<>();
    if (base != null) {
      info.putAll(base);
    }
    if (StringUtils.isNotBlank(context.catalogName())) {
      info.put(CATALOG, context.catalogName());
    }
    info.put(CREDENTIAL_VENDING, Boolean.toString(context.requestCredentialVending()));
    if (request != null) {
      try {
        info.put(REQUEST, IcebergObjectMapper.getInstance().writeValueAsString(request));
      } catch (JsonProcessingException e) {
        LOG.warn("Failed to serialize Iceberg request custom info: {}", e.toString());
      }
    }
    return ImmutableMap.copyOf(info);
  }
}
