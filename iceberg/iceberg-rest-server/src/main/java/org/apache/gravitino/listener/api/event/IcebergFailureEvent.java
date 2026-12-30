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

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.annotation.DeveloperApi;

/** Represents an abstract failure event in Gravitino Iceberg REST server. */
@DeveloperApi
public abstract class IcebergFailureEvent extends FailureEvent {
  private IcebergRequestContext icebergRequestContext;

  protected IcebergFailureEvent(
      IcebergRequestContext icebergRequestContext, NameIdentifier nameIdentifier, Exception e) {
    super(icebergRequestContext.userName(), nameIdentifier, e);
    this.icebergRequestContext = icebergRequestContext;
  }

  @Override
  public EventSource eventSource() {
    return EventSource.GRAVITINO_ICEBERG_REST_SERVER;
  }

  @Override
  public OperationStatus operationStatus() {
    return OperationStatus.FAILURE;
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
   * {@inheritDoc}
   *
   * <p>Adds the generic Iceberg request-context facts, and the serialized request when {@link
   * #requestPayload()} is present, so listeners can read them from {@link #customInfo()} without
   * loading Iceberg REST classes. Failure events have no successful response.
   */
  @Override
  protected Map<String, String> ownCustomInfo() {
    return IcebergEvent.buildCustomInfo(
        icebergRequestContext.customInfo(), icebergRequestContext, requestPayload());
  }
}
