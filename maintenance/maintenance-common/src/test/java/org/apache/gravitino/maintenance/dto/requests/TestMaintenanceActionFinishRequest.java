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
package org.apache.gravitino.maintenance.dto.requests;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.gravitino.maintenance.dto.MaintenanceActionStatus;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link MaintenanceActionFinishRequest}. */
public class TestMaintenanceActionFinishRequest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void testRoundTripWithResult() throws Exception {
    MaintenanceActionFinishRequest request =
        new MaintenanceActionFinishRequest(1L, 2L, MaintenanceActionStatus.FAILED, "boom");
    request.validate();
    assertEquals(
        request,
        MAPPER.readValue(MAPPER.writeValueAsString(request), MaintenanceActionFinishRequest.class));
  }

  @Test
  public void testRequestWithoutResultIsValid() throws Exception {
    MaintenanceActionFinishRequest request =
        MAPPER.readValue("{\"tableId\":1,\"policyId\":2}", MaintenanceActionFinishRequest.class);
    request.validate();
    assertNull(request.getStatus());
    assertNull(request.getError());
  }

  @Test
  public void testErrorRequiresFailedStatus() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new MaintenanceActionFinishRequest(1L, 2L, null, "boom").validate());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new MaintenanceActionFinishRequest(1L, 2L, MaintenanceActionStatus.SKIPPED, "boom")
                .validate());
    new MaintenanceActionFinishRequest(1L, 2L, MaintenanceActionStatus.FAILED, null).validate();
  }
}
