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
package org.apache.gravitino.dto.requests;

import org.apache.gravitino.dto.requests.ModelVersionUpdateRequest.UpdateModelVersionAliasesRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestModelVersionUpdatesRequest {

  @Test
  public void testModelVersionUpdatesRequestWithUpdatesNull() {
    ModelVersionUpdatesRequest modelVersionUpdatesRequest = new ModelVersionUpdatesRequest(null);

    Assertions.assertThrows(
        IllegalArgumentException.class,
        modelVersionUpdatesRequest::validate,
        "updates cannot be null");
  }

  @Test
  public void testAliasesToAddRejectsBlankAndNumericAliases() {
    for (String alias : new String[] {"", " ", "2"}) {
      UpdateModelVersionAliasesRequest add =
          new UpdateModelVersionAliasesRequest(new String[] {alias}, null);
      Assertions.assertThrows(IllegalArgumentException.class, add::validate);

      UpdateModelVersionAliasesRequest remove =
          new UpdateModelVersionAliasesRequest(null, new String[] {alias});
      Assertions.assertDoesNotThrow(remove::validate);
    }
  }
}
