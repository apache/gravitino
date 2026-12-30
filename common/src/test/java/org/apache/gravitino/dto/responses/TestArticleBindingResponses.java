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
package org.apache.gravitino.dto.responses;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.gravitino.json.JsonUtils;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestArticleBindingResponses {
  private static final ObjectMapper MAPPER = JsonUtils.objectMapper();

  @ParameterizedTest
  @ValueSource(strings = {"", ",\"hasMore\":null"})
  void requiresContinuationFlag(String flag) {
    assertThrows(
        JsonMappingException.class,
        () -> MAPPER.readValue("{\"terms\":[]" + flag + "}", ArticleTermBindingsResponse.class));
    assertThrows(
        JsonMappingException.class,
        () -> MAPPER.readValue("{\"objects\":[]" + flag + "}", ArticleAssetBindingsResponse.class));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void preservesContinuationFlag(boolean hasMore) throws Exception {
    assertEquals(
        hasMore,
        MAPPER
            .readValue(
                "{\"terms\":[],\"hasMore\":" + hasMore + "}", ArticleTermBindingsResponse.class)
            .isHasMore());
    assertEquals(
        hasMore,
        MAPPER
            .readValue(
                "{\"objects\":[],\"hasMore\":" + hasMore + "}", ArticleAssetBindingsResponse.class)
            .isHasMore());
  }
}
