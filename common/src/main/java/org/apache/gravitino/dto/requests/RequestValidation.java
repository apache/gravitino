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

import com.google.common.base.Preconditions;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.math.NumberUtils;

final class RequestValidation {
  private RequestValidation() {}

  static void properties(Map<String, String> properties) {
    entries(properties, "properties");
  }

  static void entries(Map<String, String> entries, String field) {
    if (entries != null) {
      entries.forEach(
          (key, value) -> {
            Preconditions.checkArgument(key != null, "%s must not contain null keys", field);
            Preconditions.checkArgument(value != null, "%s[%s] must not be null", field, key);
          });
    }
  }

  static void elements(Object[] elements, String field) {
    if (elements != null) {
      for (int i = 0; i < elements.length; i++) {
        Preconditions.checkArgument(elements[i] != null, "%s[%s] must not be null", field, i);
      }
    }
  }

  static void aliases(String[] aliases) {
    if (aliases != null) {
      for (String alias : aliases) {
        Preconditions.checkArgument(
            StringUtils.isNotBlank(alias), "alias must not be null or empty");
        Preconditions.checkArgument(
            !NumberUtils.isCreatable(alias), "alias must not be a number or a number string");
      }
    }
  }
}
