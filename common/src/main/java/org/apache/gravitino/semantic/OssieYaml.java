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
package org.apache.gravitino.semantic;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.util.JsonGeneratorDelegate;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;

/** Writes numeric metadata in YAML shared by Ossie documents. */
public final class OssieYaml {
  private OssieYaml() {}

  /**
   * Writes a document preserving decimal values across YAML readers.
   *
   * @param mapper the configured YAML mapper
   * @param document the document to serialize
   * @return the serialized YAML
   * @throws IOException if serialization fails
   */
  public static String write(ObjectMapper mapper, JsonNode document) throws IOException {
    StringWriter output = new StringWriter();
    try (JsonGenerator generator =
        new JsonGeneratorDelegate(mapper.createGenerator(output)) {
          /** {@inheritDoc} */
          @Override
          public void writeNumber(BigDecimal value) throws IOException {
            // PyYAML reads 1E-8 as text. Keep the exponent to avoid expanding large scales.
            String number = value.toString();
            int exponent = number.indexOf('E');
            if (exponent > 0 && number.indexOf('.') < 0) {
              delegate.writeNumber(
                  number.substring(0, exponent) + ".0" + number.substring(exponent));
            } else if (value.scale() == 0) {
              // Jackson normalizes 1.0 to a scale-zero decimal. Keep it distinct from integer 1.
              delegate.writeNumber(value.setScale(1));
            } else {
              delegate.writeNumber(value);
            }
          }
        }) {
      mapper.writeValue(generator, document);
    }
    return output.toString();
  }
}
