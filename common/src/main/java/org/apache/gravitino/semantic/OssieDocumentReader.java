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

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.util.JsonParserDelegate;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.dataformat.yaml.YAMLParser;
import java.io.IOException;
import javax.annotation.Nullable;

/** Reads standalone Ossie documents without converting aliases to ordinary strings. */
public final class OssieDocumentReader {
  private OssieDocumentReader() {}

  /**
   * Reads exactly one document with the caller's duplicate key and number settings.
   *
   * @param mapper the JSON or YAML mapper used for this document type
   * @param content the document source
   * @return the parsed document
   * @throws IOException if the document contains an alias or cannot be parsed
   */
  public static JsonNode readTree(ObjectMapper mapper, String content) throws IOException {
    ObjectReader reader = mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    try (JsonParser parser = mapper.createParser(content)) {
      if (!(parser instanceof YAMLParser)) {
        return reader.readTree(parser);
      }
      YAMLParser yaml = (YAMLParser) parser;
      // Jackson exposes an alias as a string containing the anchor name. Once converted to a
      // tree it is indistinguishable from a literal, so check before binding each token.
      return reader.readTree(
          new JsonParserDelegate(parser) {
            /** {@inheritDoc} */
            @Override
            @Nullable
            public JsonToken nextToken() throws IOException {
              JsonToken token = super.nextToken();
              if (yaml.isCurrentAlias()) {
                throw new JsonParseException(
                    parser, "YAML aliases are not supported. Expand aliases before importing.");
              }
              return token;
            }
          });
    }
  }
}
