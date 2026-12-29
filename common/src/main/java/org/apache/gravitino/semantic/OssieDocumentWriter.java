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

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.StringWriter;
import java.util.Map;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.emitter.Emitter;
import org.yaml.snakeyaml.events.DocumentEndEvent;
import org.yaml.snakeyaml.events.DocumentStartEvent;
import org.yaml.snakeyaml.events.ImplicitTuple;
import org.yaml.snakeyaml.events.MappingEndEvent;
import org.yaml.snakeyaml.events.MappingStartEvent;
import org.yaml.snakeyaml.events.ScalarEvent;
import org.yaml.snakeyaml.events.SequenceEndEvent;
import org.yaml.snakeyaml.events.SequenceStartEvent;
import org.yaml.snakeyaml.events.StreamEndEvent;
import org.yaml.snakeyaml.events.StreamStartEvent;

/**
 * Writes standalone Ossie YAML documents while quoting keys that YAML parsers may interpret as
 * directives or normalize as line breaks.
 */
public final class OssieDocumentWriter {

  private static final ImplicitTuple PLAIN_IMPLICIT = new ImplicitTuple(true, false);
  private static final ImplicitTuple NON_PLAIN_IMPLICIT = new ImplicitTuple(false, true);

  private OssieDocumentWriter() {}

  /**
   * Serializes a JSON tree to YAML without a document start marker, quoting mapping keys such as
   * {@code <<} and keys containing YAML line-break characters (including U+0085).
   *
   * @param root the document root node
   * @return the serialized YAML string
   * @throws IOException if emitting the YAML stream fails
   */
  public static String writeYaml(JsonNode root) throws IOException {
    StringWriter writer = new StringWriter();
    DumperOptions options = new DumperOptions();
    options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
    options.setPrettyFlow(true);
    options.setIndent(2);
    options.setAllowUnicode(true);

    Emitter emitter = new Emitter(writer, options);
    emitter.emit(new StreamStartEvent(null, null));
    emitter.emit(new DocumentStartEvent(null, null, false, null, null));
    emitNode(emitter, root);
    emitter.emit(new DocumentEndEvent(null, null, false));
    emitter.emit(new StreamEndEvent(null, null));
    return writer.toString();
  }

  private static void emitNode(Emitter emitter, JsonNode node) throws IOException {
    if (node.isObject()) {
      emitter.emit(
          new MappingStartEvent(null, null, true, null, null, DumperOptions.FlowStyle.BLOCK));
      for (Map.Entry<String, JsonNode> entry : node.properties()) {
        emitKey(emitter, entry.getKey());
        emitNode(emitter, entry.getValue());
      }
      emitter.emit(new MappingEndEvent(null, null));
      return;
    }
    if (node.isArray()) {
      emitter.emit(
          new SequenceStartEvent(null, null, true, null, null, DumperOptions.FlowStyle.BLOCK));
      for (JsonNode element : node) {
        emitNode(emitter, element);
      }
      emitter.emit(new SequenceEndEvent(null, null));
      return;
    }
    if (node.isTextual()) {
      emitter.emit(
          new ScalarEvent(
              null,
              null,
              NON_PLAIN_IMPLICIT,
              node.textValue(),
              null,
              null,
              DumperOptions.ScalarStyle.DOUBLE_QUOTED));
      return;
    }
    if (node.isNull()) {
      emitter.emit(
          new ScalarEvent(
              null, null, PLAIN_IMPLICIT, "null", null, null, DumperOptions.ScalarStyle.PLAIN));
      return;
    }
    emitter.emit(
        new ScalarEvent(
            null,
            null,
            PLAIN_IMPLICIT,
            node.asText(),
            null,
            null,
            DumperOptions.ScalarStyle.PLAIN));
  }

  private static void emitKey(Emitter emitter, String key) throws IOException {
    if (shouldQuoteKey(key)) {
      emitter.emit(
          new ScalarEvent(
              null,
              null,
              NON_PLAIN_IMPLICIT,
              key,
              null,
              null,
              DumperOptions.ScalarStyle.DOUBLE_QUOTED));
    } else {
      emitter.emit(
          new ScalarEvent(
              null, null, PLAIN_IMPLICIT, key, null, null, DumperOptions.ScalarStyle.PLAIN));
    }
  }

  private static boolean shouldQuoteKey(String key) {
    if ("<<".equals(key) || key.isEmpty()) {
      return true;
    }
    for (int i = 0; i < key.length(); i++) {
      char ch = key.charAt(i);
      if (ch == '\n' || ch == '\r' || ch == '\u0085' || ch == '\u2028' || ch == '\u2029') {
        return true;
      }
    }
    return false;
  }
}
