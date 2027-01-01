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
package org.apache.gravitino.server.web.rest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.catalog.FilesetLocationInUseException;
import org.apache.gravitino.catalog.FilesetLocationOverlapException;
import org.apache.gravitino.exceptions.InUseException;
import org.apache.gravitino.server.authorization.MetadataAuthzHelper;
import org.apache.gravitino.server.authorization.expression.AuthorizationExpressionConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tells the caller of a request that was refused because of overlapping fileset locations which
 * filesets are in the way, without naming the ones the caller cannot load.
 */
final class FilesetOverlapRefusals {

  private static final Logger LOG = LoggerFactory.getLogger(FilesetOverlapRefusals.class);

  private static final int MAX_LISTED_NAMES = 10;

  private FilesetOverlapRefusals() {}

  /**
   * Runs a request, and rewrites a refusal for the current user. It must run as that user.
   *
   * @param <T> the type of the result
   * @param metalake the metalake of the request
   * @param request the request to run
   * @return the result of the request
   * @throws InUseException if a drop is refused because other filesets use the same storage
   * @throws IllegalArgumentException if a create or a type conversion is refused because its
   *     storage location overlaps the ones of other filesets
   */
  static <T> T run(String metalake, Supplier<T> request) {
    try {
      return request.get();
    } catch (FilesetLocationInUseException refusal) {
      // The refusal is not kept as the cause, the response would carry its stack trace.
      throw new InUseException(
          "%s",
          message(
              metalake,
              refusal.conflictingFilesets(),
              "Cannot drop: the drop would delete the data of %d other fileset(s) with "
                  + "overlapping storage locations",
              FilesetLocationInUseException.RESOLUTION));
    } catch (FilesetLocationOverlapException refusal) {
      throw new IllegalArgumentException(
          message(
              metalake,
              refusal.overlappingFilesets(),
              "The storage location overlaps the storage locations of %d other fileset(s)",
              FilesetLocationOverlapException.RESOLUTION));
    }
  }

  private static String message(
      String metalake, List<NameIdentifier> filesets, String summary, String resolution) {
    List<String> names =
        loadable(metalake, filesets).stream()
            .map(
                ident ->
                    String.join(
                        ".", ident.namespace().level(1), ident.namespace().level(2), ident.name()))
            .sorted()
            .collect(Collectors.toList());
    int hidden = filesets.size() - names.size();

    StringBuilder message = new StringBuilder(String.format(summary, filesets.size()));
    if (!names.isEmpty()) {
      int listed = Math.min(names.size(), MAX_LISTED_NAMES);
      message.append(": ").append(String.join(", ", names.subList(0, listed)));
      if (names.size() > listed) {
        message.append(" and ").append(names.size() - listed).append(" more");
      }
    }
    message.append(". ");
    if (hidden > 0) {
      message
          .append(hidden)
          .append(" of them are not visible to you, ask the metalake owner about them. ");
    }
    return message.append(resolution).toString();
  }

  private static List<NameIdentifier> loadable(String metalake, List<NameIdentifier> filesets) {
    List<NameIdentifier> loadable = new ArrayList<>();
    // The filter preloads the filesets into the cache with a read that covers one schema only.
    Map<Namespace, List<NameIdentifier>> bySchema =
        filesets.stream().collect(Collectors.groupingBy(NameIdentifier::namespace));
    bySchema.forEach(
        (schema, idents) -> {
          try {
            Collections.addAll(
                loadable,
                MetadataAuthzHelper.filterByExpression(
                    metalake,
                    AuthorizationExpressionConstants.LOAD_FILESET_AUTHORIZATION_EXPRESSION,
                    Entity.EntityType.FILESET,
                    idents.toArray(new NameIdentifier[0])));
          } catch (RuntimeException e) {
            // Their names stay hidden, the refusal itself is still reported.
            LOG.warn("Cannot check the access to the filesets under {}", schema, e);
          }
        });
    return loadable;
  }
}
