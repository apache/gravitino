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
package org.apache.gravitino.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;
import static org.mockserver.model.JsonBody.json;

import org.apache.gravitino.dto.responses.ErrorResponse;
import org.apache.gravitino.exceptions.TermVersionConflictException;
import org.apache.hc.core5.http.Method;
import org.junit.jupiter.api.Test;
import org.mockserver.matchers.Times;

/** Verifies term lifecycle requests and projections through the public Java client. */
class TestGlossaryTermReplacement extends TestBase {
  @Test
  void testReplacementLifecycle() throws Exception {
    String path = "/api/metalakes/lake/terms/Old%20term";
    String source = "Old term";
    try (GravitinoClient sdk =
        GravitinoClient.builder("http://localhost:" + mockServer.getLocalPort())
            .withMetalake("lake")
            .withVersionCheckDisabled()
            .build()) {
      mockServer
          .when(
              request(path)
                  .withMethod("PUT")
                  .withBody(
                      json(
                          """
          {"expectedRevision":"v1","updates":[{"@type":"setStatus","status":"DEPRECATED"},
          {"@type":"setReplacement","replacement":"Next"}]}
          """)),
              Times.once())
          .respond(
              response()
                  .withBody(
                      """
          {"code":0,"term":{"revisionToken":"v2","replacedBy":"Next"}}
          """));
      assertEquals("v2", sdk.deprecateTerm(source, "Next", "v1"));
      mockServer
          .when(request(path).withMethod("GET"), Times.once())
          .respond(
              response()
                  .withBody("""
          {"code":0,"term":{"replacedBy":"Next"}}
          """));
      assertEquals("Next", sdk.getTermReplacement(source).orElseThrow());

      mockServer
          .when(
              request(path)
                  .withMethod("PUT")
                  .withBody(
                      json(
                          """
          {"updates":[{"@type":"clearReplacement","replacement":"Next"}],"expectedRevision":"v2"}
          """)),
              Times.once())
          .respond(
              response()
                  .withBody("""
          {"code":0,"term":{"revisionToken":"v3"}}
          """));
      assertEquals("v3", sdk.clearTermReplacement(source, "Next", "v2"));
      mockServer
          .when(request(path).withMethod("GET"), Times.once())
          .respond(response().withBody("""
          {"code":0,"term":{}}
          """));
      assertTrue(sdk.getTermReplacement(source).isEmpty());
      mockServer
          .when(
              request(path)
                  .withMethod("PUT")
                  .withBody(
                      json(
                          """
          {"updates":[{"@type":"setStatus","status":"DEPRECATED"}]}
          """)),
              Times.once())
          .respond(
              response()
                  .withBody("""
          {"code":0,"term":{"revisionToken":"v3"}}
          """));
      assertEquals("v3", sdk.deprecateTerm(source, null, null));

      buildMockResource(
          Method.PUT,
          path,
          null,
          ErrorResponse.optimisticLockConflict(
              "TermVersionConflictException", "stale", new TermVersionConflictException("stale")),
          409);
      assertThrows(
          TermVersionConflictException.class, () -> sdk.clearTermReplacement(source, "Next", "v1"));
    }
  }
}
