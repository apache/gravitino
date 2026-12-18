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
package org.apache.gravitino.lance.service.authorization;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestLanceAuthorizationTableLocationAuthorizer {

  @Test
  void testCatalogOrMetalakeOwnerCanUseArbitraryLocation() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> true);
    String root = null;

    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "file:///tmp/repro_lcat/victim_s/vt/"));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://other-bucket/external/t1"));
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation("repro_lcat", "mine_s", root, null));
  }

  @Test
  void testNonOwnerRejectedWhenCatalogHasNoLocation() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);
    String root = null;

    ForbiddenException ex =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    "repro_lcat",
                    "mine_s",
                    root,
                    "file:///tmp/victim_s/t1?X-Amz-Signature=SECRET"));
    assertTrue(ex.getMessage().contains("repro_lcat.mine_s"));
    assertFalse(ex.getMessage().contains("victim_s"));
    assertFalse(ex.getMessage().contains("SECRET"));

    // An omitted table location still requires a configured catalog root.
    assertThrows(
        ForbiddenException.class,
        () -> authorizer.authorizeTableLocation("repro_lcat", "mine_s", root, null));
  }

  @Test
  void testNonOwnerLocalLocationValidationAndSymlinkDefense(@TempDir Path tempDir)
      throws Exception {
    Path catalogDir = Files.createDirectories(tempDir.resolve("repro lcat"));
    Path mineSchemaDir = Files.createDirectories(catalogDir.resolve("mine_s"));
    Path victimSchemaDir = Files.createDirectories(catalogDir.resolve("victim_s"));
    Path victimTableDir = Files.createDirectories(victimSchemaDir.resolve("vt"));
    Path siblingSchemaDir = Files.createDirectories(catalogDir.resolve("mine_s2"));

    Path symlinkToVictim =
        Files.createSymbolicLink(mineSchemaDir.resolve("evil_link"), victimSchemaDir);
    Path danglingSymlink =
        Files.createSymbolicLink(
            mineSchemaDir.resolve("dangling_link"), victimSchemaDir.resolve("missing"));

    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);
    String root = catalogDir.toUri().toString();
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation("repro_lcat", "mine_s", root, null));
    Path regularFile = Files.createFile(mineSchemaDir.resolve("regular_file"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, regularFile.resolve("child").toString()));

    // Valid locations strictly inside mine_s (both file: URI and bare path with spaces)
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, mineSchemaDir.resolve("table 1").toUri().toString()));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat",
                "mine_s",
                root,
                mineSchemaDir.resolve("nested/t2").toUri().toString()));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, mineSchemaDir.resolve("table 1").toString()));

    // Leading or trailing whitespace is rejected so validated path matches stored path verbatim.
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, " " + mineSchemaDir.resolve("t1")));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, mineSchemaDir.resolve("t1") + " "));

    // Another schema's directory and another table's location (issue #13696 reproductions)
    ForbiddenException deniedSchema =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    "repro_lcat", "mine_s", root, victimSchemaDir.toUri().toString()));
    assertFalse(deniedSchema.getMessage().contains("victim_s"));
    assertFalse(deniedSchema.getMessage().contains(catalogDir.toString()));

    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, victimTableDir.toUri().toString()));

    // Schema root itself, sibling prefix, traversal, query/fragment, and scheme mismatch
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, mineSchemaDir.toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, siblingSchemaDir.resolve("t1").toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, mineSchemaDir.toUri() + "../victim_s/vt"));
    ForbiddenException signedDenied =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    "repro_lcat",
                    "mine_s",
                    root,
                    mineSchemaDir.resolve("t1").toUri() + "?sig=SECRET"));
    assertFalse(signedDenied.getMessage().contains("SECRET"));
    assertFalse(signedDenied.getMessage().contains("sig="));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/repro_lcat/mine_s/t1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "file://otherhost" + mineSchemaDir.resolve("t1")));

    // Symlink escaping mine_s into victim_s, symlink/.. lexical trap, and dangling symlink
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, symlinkToVictim.resolve("vt").toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, symlinkToVictim.toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, symlinkToVictim + "/../t1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, danglingSymlink.resolve("t1").toUri().toString()));

    // Slash-containing or traversal schema names must not alias or nest inside another schema.
    for (String unsafeSchema :
        new String[] {"victim_s/", "mine_s/victim_s", "../victim_s", ".", "..", " mine_s"}) {
      assertThrows(
          ForbiddenException.class,
          () ->
              authorizer.authorizeTableLocation(
                  "repro_lcat", unsafeSchema, root, victimTableDir.toUri().toString()));
    }
  }

  @Test
  void testCatalogLocationPreservesDirectoryNameWhitespace(@TempDir Path tempDir) {
    String root = tempDir.resolve("warehouse ").toString();
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);

    assertDoesNotThrow(
        () -> authorizer.authorizeTableLocation("cat", "s", root, root + "/s/table"));
    assertThrows(
        ForbiddenException.class,
        () -> authorizer.authorizeTableLocation("cat", "s", root, root.trim() + "/s/table"));
  }

  @Test
  void testBareLocalCatalogRootAllowsUriDelimitersInSchemaName(@TempDir Path tempDir) {
    String root = tempDir.resolve("warehouse").toString();
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);

    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "cat", "sales#archive", root, root + "/sales#archive/t1"));
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation("cat", "sales#archive", root, null));
    assertThrows(
        ForbiddenException.class,
        () -> authorizer.authorizeTableLocation("cat", "sales#archive", root, root + "/victim/t1"));
  }

  @Test
  void testNonOwnerRemoteUriValidationAndRedaction() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);
    String root = "s3://bucket/v1/";

    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s/table1"));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "S3://BUCKET/v1/mine_s/sub/table1/"));
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation("repro_lcat", "mine_s", root, null));

    // Segment boundary, root itself, traversal, scheme/host mismatch, signed query, whitespace
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s2/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s/"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s/../victim_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3a://bucket/v1/mine_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://other-bucket/v1/mine_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, " s3://bucket/v1/mine_s/table1"));
    ForbiddenException queryDenied =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    "repro_lcat",
                    "mine_s",
                    root,
                    "s3://bucket/v1/mine_s/table1?X-Amz-Signature=TOPSECRET"));
    assertFalse(queryDenied.getMessage().contains("TOPSECRET"));
    assertFalse(queryDenied.getMessage().contains("s3://"));

    // Encoded slash and encoded parent traversal in remote locations are rejected.
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s/a%2fb"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                "repro_lcat", "mine_s", root, "s3://bucket/v1/mine_s/%2e%2e/victim_s/t1"));

    // URI delimiters (#, ?, %) in remote schema names must not widen the root to sibling schemas.
    for (String unsafeSchema :
        new String[] {"#foo", "?foo", "foo#bar", "foo?bar", "foo%2Fbar", "victim_s/"}) {
      assertThrows(
          ForbiddenException.class,
          () ->
              authorizer.authorizeTableLocation(
                  "repro_lcat", unsafeSchema, root, "s3://bucket/v1/victim_s/table1"));
    }
  }
}
