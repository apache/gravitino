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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Schema;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestLanceAuthorizationTableLocationAuthorizer {

  @Test
  void testCatalogOrMetalakeOwnerCanUseArbitraryLocation() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> true);
    Catalog catalog = mockCatalog("repro_lcat", Collections.emptyMap());
    Schema schema = mockSchema("mine_s", Collections.emptyMap());

    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "t1", "file:///tmp/repro_lcat/victim_s/vt/"));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "t1", "s3://other-bucket/external/t1"));
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation(catalog, schema, "t1", null));
  }

  @Test
  void testNonOwnerRejectedWhenCatalogHasNoLocationEvenIfSchemaSetsLocation() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);
    Catalog catalog = mockCatalog("repro_lcat", Collections.emptyMap());
    // Mutable schema.location must not allow a schema owner to grant themselves an arbitrary scope.
    Schema schema = mockSchema("mine_s", Map.of(Schema.PROPERTY_LOCATION, "file:///tmp/victim_s"));

    ForbiddenException ex =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    catalog, schema, "t1", "file:///tmp/victim_s/t1?X-Amz-Signature=SECRET"));
    assertTrue(ex.getMessage().contains("repro_lcat.mine_s"));
    assertFalse(ex.getMessage().contains("victim_s"));
    assertFalse(ex.getMessage().contains("SECRET"));

    // Omitting table location must also be rejected when schema.location was rewritten.
    assertThrows(
        ForbiddenException.class,
        () -> authorizer.authorizeTableLocation(catalog, schema, "t1", null));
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
    Catalog catalog =
        mockCatalog("repro_lcat", Map.of(Catalog.PROPERTY_LOCATION, catalogDir.toUri().toString()));
    Schema cleanMineSchema = mockSchema("mine_s", Collections.emptyMap());
    // Even if schema owner rewrote schema.location to victim_s, catalog-derived root wins.
    Schema rewrittenMineSchema =
        mockSchema("mine_s", Map.of(Schema.PROPERTY_LOCATION, victimSchemaDir.toUri().toString()));

    // Omitted location succeeds for clean schema, but is rejected when schema.location is outside.
    assertDoesNotThrow(
        () -> authorizer.authorizeTableLocation(catalog, cleanMineSchema, "t1", null));
    assertThrows(
        ForbiddenException.class,
        () -> authorizer.authorizeTableLocation(catalog, rewrittenMineSchema, "t1", null));

    // Valid locations strictly inside mine_s (both file: URI and bare path with spaces)
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog,
                rewrittenMineSchema,
                "t1",
                mineSchemaDir.resolve("table 1").toUri().toString()));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog,
                rewrittenMineSchema,
                "t2",
                mineSchemaDir.resolve("nested/t2").toUri().toString()));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog, rewrittenMineSchema, "t3", mineSchemaDir.resolve("table 1").toString()));

    // Leading or trailing whitespace is rejected so validated path matches stored path verbatim.
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", " " + mineSchemaDir.resolve("t1")));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", mineSchemaDir.resolve("t1") + " "));

    // Another schema's directory and another table's location (issue #13696 reproductions)
    ForbiddenException deniedSchema =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    catalog, rewrittenMineSchema, "over", victimSchemaDir.toUri().toString()));
    assertFalse(deniedSchema.getMessage().contains("victim_s"));
    assertFalse(deniedSchema.getMessage().contains(catalogDir.toString()));

    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, rewrittenMineSchema, "copy", victimTableDir.toUri().toString()));

    // Schema root itself, sibling prefix, traversal, query/fragment, and scheme mismatch
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", mineSchemaDir.toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", siblingSchemaDir.resolve("t1").toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", mineSchemaDir.toUri() + "../victim_s/vt"));
    ForbiddenException signedDenied =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    catalog,
                    cleanMineSchema,
                    "t1",
                    mineSchemaDir.resolve("t1").toUri() + "?sig=SECRET"));
    assertFalse(signedDenied.getMessage().contains("SECRET"));
    assertFalse(signedDenied.getMessage().contains("sig="));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", "s3://bucket/repro_lcat/mine_s/t1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", "file://otherhost" + mineSchemaDir.resolve("t1")));

    // Symlink escaping mine_s into victim_s, symlink/.. lexical trap, and dangling symlink
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", symlinkToVictim.resolve("vt").toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", symlinkToVictim.toUri().toString()));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", symlinkToVictim + "/../t1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, cleanMineSchema, "t1", danglingSymlink.resolve("t1").toUri().toString()));

    // Slash-containing or traversal schema names must not alias or nest inside another schema.
    for (String unsafeSchema :
        new String[] {"victim_s/", "mine_s/victim_s", "../victim_s", ".", "..", " mine_s"}) {
      Schema badSchema = mockSchema(unsafeSchema, Collections.emptyMap());
      assertThrows(
          ForbiddenException.class,
          () ->
              authorizer.authorizeTableLocation(
                  catalog, badSchema, "t1", victimTableDir.toUri().toString()));
    }
  }

  @Test
  void testNonOwnerRemoteUriValidationAndRedaction() {
    LanceAuthorizationTableLocationAuthorizer authorizer =
        new LanceAuthorizationTableLocationAuthorizer(catalog -> false);
    Catalog catalog = mockCatalog("cat", Map.of(Catalog.PROPERTY_LOCATION, "s3://bucket/v1/"));
    Schema schema = mockSchema("mine_s", Collections.emptyMap());

    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://bucket/v1/mine_s/table1"));
    assertDoesNotThrow(
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "S3://BUCKET/v1/mine_s/sub/table1/"));
    assertDoesNotThrow(() -> authorizer.authorizeTableLocation(catalog, schema, "table1", null));

    // Segment boundary, root itself, traversal, scheme/host mismatch, signed query, whitespace
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://bucket/v1/mine_s2/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(catalog, schema, "table1", "s3://bucket/v1/mine_s/"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://bucket/v1/mine_s/../victim_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3a://bucket/v1/mine_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://other-bucket/v1/mine_s/table1"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", " s3://bucket/v1/mine_s/table1"));
    ForbiddenException queryDenied =
        assertThrows(
            ForbiddenException.class,
            () ->
                authorizer.authorizeTableLocation(
                    catalog,
                    schema,
                    "table1",
                    "s3://bucket/v1/mine_s/table1?X-Amz-Signature=TOPSECRET"));
    assertFalse(queryDenied.getMessage().contains("TOPSECRET"));
    assertFalse(queryDenied.getMessage().contains("s3://"));

    // Encoded slash and encoded parent traversal in remote locations are rejected.
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://bucket/v1/mine_s/a%2fb"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeTableLocation(
                catalog, schema, "table1", "s3://bucket/v1/mine_s/%2e%2e/victim_s/t1"));

    // URI delimiters (#, ?, %) in remote schema names must not widen the root to sibling schemas.
    for (String unsafeSchema :
        new String[] {"#foo", "?foo", "foo#bar", "foo?bar", "foo%2Fbar", "victim_s/"}) {
      Schema badSchema = mockSchema(unsafeSchema, Collections.emptyMap());
      assertThrows(
          ForbiddenException.class,
          () ->
              authorizer.authorizeTableLocation(
                  catalog, badSchema, "table1", "s3://bucket/v1/victim_s/table1"));
    }

    // Provisioned-location check rejects out-of-scope provider results and allows in-scope ones.
    assertDoesNotThrow(
        () ->
            authorizer.authorizeProvisionedLocation(
                catalog, "mine_s", "s3://bucket/v1/mine_s/table1/"));
    assertThrows(
        ForbiddenException.class,
        () ->
            authorizer.authorizeProvisionedLocation(
                catalog, "mine_s", "s3://bucket/v1/victim_s/table1/"));
  }

  private static Catalog mockCatalog(String name, Map<String, String> properties) {
    Catalog catalog = mock(Catalog.class);
    when(catalog.name()).thenReturn(name);
    when(catalog.properties()).thenReturn(properties);
    return catalog;
  }

  private static Schema mockSchema(String name, Map<String, String> properties) {
    Schema schema = mock(Schema.class);
    when(schema.name()).thenReturn(name);
    when(schema.properties()).thenReturn(properties);
    return schema;
  }
}
