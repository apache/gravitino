/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */
package org.apache.gravitino.catalog.hadoop.fs;

import static org.apache.gravitino.catalog.hadoop.fs.kerberos.AuthenticationConfig.IMPERSONATION_ENABLE_KEY;
import static org.apache.gravitino.catalog.hadoop.fs.kerberos.KerberosConfig.PRINCIPAL_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

/** Tests for {@link HDFSFileSystemProvider}. */
public class TestHDFSFileSystemProvider {

  /** Verifies that an absent authority stays distinct from a literal {@code null} authority. */
  @Test
  public void testGetFullAuthoritySeparatesAbsentFromLiteralNullAuthority() {
    HDFSFileSystemProvider provider = new HDFSFileSystemProvider();
    Path absent = new Path("hdfs:///warehouse");
    Path literalNull = new Path("hdfs://null/warehouse");

    assertNull(provider.getFullAuthority(absent, ImmutableMap.of()));
    assertEquals("null", provider.getFullAuthority(literalNull, ImmutableMap.of()));

    Map<String, String> simpleDefaults = ImmutableMap.of(IMPERSONATION_ENABLE_KEY, "false");
    assertEquals("?impersonation_enabled=false", provider.getFullAuthority(absent, simpleDefaults));
    assertEquals(
        "null?impersonation_enabled=false", provider.getFullAuthority(literalNull, simpleDefaults));
    assertNotEquals(
        provider.getFullAuthority(absent, simpleDefaults),
        provider.getFullAuthority(literalNull, simpleDefaults));

    Map<String, String> kerberosDefaults =
        ImmutableMap.of(PRINCIPAL_KEY, "svc@EXAMPLE.COM", IMPERSONATION_ENABLE_KEY, "false");
    assertEquals(
        "svc@?impersonation_enabled=false", provider.getFullAuthority(absent, kerberosDefaults));
    assertEquals(
        "svc@null?impersonation_enabled=false",
        provider.getFullAuthority(literalNull, kerberosDefaults));
    assertNotEquals(
        provider.getFullAuthority(absent, kerberosDefaults),
        provider.getFullAuthority(literalNull, kerberosDefaults));
  }
}
