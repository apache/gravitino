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
package org.apache.gravitino.trino.connector.security;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import org.apache.gravitino.client.GravitinoAdminClient;
import org.apache.gravitino.trino.connector.GravitinoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@SuppressWarnings("deprecation")
public class TestGravitinoAuthProvider {

  @Test
  public void testResolveHostPlaceholder() throws Exception {
    String resolved = GravitinoAuthProvider.resolveHostPlaceholder("trino/_HOST@TEST.COM");
    assertEquals("trino/" + InetAddress.getLocalHost().getHostName() + "@TEST.COM", resolved);
  }

  @Test
  public void testResolveHostPlaceholderWithoutPlaceholder() {
    String principal = "trino/ky2@TEST.COM";
    assertEquals(principal, GravitinoAuthProvider.resolveHostPlaceholder(principal));
  }

  @Test
  public void testBuildClientNoAuth() {
    assertDoesNotThrow(() -> GravitinoAuthProvider.buildClient(buildConfig(ImmutableMap.of())));
  }

  @Test
  public void testBuildClientNoneAuth() {
    assertDoesNotThrow(
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "none"))));
  }

  @Test
  public void testBuildClientSimpleAuthWithUser() {
    assertDoesNotThrow(
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "simple",
                        GravitinoAuthProvider.SIMPLE_AUTH_USER_KEY, "alice"))));
  }

  @Test
  public void testBuildClientSimpleAuthNoUser() {
    assertDoesNotThrow(
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "simple"))));
  }

  @Test
  public void testBuildBasicAuth() {
    GravitinoAdminClient client =
        GravitinoAuthProvider.build(
            buildConfig(
                ImmutableMap.of(
                    GravitinoAuthProvider.AUTH_TYPE_KEY, "basic",
                    GravitinoAuthProvider.BASIC_USERNAME_KEY, "alice",
                    GravitinoAuthProvider.BASIC_PASSWORD_KEY, "secret")));
    assertNotNull(client);
  }

  @Test
  public void testBuildBasicAuthMissingUsername() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.build(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "basic",
                        GravitinoAuthProvider.BASIC_PASSWORD_KEY, "secret"))));
  }

  @Test
  public void testBuildBasicAuthMissingPassword() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.build(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "basic",
                        GravitinoAuthProvider.BASIC_USERNAME_KEY, "alice"))));
  }

  @Test
  public void testBuildBasicAuthBlankCredentials() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.build(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "basic",
                        GravitinoAuthProvider.BASIC_USERNAME_KEY, " ",
                        GravitinoAuthProvider.BASIC_PASSWORD_KEY, "secret"))));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.build(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "basic",
                        GravitinoAuthProvider.BASIC_USERNAME_KEY, "alice",
                        GravitinoAuthProvider.BASIC_PASSWORD_KEY, " "))));
  }

  @Test
  public void testBuildClientInvalidAuthType() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "invalid_type"))));
  }

  @Test
  public void testBuildClientOAuthMissingServerUri() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                        GravitinoAuthProvider.OAUTH_CREDENTIAL_KEY, "cred",
                        GravitinoAuthProvider.OAUTH_PATH_KEY, "oauth2/token",
                        GravitinoAuthProvider.OAUTH_SCOPE_KEY, "scope"))));
  }

  @Test
  public void testBuildClientOAuthMissingCredential() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                        GravitinoAuthProvider.OAUTH_SERVER_URI_KEY, "http://auth.example.com",
                        GravitinoAuthProvider.OAUTH_PATH_KEY, "oauth2/token",
                        GravitinoAuthProvider.OAUTH_SCOPE_KEY, "scope"))));
  }

  @Test
  public void testBuildClientKerberosMissingPrincipal() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "kerberos"))));
  }

  @Test
  public void testBuildClientKerberosKeytabNotFound(@TempDir java.nio.file.Path tempDir) {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "kerberos",
                        GravitinoAuthProvider.KERBEROS_PRINCIPAL_KEY, "user@REALM.COM",
                        GravitinoAuthProvider.KERBEROS_KEYTAB_FILE_PATH_KEY,
                            tempDir.resolve("missing.keytab").toString()))));
  }

  @Test
  public void testBuildClientKerberosWithKeytab(@TempDir java.nio.file.Path tempDir)
      throws IOException {
    File keytabFile = tempDir.resolve("user.keytab").toFile();
    Files.write(keytabFile.toPath(), new byte[0]);
    assertDoesNotThrow(
        () ->
            GravitinoAuthProvider.buildClient(
                buildConfig(
                    ImmutableMap.of(
                        GravitinoAuthProvider.AUTH_TYPE_KEY, "kerberos",
                        GravitinoAuthProvider.KERBEROS_PRINCIPAL_KEY, "user@REALM.COM",
                        GravitinoAuthProvider.KERBEROS_KEYTAB_FILE_PATH_KEY,
                            keytabFile.getAbsolutePath()))));
  }

  @Test
  public void testBuildResultContainsClient() {
    GravitinoAdminClient client = GravitinoAuthProvider.build(buildConfig(ImmutableMap.of()));
    assertNotNull(client);
  }

  @Test
  public void testBuildSimpleWithoutForwardUser() {
    GravitinoAdminClient client =
        GravitinoAuthProvider.build(
            buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "simple")));
    assertNotNull(client);
  }

  @Test
  public void testBuildForSessionSimple() {
    GravitinoConfig config =
        buildConfig(
            ImmutableMap.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "simple",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));

    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));

    GravitinoAdminClient client = GravitinoAuthProvider.buildForSession(config, session);
    assertNotNull(client);
  }

  @Test
  public void testBuildForSessionThrowsWhenForwardUserDisabled() {
    GravitinoConfig config =
        buildConfig(ImmutableMap.of(GravitinoAuthProvider.AUTH_TYPE_KEY, "simple"));
    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));

    assertThrows(
        IllegalArgumentException.class,
        () -> GravitinoAuthProvider.buildForSession(config, session));
  }

  @Test
  public void testBuildForSessionThrowsForNonSimpleAuthType() {
    GravitinoConfig config =
        buildConfig(
            ImmutableMap.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "kerberos",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));
    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));

    assertThrows(
        UnsupportedOperationException.class,
        () -> GravitinoAuthProvider.buildForSession(config, session));
  }

  @Test
  public void testBuildForSessionOAuth2() {
    GravitinoConfig config =
        buildConfig(
            ImmutableMap.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));

    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));
    when(session.getIdentity())
        .thenReturn(
            ConnectorIdentity.forUser("alice")
                .withExtraCredentials(ImmutableMap.of("token", "forwarded-user-jwt"))
                .build());

    GravitinoAdminClient client = GravitinoAuthProvider.buildForSession(config, session);
    assertNotNull(client);
  }

  @Test
  public void testBuildForSessionOAuth2WithCustomCredentialKey() {
    GravitinoConfig config =
        buildConfig(
            ImmutableMap.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true",
                GravitinoAuthProvider.USER_TOKEN_CREDENTIAL_KEY, "access_token"));

    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));
    when(session.getIdentity())
        .thenReturn(
            ConnectorIdentity.forUser("alice")
                .withExtraCredentials(ImmutableMap.of("access_token", "alice-jwt"))
                .build());

    GravitinoAdminClient client = GravitinoAuthProvider.buildForSession(config, session);
    assertNotNull(client);
  }

  @Test
  public void testBuildForSessionOAuth2ThrowsWhenTokenMissing() {
    GravitinoConfig config =
        buildConfig(
            ImmutableMap.of(
                GravitinoAuthProvider.AUTH_TYPE_KEY, "oauth2",
                GravitinoAuthProvider.FORWARD_SESSION_USER_KEY, "true"));

    ConnectorSession session = mock(ConnectorSession.class);
    when(session.getUser()).thenReturn("alice");
    when(session.getIdentity()).thenReturn(ConnectorIdentity.ofUser("alice"));
    when(session.getIdentity()).thenReturn(ConnectorIdentity.forUser("alice").build());

    assertThrows(
        TrinoException.class, () -> GravitinoAuthProvider.buildForSession(config, session));
  }

  private GravitinoConfig buildConfig(ImmutableMap<String, String> authConfig) {
    ImmutableMap.Builder<String, String> builder =
        ImmutableMap.<String, String>builder()
            .put("gravitino.uri", "http://127.0.0.1:8090")
            .put("gravitino.metalake", "test");
    builder.putAll(authConfig);
    return new GravitinoConfig(builder.build());
  }
}
