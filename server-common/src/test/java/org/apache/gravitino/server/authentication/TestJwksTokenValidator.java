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

package org.apache.gravitino.server.authentication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSObject;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.Payload;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.jwk.source.JWKSourceBuilder;
import com.nimbusds.jose.proc.SecurityContext;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.net.URL;
import java.security.Principal;
import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Config;
import org.apache.gravitino.UserPrincipal;
import org.apache.gravitino.auth.PrincipalMapper;
import org.apache.gravitino.exceptions.TokenExpiredException;
import org.apache.gravitino.exceptions.UnauthorizedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

public class TestJwksTokenValidator {

  private JwksTokenValidator validator;
  private String serviceAudience = "test-service";
  private String validJwksUri = "https://login.microsoftonline.com/common/discovery/v2.0/keys";

  @BeforeEach
  public void setUp() {
    validator = new JwksTokenValidator();
  }

  private Config createConfig(Map<String, String> properties) {
    Config config = new Config(false) {};
    config.loadFromMap(properties, k -> true);
    return config;
  }

  @Test
  void testVerifiedAttributesAndRequiredIssuer() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    properties.put("gravitino.authenticator.oauth.userAttributes", "dept,roles");
    properties.put("gravitino.authenticator.oauth.requestAttributes", "client_id");
    assertThrows(
        IllegalArgumentException.class, () -> validator.initialize(createConfig(properties)));
    properties.put("gravitino.authenticator.oauth.authority", "https://issuer.test");
    validator.initialize(createConfig(properties));
    RSAKey rsa = new RSAKeyGenerator(2048).generate();
    JWKSource<SecurityContext> source = (selector, context) -> List.of(rsa.toPublicJWK());
    FieldUtils.writeField(validator, "jwkSource", source, true);
    JWTClaimsSet.Builder claims =
        new JWTClaimsSet.Builder()
            .subject("alice")
            .issuer("https://issuer.test")
            .audience(serviceAudience)
            .claim("dept", "HR")
            .claim("roles", List.of("staff"))
            .claim("azp", "ignored");
    for (boolean grouped : new boolean[] {false, true}) {
      claims.expirationTime(Date.from(Instant.now().plusSeconds(600)));
      if (grouped) {
        claims.claim("groups", List.of("staff")).claim("client_id", "portal");
      }
      String token = sign(rsa, claims.build());
      UserPrincipal principal = (UserPrincipal) validator.validateToken(token, serviceAudience);
      assertEquals(grouped ? 1 : 0, principal.getGroups().size());
      assertEquals("HR", principal.userAttribute("dept").orElseThrow());
      assertTrue(principal.userAttribute("roles").isEmpty());
      assertEquals(grouped ? "portal" : null, principal.requestAttribute("client_id").orElse(null));
      assertThrows(UnauthorizedException.class, () -> validator.validateToken(token, "wrong"));
    }
    String wrongIssuer = sign(rsa, claims.issuer("other").build());
    assertThrows(
        UnauthorizedException.class, () -> validator.validateToken(wrongIssuer, serviceAudience));
  }

  @Test
  void testAttributesRequireNonNullExpiration() throws Exception {
    RSAKey key = initializeWithSubjectAttribute();
    for (String expiration : List.of("", ",\"exp\":null")) {
      String token = signPayload(key, "\"alice\"", expiration);
      assertThrows(
          UnauthorizedException.class, () -> validator.validateToken(token, serviceAudience));
    }
  }

  @Test
  void testSubjectAttributeRetainsJsonType() throws Exception {
    RSAKey key = initializeWithSubjectAttribute();
    String expiration = ",\"exp\":" + Instant.now().plusSeconds(600).getEpochSecond();
    for (String subject : List.of("\"123\"", "123")) {
      String token = signPayload(key, subject, expiration);
      UserPrincipal principal = (UserPrincipal) validator.validateToken(token, serviceAudience);
      assertEquals("123", principal.getName());
      assertEquals(
          subject.equals("123") ? Optional.empty() : Optional.of("123"),
          principal.userAttribute("sub"));
    }
  }

  @Test
  public void testInitializeSuccess() {
    Map<String, String> properties = new HashMap<>();
    properties.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    properties.put("gravitino.authenticator.oauth.authority", "https://login.microsoftonline.com");
    properties.put("gravitino.authenticator.oauth.principalFields", "sub");
    properties.put("gravitino.authenticator.oauth.allowSkewSecs", "60");

    validator.initialize(createConfig(properties));
    // Should not throw exception
  }

  @Test
  public void testInitializeWithoutJwksUri() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.authority", "https://login.microsoftonline.com");

    assertThrows(IllegalArgumentException.class, () -> validator.initialize(createConfig(config)));
  }

  @Test
  public void testInitializeWithInvalidJwksUri() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", "invalid-url");

    assertThrows(IllegalArgumentException.class, () -> validator.initialize(createConfig(config)));
  }

  @Test
  public void testValidateNullToken() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    validator.initialize(createConfig(config));

    assertThrows(UnauthorizedException.class, () -> validator.validateToken(null, serviceAudience));
  }

  @Test
  public void testValidateEmptyToken() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    validator.initialize(createConfig(config));

    assertThrows(UnauthorizedException.class, () -> validator.validateToken("", serviceAudience));
  }

  @Test
  public void testCustomPrincipalFields() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token with custom principal field
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("default-subject")
            .claim("client_id", "custom-client-123") // This should be used as principal
            .claim("email", "user@example.com")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);

      // Configure the mock to return our test key
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with custom principal field
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put(
          "gravitino.authenticator.oauth.principalFields",
          "client_id"); // Use client_id instead of default 'sub'
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("custom-client-123", result.getName()); // Should be client_id value, not subject
      assertEquals(UserPrincipal.class, result.getClass());
    }
  }

  @Test
  public void testPrincipalFieldFallback() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token without the first configured principal field, but with other
    // configured fields
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("fallback-subject")
            .claim(
                "email", "user@example.com") // This should be used as fallback from configuration
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);

      // Configure the mock to return our test key
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put(
          "gravitino.authenticator.oauth.principalFields",
          "non_existent_field,email"); // Should fall back to email since first field doesn't exist
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));

      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("user@example.com", result.getName()); // Should use email as fallback
      assertEquals(UserPrincipal.class, result.getClass());
    }
  }

  @Test
  public void testValidateTokenWithMockJwks() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("test-user")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);

      // Configure the mock to return our test key
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalFields", "sub");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "60");

      validator.initialize(createConfig(config));

      // Test token validation
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("test-user", result.getName());
    }
  }

  @Test
  public void testValidateTokenWithMultipleAudiences() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalFields", "sub");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "60");

      validator.initialize(createConfig(config));

      // Test 1: Token with multiple audiences including our service - should succeed
      JWTClaimsSet validClaimsSet =
          new JWTClaimsSet.Builder()
              .subject("test-user")
              .audience(Arrays.asList("other-service", "test-service", "another-service"))
              .issuer("https://test-issuer.com")
              .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
              .issueTime(Date.from(Instant.now()))
              .build();

      SignedJWT validToken =
          new SignedJWT(
              new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(),
              validClaimsSet);
      validToken.sign(new RSASSASigner(rsaKey));

      Principal result = validator.validateToken(validToken.serialize(), "test-service");
      assertNotNull(result);
      assertEquals("test-user", result.getName());

      // Test 2: Same token, different service name - should fail
      assertThrows(
          UnauthorizedException.class,
          () -> validator.validateToken(validToken.serialize(), "incorrect-service"));
    }
  }

  @Test
  public void testValidateTokenWithInvalidToken() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    validator.initialize(createConfig(config));

    // Test with malformed JWT
    assertThrows(
        UnauthorizedException.class,
        () -> validator.validateToken("invalid.jwt.token", "test-service"));
  }

  @Test
  public void testValidateTokenWithNullAudience() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    validator.initialize(createConfig(config));

    assertThrows(
        UnauthorizedException.class, () -> validator.validateToken("some.jwt.token", null));
  }

  @Test
  public void testPostInitializationState() {
    Map<String, String> properties = new HashMap<>();
    properties.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    properties.put("gravitino.authenticator.oauth.authority", "https://login.microsoftonline.com");
    properties.put("gravitino.authenticator.oauth.principalFields", "custom_field");
    properties.put("gravitino.authenticator.oauth.allowSkewSecs", "300");

    validator.initialize(createConfig(properties));

    // After initialization, the validator should be ready to validate tokens
    // We can test this by trying to validate a token and checking the error type
    UnauthorizedException exception =
        assertThrows(
            UnauthorizedException.class,
            () -> validator.validateToken("invalid.token", "test-service"));

    // The exception should indicate JWT parsing/validation error, not initialization error
    assertNotNull(exception.getMessage());
    // The message should not contain "not initialized" or similar
    assertTrue(exception.getMessage().toLowerCase().contains("jwt"));
  }

  @Test
  public void testPrincipalMapperWithDefaultPattern() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token with email as subject
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("user@example.com")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with default user mapping pattern
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalMapper", "regex");
      config.put("gravitino.authenticator.oauth.principalMapper.regex.pattern", "(.*)");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("user@example.com", result.getName());
    }
  }

  @Test
  public void testPrincipalMapperExtractEmailLocalPart() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token with email as subject
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("john.doe@example.com")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with pattern to extract email local part
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalMapper", "regex");
      config.put("gravitino.authenticator.oauth.principalMapper.regex.pattern", "([^@]+)@.*");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("john.doe", result.getName());
    }
  }

  @Test
  public void testPrincipalMapperNoMatch() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token with simple username (no @)
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("plainuser")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with pattern that requires @ (won't match)
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalMapper", "regex");
      config.put("gravitino.authenticator.oauth.principalMapper.regex.pattern", "([^@]+)@.*");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertEquals("plainuser", result.getName());
    }
  }

  @Test
  public void testGroupsClaimPresent() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token with groups claim
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("test-subject")
            .claim("groups", Arrays.asList("group1", "group2"))
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);

      // Configure the mock to return our test key
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with groups field configured
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.groupsFields", "groups");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertTrue(result instanceof UserPrincipal);
      UserPrincipal userPrincipal = (UserPrincipal) result;
      assertEquals("test-subject", userPrincipal.getName());
      assertEquals(2, userPrincipal.getGroups().size());
      assertTrue(
          userPrincipal.getGroups().stream().anyMatch(g -> g.getGroupName().equals("group1")));
      assertTrue(
          userPrincipal.getGroups().stream().anyMatch(g -> g.getGroupName().equals("group2")));
    }
  }

  @Test
  public void testGroupsClaimMissing() throws Exception {
    // Generate a test RSA key pair
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create a signed JWT token without groups claim
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("test-subject")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);

    JWSSigner signer = new RSASSASigner(rsaKey);
    signedJWT.sign(signer);

    String tokenString = signedJWT.serialize();

    // Mock the JWKSourceBuilder to return our test key
    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);

      // Configure the mock to return our test key
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      // Initialize validator with groups field configured
      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.groupsFields", "groups");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));
      Principal result = validator.validateToken(tokenString, "test-service");

      assertNotNull(result);
      assertTrue(result instanceof UserPrincipal);
      UserPrincipal userPrincipal = (UserPrincipal) result;
      assertEquals("test-subject", userPrincipal.getName());
      // Expect no groups if claim is missing
      assertTrue(userPrincipal.getGroups().isEmpty());
    }
  }

  @Test
  public void testExtractPrincipalForLogging_nullToken() {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    validator.initialize(createConfig(config));

    assertEquals("unknown", validator.extractPrincipalForLogging(null));
  }

  @Test
  public void testExtractPrincipalForLogging_withSubClaim() throws Exception {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    config.put("gravitino.authenticator.oauth.principalFields", "sub");
    validator.initialize(createConfig(config));

    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();
    JWTClaimsSet claims =
        new JWTClaimsSet.Builder()
            .subject("alice")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .build();
    SignedJWT jwt =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claims);
    jwt.sign(new RSASSASigner(rsaKey));

    assertEquals("alice", validator.extractPrincipalForLogging(jwt));
  }

  @Test
  public void testExtractPrincipalForLogging_missingPrincipalField() throws Exception {
    Map<String, String> config = new HashMap<>();
    config.put("gravitino.authenticator.oauth.jwksUri", validJwksUri);
    config.put("gravitino.authenticator.oauth.principalFields", "preferred_username");
    validator.initialize(createConfig(config));

    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();
    JWTClaimsSet claims =
        new JWTClaimsSet.Builder()
            .subject("alice") // only sub, no preferred_username
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .build();
    SignedJWT jwt =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claims);
    jwt.sign(new RSASSASigner(rsaKey));

    assertEquals("unknown", validator.extractPrincipalForLogging(jwt));
  }

  @Test
  public void testValidateExpiredTokenThrowsTokenExpiredException() throws Exception {
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    // Create an expired JWT token
    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("test-user")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().minusSeconds(3600)))
            .issueTime(Date.from(Instant.now().minusSeconds(7200)))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);
    signedJWT.sign(new RSASSASigner(rsaKey));

    String tokenString = signedJWT.serialize();

    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalFields", "sub");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "0");

      validator.initialize(createConfig(config));

      TokenExpiredException exception =
          assertThrows(
              TokenExpiredException.class,
              () -> validator.validateToken(tokenString, "test-service"));
      assertTrue(exception.getMessage().contains("expired"));
    }
  }

  @Test
  public void testValidateTokenPreservesUnauthorizedExceptionFromPrincipalMapper()
      throws Exception {
    RSAKey rsaKey =
        new RSAKeyGenerator(2048).keyID("test-key-id").algorithm(JWSAlgorithm.RS256).generate();

    JWTClaimsSet claimsSet =
        new JWTClaimsSet.Builder()
            .subject("disabled-user")
            .audience("test-service")
            .issuer("https://test-issuer.com")
            .expirationTime(Date.from(Instant.now().plusSeconds(3600)))
            .issueTime(Date.from(Instant.now()))
            .build();

    SignedJWT signedJWT =
        new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test-key-id").build(), claimsSet);
    signedJWT.sign(new RSASSASigner(rsaKey));
    String tokenString = signedJWT.serialize();

    try (MockedStatic<JWKSourceBuilder> mockedBuilder = mockStatic(JWKSourceBuilder.class)) {
      @SuppressWarnings("unchecked")
      JWKSource<SecurityContext> mockJwkSource = mock(JWKSource.class);
      @SuppressWarnings("unchecked")
      JWKSourceBuilder<SecurityContext> mockBuilder = mock(JWKSourceBuilder.class);

      mockedBuilder.when(() -> JWKSourceBuilder.create(any(URL.class))).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenReturn(mockJwkSource);
      when(mockJwkSource.get(any(), any())).thenReturn(Arrays.asList(rsaKey));

      Map<String, String> config = new HashMap<>();
      config.put(
          "gravitino.authenticator.oauth.jwksUri", "https://test-jwks.com/.well-known/jwks.json");
      config.put("gravitino.authenticator.oauth.authority", "https://test-issuer.com");
      config.put("gravitino.authenticator.oauth.principalMapper", "regex");
      config.put("gravitino.authenticator.oauth.principalMapper.regex.pattern", "(.*)");
      config.put("gravitino.authenticator.oauth.allowSkewSecs", "120");

      validator.initialize(createConfig(config));

      PrincipalMapper rejectingMapper = mock(PrincipalMapper.class);
      when(rejectingMapper.map(any())).thenThrow(new UnauthorizedException("Invalid access token"));
      FieldUtils.writeField(validator, "principalMapper", rejectingMapper, true);

      UnauthorizedException exception =
          assertThrows(
              UnauthorizedException.class,
              () -> validator.validateToken(tokenString, "test-service"));
      assertEquals("Invalid access token", exception.getMessage());
    }
  }

  private RSAKey initializeWithSubjectAttribute() throws Exception {
    validator.initialize(
        createConfig(
            Map.of(
                "gravitino.authenticator.oauth.jwksUri", validJwksUri,
                "gravitino.authenticator.oauth.authority", "https://issuer.test",
                "gravitino.authenticator.oauth.userAttributes", "sub")));
    RSAKey key = new RSAKeyGenerator(2048).generate();
    JWKSource<SecurityContext> source = (selector, context) -> List.of(key.toPublicJWK());
    FieldUtils.writeField(validator, "jwkSource", source, true);
    return key;
  }

  private String signPayload(RSAKey key, String subject, String expiration) throws Exception {
    // Keep JSON null and numeric claims intact instead of normalizing them via JWTClaimsSet.
    String json =
        "{\"iss\":\"https://issuer.test\",\"aud\":\""
            + serviceAudience
            + "\",\"sub\":"
            + subject
            + expiration
            + "}";
    JWSObject jwt = new JWSObject(new JWSHeader(JWSAlgorithm.RS256), new Payload(json));
    jwt.sign(new RSASSASigner(key));
    return jwt.serialize();
  }

  private static String sign(RSAKey key, JWTClaimsSet claims) throws Exception {
    SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.RS256), claims);
    jwt.sign(new RSASSASigner(key));
    return jwt.serialize();
  }
}
