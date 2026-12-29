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
package org.apache.gravitino.connector;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.secret.SecretPropertyUtils;
import org.apache.gravitino.utils.ClassLoaderKey;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestHiddenPropertyMaskUtils {

  @AfterEach
  void resetAdditionalMatcher() {
    SecretPropertyUtils.configureSensitiveKeyKeywords(new Config(false) {});
  }

  @Test
  void testLegacyJdbcUrlIsMaskedEvenWhenDeclaredPublic() {
    PropertiesMetadata metadata = Mockito.mock(PropertiesMetadata.class);
    Mockito.when(metadata.containsProperty("jdbc-url")).thenReturn(true);
    for (String url :
        new String[] {
          "jdbc:postgresql://host/db?password=hidden",
          "jdbc:mysql://user:pass%2Fword@host/db",
          "jdbc:mysql://user:pass%3Fword@host/db",
          "jdbc:mysql://user:pass%23word@host/db",
          "jdbc:mysql:loadbalance://user:pass%252Fword@host1,host2/db"
        }) {
      MaskAndOmitKeys keys =
          HiddenPropertyMaskUtils.classifyHiddenProperties(Map.of("jdbc-url", url), metadata);
      Assertions.assertTrue(keys.keysToMask().contains("jdbc-url"), url);
    }

    ClassLoaderKey key =
        new ClassLoaderKey(
            "jdbc-postgresql", Map.of("jdbc-url", "jdbc:postgresql://host/db?password=hidden"));
    Assertions.assertFalse(key.toString().contains("password=hidden"));
    Assertions.assertEquals(
        key,
        new ClassLoaderKey(
            "jdbc-postgresql", Map.of("jdbc-url", "jdbc:postgresql://host/db?password=hidden")));
  }

  @Test
  void testMaskHiddenPropertiesByName() {
    Map<String, String> properties =
        ImmutableMap.of("visible", "v", "jdbc-password", "secret", "jdbc-user", "admin");
    Map<String, String> masked =
        HiddenPropertyMaskUtils.maskHiddenProperties(
            properties, ImmutableSet.of("jdbc-password", "jdbc-user"));

    Assertions.assertEquals("v", masked.get("visible"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("jdbc-password"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("jdbc-user"));
  }

  @Test
  void testMaskHiddenPropertiesSkipsNullEntries() {
    Map<String, String> properties = new java.util.HashMap<>();
    properties.put("visible", "v");
    properties.put("hidden", "secret");
    properties.put("nullValue", null);

    Map<String, String> masked =
        HiddenPropertyMaskUtils.maskHiddenProperties(properties, ImmutableSet.of("hidden"));

    Assertions.assertEquals(2, masked.size());
    Assertions.assertEquals("v", masked.get("visible"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("hidden"));
    Assertions.assertFalse(masked.containsKey("nullValue"));
  }

  @Test
  void testValidateNoMaskedPlaceholdersRejectsMaskedValue() {
    Map<String, String> properties =
        ImmutableMap.of("jdbc-password", HiddenPropertyMaskUtils.MASKED_VALUE, "comment", "new");
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(properties));
    Assertions.assertTrue(exception.getMessage().contains("jdbc-password"));
    Assertions.assertTrue(exception.getMessage().contains(HiddenPropertyMaskUtils.MASKED_VALUE));
  }

  @Test
  void testValidateNoMaskedPlaceholdersAllowsNormalValues() {
    HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(
        ImmutableMap.of("jdbc-password", "secret", "comment", "new"));
  }

  @Test
  void testMaskHiddenPropertiesReturnsMutableEmptyMap() {
    Map<String, String> masked =
        HiddenPropertyMaskUtils.maskHiddenProperties(Map.of(), ImmutableSet.of());
    masked.put("in-use", "true");
    Assertions.assertEquals("true", masked.get("in-use"));
  }

  @Test
  void testMaskHiddenPropertiesOmitsReservedHiddenKeys() {
    PropertiesMetadata metadata =
        new PropertiesMetadata() {
          @Override
          public Map<String, PropertyEntry<?>> propertyEntries() {
            return ImmutableMap.of(
                "numFiles",
                PropertyEntry.stringReservedPropertyEntry("numFiles", "number of files", false),
                "jdbc-password",
                PropertyEntry.stringOptionalPropertyEntry(
                    "jdbc-password", "password", false, null, true),
                "gravitino.identifier",
                PropertyEntry.stringReservedPropertyEntry(
                    "gravitino.identifier", "system id", true));
          }
        };

    Map<String, String> properties =
        ImmutableMap.of(
            "numFiles",
            "10",
            "jdbc-password",
            "secret",
            "gravitino.identifier",
            "uid-1",
            "visible",
            "v");
    Map<String, String> masked = HiddenPropertyMaskUtils.maskHiddenProperties(properties, metadata);

    // reserved + not hidden → keep real value
    Assertions.assertEquals("10", masked.get("numFiles"));
    // hidden credential → ******
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("jdbc-password"));
    // reserved + hidden → omitted (not editable; mask would be useless)
    Assertions.assertFalse(masked.containsKey("gravitino.identifier"));
    Assertions.assertEquals("v", masked.get("visible"));
  }

  @Test
  void testMaskHiddenPropertiesMasksSensitiveNamedUndeclaredKeys() {
    PropertiesMetadata metadata =
        new PropertiesMetadata() {
          @Override
          public Map<String, PropertyEntry<?>> propertyEntries() {
            return ImmutableMap.of(
                "aws-region",
                PropertyEntry.stringOptionalPropertyEntry(
                    "aws-region", "region", false, null, false),
                "azure-storage-account-name",
                PropertyEntry.stringOptionalPropertyEntry(
                    "azure-storage-account-name", "account", false, null, false),
                "credential-providers",
                PropertyEntry.stringOptionalPropertyEntry(
                    "credential-providers", "providers", false, null, false));
          }
        };

    Map<String, String> properties =
        ImmutableMap.of(
            "aws-region",
            "us-east-2",
            "warehouse",
            "s3://bucket/prefix",
            "s3-access-key-id",
            "AKIA...",
            "s3-secret-access-key",
            "super-secret",
            "custom-token",
            "tok",
            "azure-storage-account-key",
            "abs-key",
            "azure-storage-account-name",
            "abs-account",
            "credential-providers",
            "s3-token");
    Map<String, String> masked = HiddenPropertyMaskUtils.maskHiddenProperties(properties, metadata);

    Assertions.assertEquals("us-east-2", masked.get("aws-region"));
    Assertions.assertEquals("s3://bucket/prefix", masked.get("warehouse"));
    Assertions.assertEquals("abs-account", masked.get("azure-storage-account-name"));
    Assertions.assertEquals("s3-token", masked.get("credential-providers"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("s3-access-key-id"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("s3-secret-access-key"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("custom-token"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("azure-storage-account-key"));
  }

  @Test
  void testMaskHiddenPropertiesMasksAdditionalSensitiveKey() {
    Config config = new Config(false) {};
    config.set(Configs.SENSITIVE_KEY_KEYWORDS, List.of("passwrod"));
    SecretPropertyUtils.configureSensitiveKeyKeywords(config);
    PropertiesMetadata metadata =
        new PropertiesMetadata() {
          @Override
          public Map<String, PropertyEntry<?>> propertyEntries() {
            return ImmutableMap.of(
                "jdbc-user",
                PropertyEntry.stringOptionalPropertyEntry("jdbc-user", "user", false, null, false));
          }
        };

    Map<String, String> properties =
        ImmutableMap.of("jdbc-user", "root", "jdbc-passwrod", "typo-secret");
    Map<String, String> masked = HiddenPropertyMaskUtils.maskHiddenProperties(properties, metadata);

    Assertions.assertEquals("root", masked.get("jdbc-user"));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("jdbc-passwrod"));
  }

  @Test
  void testMaskSensitiveJsonValueRequiresSingleJsonObject() {
    // Non-objects / invalid bags become ****** (credential JSON must be one map).
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("verbose"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, HiddenPropertyMaskUtils.maskSensitiveJsonValue("5"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("true"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("[{\"password\":\"x\"}]"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("{not-json,\"password\":\"x\"}"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("{} {\"password\":\"secret\"}"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue("true {\"password\":\"secret\"}"));
    // Duplicate fields: Jackson would keep only the last value; reject so the dropped secret
    // cannot remain in the original argument when the walk sees a no-op last field.
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        HiddenPropertyMaskUtils.maskSensitiveJsonValue(
            "{\"config\":{\"password\":\"example\"},\"config\":{}}"));
  }

  @Test
  void testMaskSensitiveJsonValuePreservesNumericLiteralWhenMaskingSibling() throws Exception {
    String masked =
        HiddenPropertyMaskUtils.maskSensitiveJsonValue(
            "{\"count\":1e2,\"password\":\"pw\",\"flag\":true}");
    Assertions.assertFalse(masked.contains("\"pw\""));
    Assertions.assertTrue(masked.contains(HiddenPropertyMaskUtils.MASKED_VALUE));
    Assertions.assertTrue(masked.contains("true"));
    // JsonNode + USE_BIG_DECIMAL_FOR_FLOATS preserves the numeric value (not a leaked secret).
    JsonNode root = JsonUtils.anyFieldMapper().readTree(masked);
    Assertions.assertEquals(0, root.get("count").decimalValue().compareTo(new BigDecimal("100")));
  }

  @Test
  void testMaskSensitiveJsonValueMasksSensitiveKeys() {
    String masked =
        HiddenPropertyMaskUtils.maskSensitiveJsonValue(
            "{\"gravitino_uri\":\"http://localhost\",\"password\":\"pw\",\"oauth_token\":\"tok\"}");
    Assertions.assertTrue(masked.contains("http://localhost"));
    Assertions.assertFalse(masked.contains("\"pw\""));
    Assertions.assertFalse(masked.contains("\"tok\""));
    Assertions.assertTrue(masked.contains(HiddenPropertyMaskUtils.MASKED_VALUE));
  }

  @Test
  void testMaskSensitiveJsonValueLeavesBlankUnchanged() {
    Assertions.assertEquals("", HiddenPropertyMaskUtils.maskSensitiveJsonValue(""));
    Assertions.assertEquals("   ", HiddenPropertyMaskUtils.maskSensitiveJsonValue("   "));
    Assertions.assertNull(HiddenPropertyMaskUtils.maskSensitiveJsonValue(null));
  }

  @Test
  void testExactPublicPropertyTakesPrecedenceOverStoragePrefix() {
    String key = "lance.storage.account_region";
    PropertiesMetadata metadata =
        () ->
            Map.of(
                "lance.storage.",
                PropertyEntry.stringOptionalPropertyPrefixEntry(
                    "lance.storage.", "Storage options", false, null, false, false),
                key,
                PropertyEntry.stringOptionalPropertyEntry(
                    key, "Public region", false, null, false));
    Map<String, String> raw = Map.of(key, "west");
    Assertions.assertEquals(raw, HiddenPropertyMaskUtils.maskHiddenProperties(raw, metadata));
    Assertions.assertFalse(SecretPropertyUtils.shouldRecoverSensitiveNamedSecret(key, metadata));
  }

  @Test
  void testPrefixDeclaredPropertyMasksSensitiveNamesOnly() {
    PropertiesMetadata metadata =
        () ->
            Map.of(
                "lance.storage.",
                PropertyEntry.stringOptionalPropertyPrefixEntry(
                    "lance.storage.", "Lance storage options", false, null, false, false),
                "location-",
                PropertyEntry.stringOptionalPropertyPrefixEntry(
                    "location-", "Named fileset locations", false, null, false, false),
                "credential-providers",
                PropertyEntry.stringOptionalPropertyEntry(
                    "credential-providers", "Credential providers", false, null, false));
    Map<String, String> props =
        Map.of(
            "lance.storage.aws_secret_access_key", "secret-val",
            "lance.storage.aws_access_key_id", "ak-val",
            "lance.storage.region", "us-east-1",
            "location-accounting", "s3://bucket/accounting",
            "credential-providers", "s3-token");

    Map<String, String> masked = HiddenPropertyMaskUtils.maskHiddenProperties(props, metadata);
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("lance.storage.aws_secret_access_key"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("lance.storage.aws_access_key_id"));
    Assertions.assertEquals("us-east-1", masked.get("lance.storage.region"));
    Assertions.assertEquals("s3-token", masked.get("credential-providers"));
    Assertions.assertEquals("s3://bucket/accounting", masked.get("location-accounting"));
  }
}
