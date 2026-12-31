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
package org.apache.gravitino.maintenance.policy;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.credential.CredentialConstants;
import org.apache.gravitino.storage.AzureProperties;
import org.apache.gravitino.storage.S3Properties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicyOptionMaskUtils {

  @Test
  void testDeclaredNonHiddenCatalogAndClientKeysStayPlaintext() {
    Map<String, String> masked =
        PolicyOptionMaskUtils.maskOptionMap(
            ImmutableMap.<String, String>builder()
                .put(S3Properties.GRAVITINO_S3_PATH_STYLE_ACCESS, "true")
                .put(IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS, "true")
                .put(IcebergConstants.DATA_ACCESS, "vended-credentials")
                .put(IcebergConstants.ICEBERG_ACCESS_DELEGATION, "vended-credentials")
                .put("header.x-iceberg-access-delegation", "vended-credentials")
                .put(CredentialConstants.CREDENTIAL_PROVIDERS, "s3-token")
                .put(CredentialConstants.S3_TOKEN_EXPIRE_IN_SECS, "3600")
                .put(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME, "acct")
                .put(IcebergConstants.ICEBERG_ADLS_STORAGE_ACCOUNT_NAME, "acct")
                .put(IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE, "local")
                .put(IcebergConstants.ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false")
                .put("spark.executor.memory", "1g")
                .build());

    Assertions.assertEquals("true", masked.get(S3Properties.GRAVITINO_S3_PATH_STYLE_ACCESS));
    Assertions.assertEquals("true", masked.get(IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS));
    Assertions.assertEquals("vended-credentials", masked.get(IcebergConstants.DATA_ACCESS));
    Assertions.assertEquals(
        "vended-credentials", masked.get(IcebergConstants.ICEBERG_ACCESS_DELEGATION));
    Assertions.assertEquals("vended-credentials", masked.get("header.x-iceberg-access-delegation"));
    Assertions.assertEquals("s3-token", masked.get(CredentialConstants.CREDENTIAL_PROVIDERS));
    Assertions.assertEquals("3600", masked.get(CredentialConstants.S3_TOKEN_EXPIRE_IN_SECS));
    Assertions.assertEquals(
        "acct", masked.get(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME));
    Assertions.assertEquals("acct", masked.get(IcebergConstants.ICEBERG_ADLS_STORAGE_ACCOUNT_NAME));
    Assertions.assertEquals(
        "local", masked.get(IcebergConstants.REST_BACKEND_STORAGE_CREDENTIAL_SOURCE));
    Assertions.assertEquals(
        "false", masked.get(IcebergConstants.ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED));
    Assertions.assertEquals("1g", masked.get("spark.executor.memory"));
  }

  @Test
  void testDeclaredHiddenAndUndeclaredSensitiveKeysAreMasked() {
    Map<String, String> masked =
        PolicyOptionMaskUtils.maskOptionMap(
            ImmutableMap.<String, String>builder()
                .put(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY, "catalog-secret")
                .put(IcebergConstants.ICEBERG_S3_SECRET_ACCESS_KEY, "client-secret")
                .put(IcebergConstants.ICEBERG_S3_TOKEN, "session")
                .put(IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_TOKEN, "irc-token")
                .put(IcebergConstants.ICEBERG_REST_CREDENTIAL, "id:secret")
                .put(IcebergConstants.GRAVITINO_JDBC_PASSWORD, "jdbc-secret")
                .put(IcebergConstants.ICEBERG_JDBC_PASSWORD, "jdbc-secret")
                .put("custom.db.password", "pw")
                .build());

    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        masked.get(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        masked.get(IcebergConstants.ICEBERG_S3_SECRET_ACCESS_KEY));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get(IcebergConstants.ICEBERG_S3_TOKEN));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        masked.get(IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_TOKEN));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get(IcebergConstants.ICEBERG_REST_CREDENTIAL));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get(IcebergConstants.GRAVITINO_JDBC_PASSWORD));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE, masked.get(IcebergConstants.ICEBERG_JDBC_PASSWORD));
    Assertions.assertEquals(HiddenPropertyMaskUtils.MASKED_VALUE, masked.get("custom.db.password"));
  }

  @Test
  void testSparkCatalogPrefixedKeysUseDeclaredMetadata() {
    Map<String, String> masked =
        PolicyOptionMaskUtils.maskOptionMap(
            ImmutableMap.of(
                "spark.sql.catalog.iceberg.header.X-Iceberg-Access-Delegation",
                "vended-credentials",
                "spark.sql.catalog.iceberg.s3.path-style-access",
                "true",
                "spark.sql.catalog.iceberg.s3.secret-access-key",
                "client-secret"));

    Assertions.assertEquals(
        "vended-credentials",
        masked.get("spark.sql.catalog.iceberg.header.X-Iceberg-Access-Delegation"));
    Assertions.assertEquals("true", masked.get("spark.sql.catalog.iceberg.s3.path-style-access"));
    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        masked.get("spark.sql.catalog.iceberg.s3.secret-access-key"));
  }

  @Test
  void testSecretUrnIsMaskedEvenForNonHiddenKey() {
    Map<String, String> masked =
        PolicyOptionMaskUtils.maskOptionMap(
            ImmutableMap.of(
                IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS,
                "urn:gravitino-secret:memory:s3.path-style-access"));

    Assertions.assertEquals(
        HiddenPropertyMaskUtils.MASKED_VALUE,
        masked.get(IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS));
  }
}
