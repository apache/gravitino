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
package org.apache.gravitino.catalog.lakehouse.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.gravitino.storage.AzureProperties;
import org.apache.gravitino.storage.COSProperties;
import org.apache.gravitino.storage.GCSProperties;
import org.apache.gravitino.storage.OSSProperties;
import org.apache.gravitino.storage.S3Properties;
import org.junit.jupiter.api.Test;

public class TestPaimonCatalogPropertiesMetadata {

  private final PaimonCatalogPropertiesMetadata metadata = new PaimonCatalogPropertiesMetadata();

  @Test
  void testSensitivePropertiesAreHidden() {
    assertTrue(metadata.isHiddenProperty(PaimonCatalogPropertiesMetadata.GRAVITINO_JDBC_PASSWORD));
    assertTrue(metadata.isHiddenProperty(S3Properties.GRAVITINO_S3_ACCESS_KEY_ID));
    assertTrue(metadata.isHiddenProperty(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY));
    assertTrue(metadata.isHiddenProperty(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_ID));
    assertTrue(metadata.isHiddenProperty(OSSProperties.GRAVITINO_OSS_ACCESS_KEY_SECRET));
    assertTrue(metadata.isHiddenProperty(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_KEY));
    assertTrue(metadata.isHiddenProperty(COSProperties.GRAVITINO_COS_ACCESS_KEY_ID));
    assertTrue(metadata.isHiddenProperty(COSProperties.GRAVITINO_COS_ACCESS_KEY_SECRET));
    // REST bearer token and DLF credential keys (including access-key-id) are hidden.
    assertTrue(metadata.isHiddenProperty(PaimonConstants.TOKEN));
    assertTrue(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_ID));
    assertTrue(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_DLF_ACCESS_KEY_SECRET));
    assertTrue(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_DLF_SECURITY_TOKEN));
  }

  @Test
  void testNonSensitivePropertiesAreNotHidden() {
    assertFalse(metadata.isHiddenProperty(PaimonCatalogPropertiesMetadata.WAREHOUSE));
    assertFalse(metadata.isHiddenProperty(PaimonCatalogPropertiesMetadata.URI));
    // jdbc-user identifies the account rather than a secret — align with JDBC catalogs.
    assertFalse(metadata.isHiddenProperty(PaimonCatalogPropertiesMetadata.GRAVITINO_JDBC_USER));
    assertFalse(metadata.isHiddenProperty(AzureProperties.GRAVITINO_AZURE_STORAGE_ACCOUNT_NAME));
    assertFalse(metadata.isHiddenProperty(GCSProperties.GRAVITINO_GCS_SERVICE_ACCOUNT_FILE));
    // DLF token metadata (provider type, path, loader) is not a credential — stays visible.
    assertFalse(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_TOKEN_PROVIDER));
    assertFalse(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_DLF_TOKEN_PATH));
    assertFalse(metadata.isHiddenProperty(PaimonConstants.GRAVITINO_DLF_TOKEN_LOADER));
    assertTrue(metadata.containsProperty(PaimonConstants.CATALOG_BACKEND_NAME));
    assertFalse(metadata.isHiddenProperty(PaimonConstants.CATALOG_BACKEND_NAME));
  }

  @Test
  void testCatalogBackendNameMapsToPaimonCatalogKey() {
    Map<String, String> input =
        Map.of(
            PaimonConstants.CATALOG_BACKEND, "jdbc",
            PaimonConstants.WAREHOUSE, "s3://bucket/wh",
            PaimonConstants.CATALOG_BACKEND_NAME, "custom_paimon_backend");

    Map<String, String> transformed = metadata.transformProperties(input);
    assertEquals("custom_paimon_backend", transformed.get(PaimonConstants.PAIMON_CATALOG_KEY));

    Map<String, String> commonProps = PaimonPropertiesUtils.toPaimonCatalogProperties(input);
    assertEquals("custom_paimon_backend", commonProps.get(PaimonConstants.PAIMON_CATALOG_KEY));

    Map<String, String> withBypassOverride =
        Map.of(
            PaimonConstants.CATALOG_BACKEND,
            "jdbc",
            PaimonConstants.WAREHOUSE,
            "s3://bucket/wh",
            PaimonConstants.CATALOG_BACKEND_NAME,
            "custom_paimon_backend",
            "gravitino.bypass." + PaimonConstants.PAIMON_CATALOG_KEY,
            "jdbc");
    assertEquals(
        "jdbc",
        PaimonCatalogOperations.toPaimonConfig(withBypassOverride, metadata)
            .getAllConfig()
            .get(PaimonConstants.PAIMON_CATALOG_KEY));
    assertEquals(
        "jdbc",
        PaimonPropertiesUtils.toPaimonCatalogProperties(withBypassOverride)
            .get(PaimonConstants.PAIMON_CATALOG_KEY));
  }
}
