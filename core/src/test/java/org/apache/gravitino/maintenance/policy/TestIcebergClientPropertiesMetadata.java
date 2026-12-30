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

import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergConstants;
import org.apache.gravitino.storage.S3Properties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestIcebergClientPropertiesMetadata {

  @Test
  void testMappedCatalogKeysInheritHiddenFlags() {
    IcebergClientPropertiesMetadata metadata = IcebergClientPropertiesMetadata.INSTANCE;
    IcebergCatalogOptionPropertiesMetadata catalogMetadata =
        IcebergCatalogOptionPropertiesMetadata.INSTANCE;

    Assertions.assertEquals(
        catalogMetadata.isHiddenProperty(S3Properties.GRAVITINO_S3_PATH_STYLE_ACCESS),
        metadata.isHiddenProperty(IcebergConstants.ICEBERG_S3_PATH_STYLE_ACCESS));
    Assertions.assertEquals(
        catalogMetadata.isHiddenProperty(IcebergConstants.DATA_ACCESS),
        metadata.isHiddenProperty(IcebergConstants.ICEBERG_ACCESS_DELEGATION));
    Assertions.assertEquals(
        catalogMetadata.isHiddenProperty(S3Properties.GRAVITINO_S3_SECRET_ACCESS_KEY),
        metadata.isHiddenProperty(IcebergConstants.ICEBERG_S3_SECRET_ACCESS_KEY));
    Assertions.assertTrue(metadata.containsProperty(IcebergConstants.ICEBERG_ACCESS_DELEGATION));
    Assertions.assertFalse(metadata.isHiddenProperty(IcebergConstants.ICEBERG_ACCESS_DELEGATION));
  }

  @Test
  void testClientOnlySecretAndNonSecretKeys() {
    IcebergClientPropertiesMetadata metadata = IcebergClientPropertiesMetadata.INSTANCE;

    Assertions.assertTrue(metadata.isHiddenProperty(IcebergConstants.ICEBERG_S3_TOKEN));
    Assertions.assertTrue(
        metadata.isHiddenProperty(IcebergConstants.ICEBERG_REST_AUTH_OAUTH2_TOKEN));
    Assertions.assertTrue(metadata.isHiddenProperty(IcebergConstants.ICEBERG_REST_CREDENTIAL));
    Assertions.assertFalse(
        metadata.isHiddenProperty(IcebergConstants.ICEBERG_GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED));
    Assertions.assertFalse(metadata.isHiddenProperty("adls.sas-token-expires-at-ms.account1"));
    Assertions.assertFalse(metadata.containsProperty("header.Authorization"));
  }
}
