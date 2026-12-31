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
package org.apache.gravitino.catalog.glue;

import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_ACCESS_KEY_ID;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_GLUE_API_CALL_ATTEMPT_TIMEOUT_MS;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_GLUE_API_CALL_TIMEOUT_MS;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_GLUE_CATALOG_ID;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_GLUE_ENDPOINT;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_GLUE_MAX_ATTEMPTS;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_REGION;
import static org.apache.gravitino.catalog.glue.GlueConstants.AWS_SECRET_ACCESS_KEY;
import static org.apache.gravitino.catalog.glue.GlueConstants.DEFAULT_TABLE_FORMAT;
import static org.apache.gravitino.catalog.glue.GlueConstants.DEFAULT_TABLE_FORMAT_FILTER;
import static org.apache.gravitino.catalog.glue.GlueConstants.DEFAULT_TABLE_FORMAT_VALUE;
import static org.apache.gravitino.catalog.glue.GlueConstants.TABLE_FORMAT_FILTER;
import static org.apache.gravitino.catalog.glue.GlueConstants.WAREHOUSE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.catalog.PropertiesMetadataHelpers;
import org.apache.gravitino.cloud.storage.AWSPropertiesMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestGlueCatalogPropertiesMetadata {

  private GlueCatalogPropertiesMetadata metadata;

  @BeforeEach
  void setUp() {
    metadata = new GlueCatalogPropertiesMetadata();
  }

  @Test
  void testAwsRegionIsRequired() {
    assertTrue(metadata.isRequiredProperty(AWS_REGION));
  }

  @Test
  void testWarehouseIsRequired() {
    assertTrue(metadata.isRequiredProperty(WAREHOUSE));
  }

  @Test
  void testAwsGlueCatalogIdIsOptional() {
    assertFalse(metadata.isRequiredProperty(AWS_GLUE_CATALOG_ID));
  }

  @Test
  void testAwsRegionIsImmutable() {
    assertTrue(metadata.isImmutableProperty(AWS_REGION));
  }

  @Test
  void testAwsGlueCatalogIdIsImmutable() {
    assertTrue(metadata.isImmutableProperty(AWS_GLUE_CATALOG_ID));
  }

  @Test
  void testCredentialsAreOptionalAndHidden() {
    assertFalse(metadata.isRequiredProperty(AWS_ACCESS_KEY_ID));
    assertFalse(metadata.isRequiredProperty(AWS_SECRET_ACCESS_KEY));
    // Both halves of the static pair are hidden, same as s3-access-key-id / s3-secret-access-key.
    assertTrue(metadata.isHiddenProperty(AWS_ACCESS_KEY_ID));
    assertTrue(metadata.isHiddenProperty(AWS_SECRET_ACCESS_KEY));
    // Same PropertyEntry instances as the shared definition, not a Glue-local copy.
    assertSame(
        AWSPropertiesMetadata.AWS_ACCESS_KEY_ID, metadata.propertyEntries().get(AWS_ACCESS_KEY_ID));
    assertSame(
        AWSPropertiesMetadata.AWS_SECRET_ACCESS_KEY,
        metadata.propertyEntries().get(AWS_SECRET_ACCESS_KEY));
  }

  @Test
  void testEndpointIsOptionalAndNotHidden() {
    assertFalse(metadata.isRequiredProperty(AWS_GLUE_ENDPOINT));
    assertFalse(metadata.isHiddenProperty(AWS_GLUE_ENDPOINT));
  }

  @Test
  void testDefaultTableFormatDefaultValue() {
    assertEquals(
        DEFAULT_TABLE_FORMAT_VALUE,
        metadata.getDefaultValue(DEFAULT_TABLE_FORMAT),
        "Default table format should be 'hive'");
  }

  @Test
  void testTableFormatFilterDefaultValue() {
    assertEquals(
        DEFAULT_TABLE_FORMAT_FILTER,
        metadata.getDefaultValue(TABLE_FORMAT_FILTER),
        "Default table format filter should be 'all'");
  }

  @Test
  void testRegionMustBeKnownLowerCaseRegion() {
    decode(AWS_REGION, "us-east-2");
    assertInvalid(AWS_REGION, "us-east-9");
    assertInvalid(AWS_REGION, "US-EAST-2");
    assertInvalid(AWS_REGION, "us-east-2 ");
    assertInvalid(AWS_REGION, "");
  }

  @Test
  void testCatalogIdMustBeTwelveDigits() {
    decode(AWS_GLUE_CATALOG_ID, "123456789012");
    assertInvalid(AWS_GLUE_CATALOG_ID, "12345678901");
    assertInvalid(AWS_GLUE_CATALOG_ID, "notanumber");
  }

  @Test
  void testEndpointMustBeHttpUrl() {
    decode(AWS_GLUE_ENDPOINT, "http://localhost:4566");
    decode(AWS_GLUE_ENDPOINT, "https://glue.us-east-2.amazonaws.com");
    decode(AWS_GLUE_ENDPOINT, "http://moto_server:5000");
    assertInvalid(AWS_GLUE_ENDPOINT, "http://:4566");
    assertInvalid(AWS_GLUE_ENDPOINT, "http://user@");
    assertInvalid(AWS_GLUE_ENDPOINT, "not a url");
    assertInvalid(AWS_GLUE_ENDPOINT, "ht!tp://bad");
    assertInvalid(AWS_GLUE_ENDPOINT, "glue.us-east-2.amazonaws.com");
  }

  @Test
  void testS3WarehouseIsAcceptedOnCreateAndAlter() {
    for (String warehouse :
        List.of(
            "s3://bucket/warehouse",
            "s3a://bucket",
            "s3n://bucket/prefix",
            "s3://legacy_bucket/warehouse")) {
      PropertiesMetadataHelpers.validatePropertyForCreate(
          metadata, Map.of(AWS_REGION, "us-east-1", WAREHOUSE, warehouse));
      PropertiesMetadataHelpers.validatePropertyForAlter(
          metadata, Map.of(WAREHOUSE, warehouse), Collections.emptyMap());
    }
  }

  @Test
  void testInvalidWarehouseIsRejectedOnCreateAndAlter() {
    for (String warehouse :
        List.of(
            "file:///tmp/warehouse",
            "hdfs://nn:8020/warehouse",
            "/tmp/warehouse",
            "s3:///warehouse",
            "s3://:443/warehouse",
            "s3a://user@/warehouse",
            "s3n://%20/warehouse",
            "s3://",
            "")) {
      IllegalArgumentException createError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  PropertiesMetadataHelpers.validatePropertyForCreate(
                      metadata, Map.of(AWS_REGION, "us-east-1", WAREHOUSE, warehouse)));
      assertTrue(createError.getMessage().contains("'warehouse'"), createError.getMessage());
      IllegalArgumentException alterError =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  PropertiesMetadataHelpers.validatePropertyForAlter(
                      metadata, Map.of(WAREHOUSE, warehouse), Collections.emptyMap()));
      assertTrue(alterError.getMessage().contains("'warehouse'"), alterError.getMessage());
    }
  }

  @Test
  void testTableFormatValuesMustBeDocumented() {
    decode(DEFAULT_TABLE_FORMAT, "ICEBERG");
    decode(DEFAULT_TABLE_FORMAT, "hive");
    assertInvalid(DEFAULT_TABLE_FORMAT, "paimon");
    assertInvalid(DEFAULT_TABLE_FORMAT, "");

    decode(TABLE_FORMAT_FILTER, "iceberg, hive");
    decode(TABLE_FORMAT_FILTER, "all");
    assertInvalid(TABLE_FORMAT_FILTER, "icebrg");
    assertInvalid(TABLE_FORMAT_FILTER, "iceberg,");
    assertInvalid(TABLE_FORMAT_FILTER, "");
  }

  @Test
  void testTimeoutAndRetryValuesMustBePositive() {
    assertEquals(5000L, decode(AWS_GLUE_API_CALL_TIMEOUT_MS, "5000"));
    assertEquals(3, decode(AWS_GLUE_MAX_ATTEMPTS, "3"));
    assertInvalid(AWS_GLUE_API_CALL_TIMEOUT_MS, "0");
    assertInvalid(AWS_GLUE_API_CALL_ATTEMPT_TIMEOUT_MS, "-1");
    assertInvalid(AWS_GLUE_MAX_ATTEMPTS, "zero");
  }

  private Object decode(String key, String value) {
    return metadata.getPropertyEntry(key).decode(value);
  }

  private void assertInvalid(String key, String value) {
    assertThrows(
        IllegalArgumentException.class,
        () -> decode(key, value),
        () -> key + " should reject '" + value + "'");
  }
}
