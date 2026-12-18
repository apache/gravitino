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

import static org.apache.gravitino.catalog.glue.GlueConstants.METADATA_LOCATION;
import static org.apache.gravitino.catalog.glue.GlueConstants.TABLE_FORMAT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.Map;
import org.apache.gravitino.catalog.PropertiesMetadataHelpers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestGlueTablePropertiesMetadata {

  private GlueTablePropertiesMetadata metadata;

  @BeforeEach
  void setUp() {
    metadata = new GlueTablePropertiesMetadata();
  }

  @Test
  void testTableFormatIsOptional() {
    assertFalse(metadata.isRequiredProperty(TABLE_FORMAT));
  }

  @Test
  void testTableFormatIsNotHidden() {
    assertFalse(metadata.isHiddenProperty(TABLE_FORMAT));
  }

  @Test
  void testTableFormatIsImmutable() {
    assertTrue(metadata.isImmutableProperty(TABLE_FORMAT));
  }

  @Test
  void testMetadataLocationIsOptional() {
    assertFalse(metadata.isRequiredProperty(METADATA_LOCATION));
  }

  @Test
  void testMetadataLocationIsNotHidden() {
    assertFalse(metadata.isHiddenProperty(METADATA_LOCATION));
  }

  @Test
  void testMetadataLocationIsMutable() {
    // alterTable refuses to set the property, but a Hive-format table that carries it from before
    // must be able to lose it again: core refuses to remove an immutable property.
    assertFalse(metadata.isImmutableProperty(METADATA_LOCATION));
  }

  @Test
  void testMetadataLocationIsNotReserved() {
    // Core refuses to set a reserved property, and setting it is what registers a table.
    assertFalse(metadata.isReservedProperty(METADATA_LOCATION));
  }

  @Test
  void testCorePassesTheTwoPropertiesToTheCatalog() {
    // The refusals are the catalog's. Core lets both properties through when a table is created,
    // and lets both be removed, which is how a Hive-format table loses them again; both calls
    // throw when core would refuse the request.
    Map<String, String> properties =
        Map.of(
            METADATA_LOCATION,
            "s3://bucket/metadata/v1.metadata.json",
            GlueConstants.REGISTERED_ICEBERG_TABLE_PARAM,
            "true");

    PropertiesMetadataHelpers.validatePropertyForCreate(metadata, properties);
    PropertiesMetadataHelpers.validatePropertyForAlter(
        metadata, Collections.emptyMap(), properties);
  }
}
