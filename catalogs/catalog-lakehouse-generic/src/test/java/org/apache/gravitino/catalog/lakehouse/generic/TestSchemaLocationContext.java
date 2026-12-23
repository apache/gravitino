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
package org.apache.gravitino.catalog.lakehouse.generic;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestSchemaLocationContext {

  private static final NameIdentifier SCHEMA = NameIdentifier.of("metalake", "catalog", "schema");

  private static final long SCHEMA_ID = 42L;

  @Test
  public void testDefaults() {
    SchemaLocationContext context = builder().build();

    Assertions.assertEquals(SCHEMA, context.schemaIdentifier());
    Assertions.assertEquals(SCHEMA_ID, context.schemaId());
    Assertions.assertTrue(context.schemaProperties().isEmpty());
    Assertions.assertTrue(context.catalogProperties().isEmpty());
  }

  @Test
  public void testCatalogProperties() {
    SchemaLocationContext context =
        builder().withCatalogProperties(ImmutableMap.of("endpoint", "https://registry")).build();

    Assertions.assertEquals("https://registry", context.catalogProperties().get("endpoint"));
  }

  @Test
  public void testNullCollectionsAreTreatedAsEmpty() {
    SchemaLocationContext context =
        builder().withSchemaProperties(null).withCatalogProperties(null).build();

    Assertions.assertTrue(context.schemaProperties().isEmpty());
    Assertions.assertTrue(context.catalogProperties().isEmpty());
  }

  @Test
  public void testANullPropertyValueIsKept() {
    Map<String, String> properties = Maps.newHashMap();
    properties.put("a-property-with-no-value", null);

    SchemaLocationContext context =
        builder().withSchemaProperties(properties).withCatalogProperties(properties).build();

    Assertions.assertTrue(context.schemaProperties().containsKey("a-property-with-no-value"));
    Assertions.assertTrue(context.catalogProperties().containsKey("a-property-with-no-value"));
  }

  @Test
  public void testTheContextIsNotAffectedByLaterChangesToItsInputs() {
    Map<String, String> properties = Maps.newHashMap();
    properties.put("location", "s3://bucket/db/");

    SchemaLocationContext context =
        builder().withSchemaProperties(properties).withCatalogProperties(properties).build();
    properties.clear();

    Assertions.assertEquals("s3://bucket/db/", context.schemaProperties().get("location"));
    Assertions.assertEquals("s3://bucket/db/", context.catalogProperties().get("location"));
    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> context.schemaProperties().put("k", "v"));
    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> context.catalogProperties().put("k", "v"));
  }

  @Test
  public void testTheSchemaIdentifierIsRequired() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> SchemaLocationContext.builder().withSchemaId(SCHEMA_ID).build());
  }

  @Test
  public void testTheSchemaIdIsRequired() {
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> SchemaLocationContext.builder().withSchemaIdentifier(SCHEMA).build());
  }

  private static SchemaLocationContext.Builder builder() {
    return SchemaLocationContext.builder().withSchemaIdentifier(SCHEMA).withSchemaId(SCHEMA_ID);
  }
}
