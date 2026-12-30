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
package org.apache.gravitino.catalog.starrocks.converter;

import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter.JdbcTypeBean;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Tests conversions for StarRocks JDBC types. */
class TestStarRocksTypeConverter {

  private final StarRocksTypeConverter converter = new StarRocksTypeConverter();

  @Test
  void testDecimalPrecisionBoundary() {
    JdbcTypeBean decimal = new JdbcTypeBean("decimal");
    decimal.setScale(4);
    decimal.setColumnSize(38);
    Assertions.assertEquals(Types.DecimalType.of(38, 4), converter.toGravitino(decimal));
    decimal.setColumnSize(39);
    Assertions.assertEquals(Types.ExternalType.of("decimal(39,4)"), converter.toGravitino(decimal));
  }

  @Test
  void testJsonTypeMapping() {
    Assertions.assertEquals(
        Types.VariantType.get(), converter.toGravitino(new JdbcTypeBean("json")));
    Assertions.assertEquals(
        Types.VariantType.get(), converter.toGravitino(new JdbcTypeBean("JSON")));
    Assertions.assertEquals("json", converter.fromGravitino(Types.VariantType.get()));
  }

  @Test
  void testUnmappedTypePreservesVendorName() {
    Assertions.assertEquals(
        Types.ExternalType.of("VendorType"), converter.toGravitino(new JdbcTypeBean("VendorType")));
  }
}
