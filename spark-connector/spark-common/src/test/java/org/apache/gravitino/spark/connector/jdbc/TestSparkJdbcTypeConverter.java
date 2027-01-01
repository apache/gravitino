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

package org.apache.gravitino.spark.connector.jdbc;

import org.apache.gravitino.rel.types.Types;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SparkJdbcTypeConverter}. */
public class TestSparkJdbcTypeConverter {

  private final SparkJdbcTypeConverter sparkJdbcTypeConverter = new SparkJdbcTypeConverter();

  @Test
  void testOptInUsesWallClockTimestamps() {
    SparkJdbcTypeConverter converter = new SparkJdbcTypeConverter(true);
    Assertions.assertEquals(
        DataTypes.TimestampNTZType, converter.toSparkType(Types.TimestampType.withoutTimeZone()));
    Assertions.assertEquals(
        DataTypes.TimestampType, converter.toSparkType(Types.TimestampType.withTimeZone()));
  }

  @Test
  void testConvertTimestampTypesToSparkTimestamp() {
    Assertions.assertEquals(
        DataTypes.TimestampType,
        sparkJdbcTypeConverter.toSparkType(Types.TimestampType.withTimeZone()));
    Assertions.assertEquals(
        DataTypes.TimestampType,
        sparkJdbcTypeConverter.toSparkType(Types.TimestampType.withoutTimeZone()));
  }

  @Test
  void testConvertJdbcCharacterTypesToSparkString() {
    Assertions.assertEquals(
        DataTypes.StringType, sparkJdbcTypeConverter.toSparkType(Types.VarCharType.of(10)));
    Assertions.assertEquals(
        DataTypes.StringType, sparkJdbcTypeConverter.toSparkType(Types.FixedCharType.of(10)));
    Assertions.assertEquals(
        DataTypes.StringType,
        sparkJdbcTypeConverter.toSparkType(Types.VarCharType.of(10, "utf8mb4", "utf8mb4_bin")));
    Assertions.assertEquals(
        DataTypes.StringType,
        sparkJdbcTypeConverter.toSparkType(Types.FixedCharType.of(10, "utf8mb4", "utf8mb4_bin")));
    Assertions.assertEquals(
        DataTypes.StringType,
        sparkJdbcTypeConverter.toSparkType(Types.StringType.of("utf8mb4", "utf8mb4_bin")));
  }

  @Test
  void testConvertFixedTypeToSparkBinary() {
    Assertions.assertEquals(
        DataTypes.BinaryType, sparkJdbcTypeConverter.toSparkType(Types.FixedType.of(16)));
  }

  @Test
  void testNativeBinaryColumnsKeepTheirBytes() {
    for (String declaration : new String[] {"binary(0)", "binary(1)", "BINARY(16)"}) {
      Assertions.assertEquals(
          DataTypes.BinaryType,
          sparkJdbcTypeConverter.toSparkType(Types.ExternalType.of(declaration)),
          declaration);
    }
  }

  @Test
  void testConvertExternalTypeToSparkString() {
    for (String declaration : new String[] {"numeric(39,0)", "numeric(2,-3)", "numeric(3,5)"}) {
      Assertions.assertEquals(
          DataTypes.StringType,
          sparkJdbcTypeConverter.toSparkType(Types.ExternalType.of(declaration)),
          declaration);
    }

    Assertions.assertEquals(
        DataTypes.StringType, sparkJdbcTypeConverter.toSparkType(Types.ExternalType.of("numeric")));
    Assertions.assertEquals(
        DataTypes.StringType, sparkJdbcTypeConverter.toSparkType(Types.ExternalType.of("json")));
  }
}
