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
package org.apache.gravitino.catalog.clickhouse.converter;

import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Type converter for ClickHouse. */
public class ClickHouseTypeConverter extends JdbcTypeConverter {

  static final String INT8 = "Int8";
  static final String INT16 = "Int16";
  static final String INT32 = "Int32";
  static final String INT64 = "Int64";
  static final String INT128 = "Int128";
  static final String INT256 = "Int256";
  static final String UINT8 = "UInt8";
  static final String UINT16 = "UInt16";
  static final String UINT32 = "UInt32";
  static final String UINT64 = "UInt64";
  static final String UINT128 = "UInt128";
  static final String UINT256 = "UInt256";

  static final String FLOAT32 = "Float32";
  static final String FLOAT64 = "Float64";
  static final String BFLOAT16 = "BFloat16";
  static final String DECIMAL = "Decimal";
  static final String STRING = "String";
  static final String FIXEDSTRING = "FixedString";
  static final String DATE = "Date";
  static final String DATE32 = "Date32";
  // DataTime with detail time zone is not directly supported in Gravitino.
  static final String DATETIME = "DateTime";
  static final String DATETIME64 = "DateTime64";
  static final String ENUM = "Enum";
  static final String BOOL = "Bool";
  static final String UUID = "UUID";

  // bellow is Object Data Type
  static final String IPV4 = "IPv4";
  static final String IPV6 = "IPv6";
  static final String ARRAY = "Array";
  static final String TUPLE = "Tuple";
  static final String MAP = "Map";
  static final String VARIANT = "Variant";
  static final String LOWCARDINALITY = "LowCardinality";
  static final String NULLABLE = "Nullable";
  static final String AGGREGATEFUNCTION = "AggregateFunction";
  static final String SIMPLEAGGREGATEFUNCTION = "SimpleAggregateFunction";
  static final String GEO = "Geo";

  // bellow is Special Data Types
  static final String Domains = "Domains";
  static final String Nested = "Nested";
  static final String Dynamic = "Dynamic";
  static final String JSON = "JSON";

  private static final int MAX_PRECISION = 76;

  @Override
  public Type toGravitino(JdbcTypeBean typeBean) {
    // ClickHouse allows LowCardinality wrapping Nullable: LowCardinality(Nullable(String)).
    // Nullable(LowCardinality(X)) is invalid in ClickHouse and not handled here.
    String afterLowCardinality = TypeUtils.stripLowCardinality(typeBean.getTypeName());
    // Track LowCardinality separately. Types that map to a Gravitino built-in drop it (it is a
    // storage hint on a logical type), but types that fall back to ExternalType must restore it
    // on write; otherwise restating the column (e.g. a comment update) drops the wrapper and
    // changes the type. Nullability is tracked by the column, so Nullable is always stripped.
    boolean lowCardinality = !afterLowCardinality.equals(typeBean.getTypeName());
    String typeName = TypeUtils.stripNullable(afterLowCardinality);

    Integer dateTimePrecision = TypeUtils.extractDateTimePrecision(typeName);
    if (dateTimePrecision != null) {
      return Types.TimestampType.withoutTimeZone(dateTimePrecision);
    }

    if (typeName.startsWith("Decimal(")) {
      typeName = "Decimal";
    }

    if (typeName.startsWith("FixedString(")) {
      typeName = "FixedString";
    }

    // ClickHouse normalizes Enum to Enum8/Enum16, so "Enum8(...)" never matches "Enum".
    // Return directly as ExternalType to preserve the full parameterized form.
    // Use stripped typeName (not typeBean.getTypeName()) to avoid preserving
    // Nullable/LowCardinality
    // wrappers that were already stripped above. Consistent with wide integer ExternalType
    // handling.
    if (typeName.startsWith(ENUM)) {
      return externalType(lowCardinality, typeName);
    }

    switch (typeName) {
      case INT8:
        return Types.ByteType.get();
      case INT16:
        return Types.ShortType.get();
      case INT32:
        return Types.IntegerType.get();
      case INT64:
        return Types.LongType.get();
      case UINT8:
        return Types.ByteType.unsigned();
      case UINT16:
        return Types.ShortType.unsigned();
      case UINT32:
        return Types.IntegerType.unsigned();
      case UINT64:
        return Types.LongType.unsigned();
      case INT128:
      case INT256:
      case UINT128:
      case UINT256:
        // ClickHouse native wide integer types with no corresponding Gravitino built-in type.
        return externalType(lowCardinality, typeName);
      case FLOAT32:
        return Types.FloatType.get();
      case FLOAT64:
        return Types.DoubleType.get();
      case BFLOAT16:
        // Lossy: Gravitino has no half-precision float type. Use ExternalType to preserve
        // round-trip (BFloat16 → ExternalType("BFloat16") → BFloat16).
        return externalType(lowCardinality, BFLOAT16);
      case DECIMAL:
        int precision = typeBean.getColumnSize();
        int scale = typeBean.getScale();
        if (precision < 1 || precision > MAX_PRECISION) {
          throw new IllegalArgumentException(
              String.format(
                  "Decimal precision %s is out of range [1, %s]", precision, MAX_PRECISION));
        }

        if (scale > precision || scale < 0) {
          throw new IllegalArgumentException(
              String.format("Decimal scale %s is out of range [0, %s]", scale, precision));
        }

        // ClickHouse supports Decimal up to precision 76 (Decimal128=38, Decimal256=76),
        // but Gravitino core DecimalType enforces precision <= 38. Use ExternalType for larger.
        if (precision > 38) {
          return Types.ExternalType.of(String.format("%s(%s,%s)", DECIMAL, precision, scale));
        }
        return Types.DecimalType.of(precision, scale);
      case STRING:
        return Types.StringType.get();
      case FIXEDSTRING:
        return Types.FixedCharType.of(typeBean.getColumnSize());
      case DATE:
        return Types.DateType.get();
      case DATE32:
        // Date32 has a wider range than Date; preserve its catalog type for round-trip.
        return externalType(lowCardinality, DATE32);
      case DATETIME:
        // Default is 0 precision
        return Types.TimestampType.withoutTimeZone(0);
      case BOOL:
        return Types.BooleanType.get();
      case UUID:
        return Types.UUIDType.get();
      case IPV4:
        return Types.ExternalType.of(IPV4);
      case IPV6:
        return Types.ExternalType.of(IPV6);
      default:
        // Use the stripped typeName, not typeBean.getTypeName(): the raw name may still carry a
        // Nullable(...) wrapper (nullability is tracked separately by the column), and keeping it
        // here makes a later MODIFY COLUMN re-wrap the type as Nullable(Nullable(...)), which
        // ClickHouse rejects. A LowCardinality wrapper is restored by externalType so restating
        // the column keeps the type. Consistent with the Enum and wide integer branches above.
        return externalType(lowCardinality, typeName);
    }
  }

  /**
   * Builds an {@link Types.ExternalType} for a ClickHouse type that has no Gravitino built-in,
   * restoring the {@code LowCardinality} wrapper when the source carried one. Nullability is added
   * separately on the write side, which places {@code Nullable} inside {@code LowCardinality}.
   */
  private static Type externalType(boolean lowCardinality, String name) {
    return Types.ExternalType.of(lowCardinality ? LOWCARDINALITY + "(" + name + ")" : name);
  }

  @Override
  public String fromGravitino(Type type) {
    if (type instanceof Types.ByteType byteType) {
      return byteType.signed() ? INT8 : UINT8;
    } else if (type instanceof Types.ShortType shortType) {
      return shortType.signed() ? INT16 : UINT16;
    } else if (type instanceof Types.IntegerType integerType) {
      return integerType.signed() ? INT32 : UINT32;
    } else if (type instanceof Types.LongType longType) {
      return longType.signed() ? INT64 : UINT64;
    } else if (type instanceof Types.FloatType) {
      return FLOAT32;
    } else if (type instanceof Types.DoubleType) {
      return FLOAT64;
    } else if (type instanceof Types.StringType) {
      return STRING;
    } else if (type instanceof Types.DateType) {
      return DATE;
    } else if (type instanceof Types.TimestampType timestampType) {
      // Gravitino timestamp type maps to ClickHouse DateTime with precision 0.
      // For precision > 0, use DateTime64(N).
      if (timestampType.precision() > 0) {
        return DATETIME64 + "(" + timestampType.precision() + ")";
      }
      return DATETIME;
    } else if (type instanceof Types.TimeType) {
      return TIME;
    } else if (type instanceof Types.DecimalType decimalType) {
      return String.format("%s(%s,%s)", DECIMAL, decimalType.precision(), decimalType.scale());
    } else if (type instanceof Types.VarCharType) {
      throw new IllegalArgumentException(
          "ClickHouse does not support varchar(n) length limits; use string for unlimited text "
              + "or char(n) for a fixed-length value");
    } else if (type instanceof Types.FixedCharType fixedCharType) {
      return FIXEDSTRING + "(" + fixedCharType.length() + ")";
    } else if (type instanceof Types.BooleanType) {
      return BOOL;
    } else if (type instanceof Types.UUIDType) {
      return UUID;
    } else if (type instanceof Types.ExternalType) {
      return ((Types.ExternalType) type).catalogString();
    }
    throw new IllegalArgumentException(
        String.format(
            "Couldn't convert Gravitino type %s to ClickHouse type", type.simpleString()));
  }
}
