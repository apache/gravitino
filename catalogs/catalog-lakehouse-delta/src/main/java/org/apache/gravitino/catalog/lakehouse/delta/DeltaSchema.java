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
package org.apache.gravitino.catalog.lakehouse.delta;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Converts Delta Kernel schemas into Gravitino columns, retaining nested nullability. */
final class DeltaSchema {
  private static final Map<DataType, Type> PRIMITIVES =
      Map.ofEntries(
          Map.entry(BooleanType.BOOLEAN, Types.BooleanType.get()),
          Map.entry(ByteType.BYTE, Types.ByteType.get()),
          Map.entry(ShortType.SHORT, Types.ShortType.get()),
          Map.entry(IntegerType.INTEGER, Types.IntegerType.get()),
          Map.entry(LongType.LONG, Types.LongType.get()),
          Map.entry(FloatType.FLOAT, Types.FloatType.get()),
          Map.entry(DoubleType.DOUBLE, Types.DoubleType.get()),
          Map.entry(StringType.STRING, Types.StringType.get()),
          Map.entry(BinaryType.BINARY, Types.BinaryType.get()),
          Map.entry(DateType.DATE, Types.DateType.get()),
          Map.entry(VariantType.VARIANT, Types.VariantType.get()),
          Map.entry(TimestampType.TIMESTAMP, Types.TimestampType.withTimeZone()),
          Map.entry(TimestampNTZType.TIMESTAMP_NTZ, Types.TimestampType.withoutTimeZone()));

  private static final Map<Type, DataType> DELTA_TYPES =
      PRIMITIVES.entrySet().stream()
          .collect(Collectors.toUnmodifiableMap(Map.Entry::getValue, Map.Entry::getKey));

  private DeltaSchema() {}

  static StructType schema(Column[] columns) {
    if (columns.length == 0) {
      throw new IllegalArgumentException("A managed Delta table requires at least one column");
    }
    return new StructType(
        Arrays.stream(columns)
            .map(
                column -> {
                  if (column.autoIncrement()
                      || !Column.DEFAULT_VALUE_NOT_SET.equals(column.defaultValue())
                      || !Column.INITIAL_DEFAULT_VALUE_NOT_SET.equals(
                          column.initialDefaultValue())) {
                    throw new IllegalArgumentException(
                        "Unsupported default or auto-increment on " + column.name());
                  }
                  return field(
                      column.name(), column.dataType(), column.nullable(), column.comment());
                })
            .toList());
  }

  private static StructField field(
      String name, Type type, boolean nullable, @Nullable String comment) {
    FieldMetadata metadata =
        comment == null
            ? FieldMetadata.empty()
            : FieldMetadata.builder().putString("comment", comment).build();
    return new StructField(name, deltaType(type), nullable, metadata);
  }

  private static DataType deltaType(Type type) {
    DataType primitive = DELTA_TYPES.get(type);
    if (primitive != null) {
      return primitive;
    }
    if (type instanceof Types.DecimalType decimal) {
      return new DecimalType(decimal.precision(), decimal.scale());
    }
    if (type instanceof Types.ListType list) {
      return new ArrayType(deltaType(list.elementType()), list.elementNullable());
    }
    if (type instanceof Types.MapType map) {
      return new MapType(deltaType(map.keyType()), deltaType(map.valueType()), map.valueNullable());
    }
    if (type instanceof Types.StructType struct) {
      return new StructType(
          Arrays.stream(struct.fields())
              .map(f -> field(f.name(), f.type(), f.nullable(), f.comment()))
              .toList());
    }
    throw new IllegalArgumentException(
        "Unsupported type for managed Delta table: " + type.simpleString());
  }

  static Column[] columns(StructType schema) {
    return schema.fields().stream()
        .map(
            f ->
                Column.of(
                    f.getName(),
                    type(f.getDataType()),
                    comment(f),
                    f.isNullable(),
                    false,
                    Column.DEFAULT_VALUE_NOT_SET))
        .toArray(Column[]::new);
  }

  private static String comment(StructField field) {
    return field.getMetadata().getString("comment");
  }

  private static Type type(DataType delta) {
    Type primitive = PRIMITIVES.get(delta);
    if (primitive != null) {
      return primitive;
    }
    if (delta instanceof DecimalType decimal) {
      return Types.DecimalType.of(decimal.getPrecision(), decimal.getScale());
    }
    if (delta instanceof ArrayType array) {
      return Types.ListType.of(type(array.getElementType()), array.containsNull());
    }
    if (delta instanceof MapType map) {
      return Types.MapType.of(
          type(map.getKeyType()), type(map.getValueType()), map.isValueContainsNull());
    }
    if (delta instanceof StructType struct) {
      return Types.StructType.of(
          struct.fields().stream()
              .map(
                  f ->
                      Types.StructType.Field.of(
                          f.getName(), type(f.getDataType()), f.isNullable(), comment(f)))
              .toArray(Types.StructType.Field[]::new));
    }
    throw new UnsupportedOperationException("Unsupported Delta type: " + delta);
  }
}
