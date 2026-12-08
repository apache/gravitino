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
import java.util.Map;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;

/** Converts Delta Kernel schemas into Gravitino columns, retaining nested nullability. */
final class DeltaSchema {
  private static final Map<Class<? extends DataType>, Type> PRIMITIVES =
      Map.ofEntries(
          Map.entry(BooleanType.class, Types.BooleanType.get()),
          Map.entry(ByteType.class, Types.ByteType.get()),
          Map.entry(ShortType.class, Types.ShortType.get()),
          Map.entry(IntegerType.class, Types.IntegerType.get()),
          Map.entry(LongType.class, Types.LongType.get()),
          Map.entry(FloatType.class, Types.FloatType.get()),
          Map.entry(DoubleType.class, Types.DoubleType.get()),
          Map.entry(StringType.class, Types.StringType.get()),
          Map.entry(BinaryType.class, Types.BinaryType.get()),
          Map.entry(DateType.class, Types.DateType.get()),
          Map.entry(VariantType.class, Types.VariantType.get()),
          Map.entry(TimestampType.class, Types.TimestampType.withTimeZone()),
          Map.entry(TimestampNTZType.class, Types.TimestampType.withoutTimeZone()));

  private DeltaSchema() {}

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
    Type primitive = PRIMITIVES.get(delta.getClass());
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
