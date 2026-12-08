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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

class TestDeltaSchema {
  @Test
  void preservesNestedTypesAndNullability() {
    StructType item = new StructType().add("price", new DecimalType(12, 2), false);
    StructType schema =
        new StructType()
            .add("id", IntegerType.INTEGER, false)
            .add("items", new MapType(StringType.STRING, new ArrayType(item, false), true), true);
    Column[] columns = DeltaSchema.columns(schema);
    assertEquals(schema, DeltaSchema.schema(columns));
    assertEquals("id", columns[0].name());
    assertFalse(columns[0].nullable());
    assertEquals(Types.IntegerType.get(), columns[0].dataType());
    assertEquals(
        Types.MapType.valueNullable(
            Types.StringType.get(),
            Types.ListType.notNull(
                Types.StructType.of(
                    Types.StructType.Field.notNullField("price", Types.DecimalType.of(12, 2))))),
        columns[1].dataType());
  }

  @Test
  void rejectsUnsupportedDefinitions() {
    assertThrows(IllegalArgumentException.class, () -> DeltaSchema.schema(new Column[0]));
    assertThrows(
        IllegalArgumentException.class,
        () -> DeltaSchema.schema(new Column[] {Column.of("id", Types.LongType.unsigned(), null)}));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DeltaSchema.schema(
                new Column[] {
                  Column.of(
                      "id", Types.LongType.get(), null, false, true, Column.DEFAULT_VALUE_NOT_SET)
                }));
  }
}
