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
package org.apache.gravitino.catalog.lakehouse.iceberg.converter;

import static org.apache.gravitino.catalog.lakehouse.iceberg.converter.IcebergDataTypeConverter.CONVERTER;

import com.google.common.collect.Maps;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergColumn;
import org.apache.gravitino.catalog.lakehouse.iceberg.IcebergTable;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.types.Types.ByteType;
import org.apache.gravitino.rel.types.Types.ShortType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Test class for {@link ConvertUtil}. */
public class TestConvertUtil extends TestBaseConvert {

  private static final int NANO_PRECISION = 9;
  private static final int MICRO_PRECISION = 6;
  private static final int UNSUPPORTED_PRECISION = 3;

  @Test
  public void testVariantType() {
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.VariantType.get())
            instanceof org.apache.gravitino.rel.types.Types.VariantType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.VariantType.get())
            instanceof Types.VariantType);
  }

  @Test
  public void testUnknownType() {
    // Iceberg V3 unknown <-> Gravitino NullType, in both directions.
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.UnknownType.get())
            instanceof org.apache.gravitino.rel.types.Types.NullType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.NullType.get())
            instanceof Types.UnknownType);
  }

  @Test
  public void testUnknownColumnToIcebergSchema() {
    // Write path: a nullable null-typed column becomes an optional Iceberg unknown field
    // (exercises ConvertUtil.toIcebergSchema -> ToIcebergType.struct and the nullType dispatch).
    Column nullableColumn =
        IcebergColumn.builder()
            .withName("c_unknown")
            .withType(org.apache.gravitino.rel.types.Types.NullType.get())
            .withNullable(true)
            .withComment(TEST_COMMENT)
            .build();
    Schema schema = ConvertUtil.toIcebergSchema(new Column[] {nullableColumn});
    Types.NestedField field = schema.findField("c_unknown");
    Assertions.assertNotNull(field);
    Assertions.assertTrue(field.isOptional());
    Assertions.assertTrue(field.type() instanceof Types.UnknownType);

    // A required null-typed column is rejected: Iceberg unknown must be optional.
    Column requiredColumn =
        IcebergColumn.builder()
            .withName("c_unknown_required")
            .withType(org.apache.gravitino.rel.types.Types.NullType.get())
            .withNullable(false)
            .withComment(TEST_COMMENT)
            .build();
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> ConvertUtil.toIcebergSchema(new Column[] {requiredColumn}));
    Assertions.assertTrue(exception.getMessage().contains("must be optional"));
  }

  @Test
  public void testGeometryType() {
    // Iceberg V3 geometry <-> Gravitino GeometryType, preserving the CRS in both directions.
    org.apache.gravitino.rel.types.Type defaultFromIceberg =
        CONVERTER.toGravitino(Types.GeometryType.crs84());
    Assertions.assertInstanceOf(
        org.apache.gravitino.rel.types.Types.GeometryType.class, defaultFromIceberg);
    Assertions.assertEquals(
        "OGC:CRS84",
        ((org.apache.gravitino.rel.types.Types.GeometryType) defaultFromIceberg).crs());

    org.apache.gravitino.rel.types.Types.GeometryType customCrs =
        org.apache.gravitino.rel.types.Types.GeometryType.of("srid:3857");
    org.apache.iceberg.types.Type icebergCustom = CONVERTER.fromGravitino(customCrs);
    Assertions.assertInstanceOf(Types.GeometryType.class, icebergCustom);
    Assertions.assertEquals("srid:3857", ((Types.GeometryType) icebergCustom).crs());
    Assertions.assertEquals(customCrs, CONVERTER.toGravitino(icebergCustom));
  }

  @Test
  public void testGeographyType() {
    // Iceberg V3 geography <-> Gravitino GeographyType, preserving CRS and algorithm both ways.
    org.apache.gravitino.rel.types.Type defaultFromIceberg =
        CONVERTER.toGravitino(Types.GeographyType.crs84());
    Assertions.assertInstanceOf(
        org.apache.gravitino.rel.types.Types.GeographyType.class, defaultFromIceberg);
    org.apache.gravitino.rel.types.Types.GeographyType defaultGeography =
        (org.apache.gravitino.rel.types.Types.GeographyType) defaultFromIceberg;
    Assertions.assertEquals("OGC:CRS84", defaultGeography.crs());
    Assertions.assertEquals("spherical", defaultGeography.algorithm());

    org.apache.gravitino.rel.types.Types.GeographyType custom =
        org.apache.gravitino.rel.types.Types.GeographyType.of("EPSG:4326", "karney");
    org.apache.iceberg.types.Type icebergCustom = CONVERTER.fromGravitino(custom);
    Assertions.assertInstanceOf(Types.GeographyType.class, icebergCustom);
    Types.GeographyType icebergGeography = (Types.GeographyType) icebergCustom;
    Assertions.assertEquals("EPSG:4326", icebergGeography.crs());
    Assertions.assertEquals(EdgeAlgorithm.KARNEY, icebergGeography.algorithm());
    Assertions.assertEquals(custom, CONVERTER.toGravitino(icebergCustom));
  }

  @Test
  public void testToIcebergSchema() {
    Column[] columns = createColumns("col_1", "col_2", "col_3", "col_4");
    String col5Name = "col_5";
    IcebergColumn col5 =
        IcebergColumn.builder()
            .withName(col5Name)
            .withType(
                org.apache.gravitino.rel.types.Types.MapType.valueNullable(
                    org.apache.gravitino.rel.types.Types.ListType.nullable(
                        org.apache.gravitino.rel.types.Types.TimestampType.withTimeZone()),
                    org.apache.gravitino.rel.types.Types.MapType.valueNullable(
                        org.apache.gravitino.rel.types.Types.StringType.get(),
                        org.apache.gravitino.rel.types.Types.DateType.get())))
            .withComment(TEST_COMMENT)
            .build();
    columns = ArrayUtils.add(columns, col5);
    SortOrder[] sortOrder = createSortOrder("col_1", "col_2", "col_3", "col_4", "col_5");
    IcebergTable icebergTable =
        IcebergTable.builder()
            .withName(TEST_NAME)
            .withAuditInfo(
                AuditInfo.builder().withCreator(TEST_NAME).withCreateTime(Instant.now()).build())
            .withProperties(Maps.newHashMap())
            .withSortOrders(sortOrder)
            .withColumns(columns)
            .withComment(TEST_COMMENT)
            .build();
    Schema icebergSchema = ConvertUtil.toIcebergSchema(icebergTable);
    List<Types.NestedField> nestedFields = icebergSchema.columns();
    Assertions.assertEquals(nestedFields.size(), columns.length);

    Map<String, Column> columnByName =
        Arrays.stream(columns).collect(Collectors.toMap(Column::name, v -> v));
    for (Types.NestedField nestedField : nestedFields) {
      Assertions.assertTrue(columnByName.containsKey(nestedField.name()));
      Column column = columnByName.get(nestedField.name());
      Assertions.assertEquals(column.comment(), nestedField.doc());
      checkType(nestedField.type(), column.dataType());
    }

    Types.NestedField col5Field = icebergSchema.findField(col5Name);
    Assertions.assertNotNull(col5Field);
    Assertions.assertFalse(col5Field.type().isStructType());
    Assertions.assertTrue(col5Field.type().isNestedType());
    Assertions.assertTrue(col5Field.type().isMapType());
    Types.MapType mapType = col5Field.type().asMapType();
    Assertions.assertTrue(mapType.isValueOptional());
    Assertions.assertTrue(mapType.keyType().isListType());
    Assertions.assertFalse(mapType.keyType().asListType().elementType().isNestedType());
    Assertions.assertTrue(mapType.keyType().asListType().isElementOptional());
    Assertions.assertTrue(mapType.valueType().isMapType());
    Assertions.assertTrue(mapType.valueType().asMapType().isValueOptional());
    Assertions.assertTrue(mapType.valueType().asMapType().keyType().isPrimitiveType());
    Assertions.assertTrue(mapType.valueType().asMapType().valueType().isPrimitiveType());
  }

  @Test
  public void testToIcebergSchemaWithNullColumns() {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> ConvertUtil.toIcebergSchema((Column[]) null));
    Assertions.assertEquals("columns must not be null", exception.getMessage());
  }

  @Test
  public void testToPrimitiveType() {
    ByteType byteType = ByteType.get();
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> CONVERTER.fromGravitino(byteType));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("Iceberg do not support Byte and Short Type, use Integer instead"));

    ShortType shortType = ShortType.get();
    exception =
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> CONVERTER.fromGravitino(shortType));
    Assertions.assertTrue(
        exception
            .getMessage()
            .contains("Iceberg do not support Byte and Short Type, use Integer instead"));

    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.BooleanType.get())
            instanceof Types.BooleanType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.StringType.get())
            instanceof Types.StringType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.IntegerType.get())
            instanceof Types.IntegerType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.LongType.get())
            instanceof Types.LongType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.FloatType.get())
            instanceof Types.FloatType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.DoubleType.get())
            instanceof Types.DoubleType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.DateType.get())
            instanceof Types.DateType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.TimeType.get())
            instanceof Types.TimeType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.BinaryType.get())
            instanceof Types.BinaryType);
    Assertions.assertTrue(
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.UUIDType.get())
            instanceof Types.UUIDType);

    Type timestampTZ =
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.TimestampType.withTimeZone());
    Assertions.assertTrue(timestampTZ instanceof Types.TimestampType);
    Assertions.assertTrue(((Types.TimestampType) timestampTZ).shouldAdjustToUTC());

    Type timestamp =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.TimestampType.withoutTimeZone());
    Assertions.assertTrue(timestamp instanceof Types.TimestampType);
    Assertions.assertFalse(((Types.TimestampType) timestamp).shouldAdjustToUTC());

    Type decimalType =
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.DecimalType.of(9, 2));
    Assertions.assertTrue(decimalType instanceof Types.DecimalType);
    Assertions.assertEquals(9, ((Types.DecimalType) decimalType).precision());
    Assertions.assertEquals(2, ((Types.DecimalType) decimalType).scale());

    Type fixedCharType =
        CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.FixedType.of(9));
    Assertions.assertTrue(fixedCharType instanceof Types.FixedType);
    Assertions.assertEquals(9, ((Types.FixedType) fixedCharType).length());

    org.apache.gravitino.rel.types.Type mapType =
        org.apache.gravitino.rel.types.Types.MapType.of(
            org.apache.gravitino.rel.types.Types.StringType.get(),
            org.apache.gravitino.rel.types.Types.IntegerType.get(),
            true);
    Type convertedMapType = CONVERTER.fromGravitino(mapType);
    Assertions.assertTrue(convertedMapType instanceof Types.MapType);
    Assertions.assertTrue(((Types.MapType) convertedMapType).keyType() instanceof Types.StringType);
    Assertions.assertTrue(
        ((Types.MapType) convertedMapType).valueType() instanceof Types.IntegerType);

    Type listType =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.ListType.of(
                org.apache.gravitino.rel.types.Types.FloatType.get(), true));
    Assertions.assertTrue(listType instanceof Types.ListType);
    Assertions.assertTrue(listType.asListType().elementType() instanceof Types.FloatType);
  }

  @Test
  public void testUnsupportedTypeNamedInError() {
    UnsupportedOperationException exception =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> CONVERTER.fromGravitino(org.apache.gravitino.rel.types.Types.VarCharType.of(5)));
    Assertions.assertEquals("Not a supported type: varchar(5)", exception.getMessage());
  }

  @Test
  public void testToNestedType() {
    Type listTypeNullable =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.ListType.of(
                org.apache.gravitino.rel.types.Types.FloatType.get(), true));
    Assertions.assertTrue(listTypeNullable instanceof Types.ListType);
    Assertions.assertTrue(listTypeNullable.asListType().elementType() instanceof Types.FloatType);
    Assertions.assertTrue(listTypeNullable.asListType().isElementOptional());

    Type listTypeNotNull =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.ListType.of(
                org.apache.gravitino.rel.types.Types.FloatType.get(), false));
    Assertions.assertTrue(listTypeNotNull instanceof Types.ListType);
    Assertions.assertTrue(listTypeNotNull.asListType().elementType() instanceof Types.FloatType);
    Assertions.assertTrue(listTypeNotNull.asListType().isElementRequired());

    Type mapTypeNullable =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.MapType.of(
                org.apache.gravitino.rel.types.Types.StringType.get(),
                org.apache.gravitino.rel.types.Types.IntegerType.get(),
                true));
    Assertions.assertTrue(mapTypeNullable instanceof Types.MapType);
    Assertions.assertTrue(mapTypeNullable.asMapType().keyType() instanceof Types.StringType);
    Assertions.assertTrue(mapTypeNullable.asMapType().valueType() instanceof Types.IntegerType);
    Assertions.assertTrue(mapTypeNullable.asMapType().isValueOptional());

    Type mapTypeNotNull =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.MapType.of(
                org.apache.gravitino.rel.types.Types.StringType.get(),
                org.apache.gravitino.rel.types.Types.IntegerType.get(),
                false));
    Assertions.assertTrue(mapTypeNotNull instanceof Types.MapType);
    Assertions.assertTrue(mapTypeNotNull.asMapType().keyType() instanceof Types.StringType);
    Assertions.assertTrue(mapTypeNotNull.asMapType().valueType() instanceof Types.IntegerType);
    Assertions.assertTrue(mapTypeNotNull.asMapType().isValueRequired());

    Type structTypeNullable =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.StructType.of(
                org.apache.gravitino.rel.types.Types.StructType.Field.nullableField(
                    "col1",
                    org.apache.gravitino.rel.types.Types.MapType.of(
                        org.apache.gravitino.rel.types.Types.StringType.get(),
                        org.apache.gravitino.rel.types.Types.IntegerType.get(),
                        true)),
                org.apache.gravitino.rel.types.Types.StructType.Field.nullableField(
                    "col2",
                    org.apache.gravitino.rel.types.Types.ListType.of(
                        org.apache.gravitino.rel.types.Types.FloatType.get(), true))));

    Assertions.assertTrue(structTypeNullable instanceof Types.StructType);
    structTypeNullable.asStructType().fields().forEach(f -> Assertions.assertTrue(f.isOptional()));
    Assertions.assertTrue(
        structTypeNullable.asStructType().fields().get(0).type() instanceof Types.MapType);
    Assertions.assertTrue(
        structTypeNullable.asStructType().fields().get(0).type().asMapType().isValueOptional());
    Assertions.assertTrue(
        structTypeNullable.asStructType().fields().get(1).type() instanceof Types.ListType);
    Assertions.assertTrue(
        structTypeNullable.asStructType().fields().get(1).type().asListType().isElementOptional());

    Type structTypeNotNull =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.StructType.of(
                org.apache.gravitino.rel.types.Types.StructType.Field.notNullField(
                    "col1",
                    org.apache.gravitino.rel.types.Types.MapType.of(
                        org.apache.gravitino.rel.types.Types.StringType.get(),
                        org.apache.gravitino.rel.types.Types.IntegerType.get(),
                        false)),
                org.apache.gravitino.rel.types.Types.StructType.Field.notNullField(
                    "col2",
                    org.apache.gravitino.rel.types.Types.ListType.of(
                        org.apache.gravitino.rel.types.Types.FloatType.get(), false))));
    Assertions.assertTrue(structTypeNotNull instanceof Types.StructType);
    structTypeNotNull.asStructType().fields().forEach(f -> Assertions.assertTrue(f.isRequired()));
    Assertions.assertTrue(
        structTypeNotNull.asStructType().fields().get(0).type() instanceof Types.MapType);
    Assertions.assertTrue(
        structTypeNotNull.asStructType().fields().get(0).type().asMapType().isValueRequired());
    Assertions.assertTrue(
        structTypeNotNull.asStructType().fields().get(1).type() instanceof Types.ListType);
    Assertions.assertTrue(
        structTypeNotNull.asStructType().fields().get(1).type().asListType().isElementRequired());
  }

  @Test
  public void testFormIcebergType() {
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.StringType.get())
            instanceof org.apache.gravitino.rel.types.Types.StringType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.BinaryType.get())
            instanceof org.apache.gravitino.rel.types.Types.BinaryType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.TimeType.get())
            instanceof org.apache.gravitino.rel.types.Types.TimeType);
    org.apache.gravitino.rel.types.Type TimestampTypeWithoutZone =
        CONVERTER.toGravitino(Types.TimestampType.withoutZone());
    Assertions.assertTrue(
        TimestampTypeWithoutZone instanceof org.apache.gravitino.rel.types.Types.TimestampType);
    Assertions.assertFalse(
        ((org.apache.gravitino.rel.types.Types.TimestampType) TimestampTypeWithoutZone)
            .hasTimeZone());
    org.apache.gravitino.rel.types.Type TimestampTypeWithZone =
        CONVERTER.toGravitino(Types.TimestampType.withZone());
    Assertions.assertTrue(
        TimestampTypeWithZone instanceof org.apache.gravitino.rel.types.Types.TimestampType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.TimestampType) TimestampTypeWithZone).hasTimeZone());
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.DoubleType.get())
            instanceof org.apache.gravitino.rel.types.Types.DoubleType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.FloatType.get())
            instanceof org.apache.gravitino.rel.types.Types.FloatType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.IntegerType.get())
            instanceof org.apache.gravitino.rel.types.Types.IntegerType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.LongType.get())
            instanceof org.apache.gravitino.rel.types.Types.LongType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.UUIDType.get())
            instanceof org.apache.gravitino.rel.types.Types.UUIDType);
    Assertions.assertTrue(
        CONVERTER.toGravitino(Types.DateType.get())
            instanceof org.apache.gravitino.rel.types.Types.DateType);

    org.apache.gravitino.rel.types.Type decimalType =
        CONVERTER.toGravitino(Types.DecimalType.of(9, 2));
    Assertions.assertTrue(decimalType instanceof org.apache.gravitino.rel.types.Types.DecimalType);
    Assertions.assertEquals(
        9, ((org.apache.gravitino.rel.types.Types.DecimalType) decimalType).precision());
    Assertions.assertEquals(
        2, ((org.apache.gravitino.rel.types.Types.DecimalType) decimalType).scale());

    org.apache.gravitino.rel.types.Type fixedType =
        CONVERTER.toGravitino(Types.FixedType.ofLength(2));
    Assertions.assertTrue(fixedType instanceof org.apache.gravitino.rel.types.Types.FixedType);
    Assertions.assertEquals(
        2, ((org.apache.gravitino.rel.types.Types.FixedType) fixedType).length());

    Types.MapType mapType =
        Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.IntegerType.get());
    org.apache.gravitino.rel.types.Type gravitinoMapType = CONVERTER.toGravitino(mapType);
    Assertions.assertTrue(gravitinoMapType instanceof org.apache.gravitino.rel.types.Types.MapType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.MapType) gravitinoMapType).keyType()
            instanceof org.apache.gravitino.rel.types.Types.StringType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.MapType) gravitinoMapType).valueType()
            instanceof org.apache.gravitino.rel.types.Types.IntegerType);

    Types.ListType listType = Types.ListType.ofOptional(1, Types.StringType.get());
    org.apache.gravitino.rel.types.Type gravitinoListType = CONVERTER.toGravitino(listType);
    Assertions.assertTrue(
        gravitinoListType instanceof org.apache.gravitino.rel.types.Types.ListType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.ListType) gravitinoListType).elementType()
            instanceof org.apache.gravitino.rel.types.Types.StringType);

    Types.StructType structTypeInside =
        Types.StructType.of(
            Types.NestedField.optional(
                2, "integer_type_inside", Types.IntegerType.get(), "integer type"),
            Types.NestedField.optional(
                3, "string_type_inside", Types.StringType.get(), "string type"));
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(0, "integer_type", Types.IntegerType.get(), "integer type"),
            Types.NestedField.optional(1, "struct_type", structTypeInside, "struct type inside"));
    org.apache.gravitino.rel.types.Type gravitinoStructType = CONVERTER.toGravitino(structType);
    // check for type
    Assertions.assertTrue(
        (gravitinoStructType) instanceof org.apache.gravitino.rel.types.Types.StructType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType).fields()[0].type()
            instanceof org.apache.gravitino.rel.types.Types.IntegerType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.StructType)
                    ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                        .fields()[1].type())
                .fields()[0].type()
            instanceof org.apache.gravitino.rel.types.Types.IntegerType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.StructType)
                    ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                        .fields()[1].type())
                .fields()[1].type()
            instanceof org.apache.gravitino.rel.types.Types.StringType);
    // check for name
    Assertions.assertEquals(
        structType.fields().get(0).name(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType).fields()[0].name());
    Assertions.assertEquals(
        structType.fields().get(1).name(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType).fields()[1].name());
    Assertions.assertEquals(
        structTypeInside.fields().get(0).name(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[0].name());
    Assertions.assertEquals(
        structTypeInside.fields().get(1).name(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[1].name());
    // check for comment
    Assertions.assertEquals(
        structType.fields().get(0).doc(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
            .fields()[0].comment());
    Assertions.assertEquals(
        structType.fields().get(1).doc(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
            .fields()[1].comment());
    Assertions.assertEquals(
        structTypeInside.fields().get(0).doc(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[0].comment());
    Assertions.assertEquals(
        structTypeInside.fields().get(1).doc(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[1].comment());
    // check for nullable
    Assertions.assertEquals(
        structType.fields().get(0).isOptional(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
            .fields()[0].nullable());
    Assertions.assertEquals(
        structType.fields().get(1).isOptional(),
        ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
            .fields()[1].nullable());
    Assertions.assertEquals(
        structTypeInside.fields().get(0).isOptional(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[0].nullable());
    Assertions.assertEquals(
        structTypeInside.fields().get(1).isOptional(),
        ((org.apache.gravitino.rel.types.Types.StructType)
                ((org.apache.gravitino.rel.types.Types.StructType) gravitinoStructType)
                    .fields()[1].type())
            .fields()[1].nullable());
  }

  @Test
  public void testNanosecondTimestamp() {
    // Iceberg -> Gravitino
    org.apache.gravitino.rel.types.Type nanoWithoutZone =
        CONVERTER.toGravitino(Types.TimestampNanoType.withoutZone());
    Assertions.assertTrue(
        nanoWithoutZone instanceof org.apache.gravitino.rel.types.Types.TimestampType);
    Assertions.assertFalse(
        ((org.apache.gravitino.rel.types.Types.TimestampType) nanoWithoutZone).hasTimeZone());
    Assertions.assertEquals(
        NANO_PRECISION,
        ((org.apache.gravitino.rel.types.Types.TimestampType) nanoWithoutZone).precision());

    org.apache.gravitino.rel.types.Type nanoWithZone =
        CONVERTER.toGravitino(Types.TimestampNanoType.withZone());
    Assertions.assertTrue(
        nanoWithZone instanceof org.apache.gravitino.rel.types.Types.TimestampType);
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.TimestampType) nanoWithZone).hasTimeZone());
    Assertions.assertEquals(
        NANO_PRECISION,
        ((org.apache.gravitino.rel.types.Types.TimestampType) nanoWithZone).precision());

    // Gravitino -> Iceberg
    Type icebergNanoWithoutZone =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.TimestampType.withoutTimeZone(NANO_PRECISION));
    Assertions.assertTrue(icebergNanoWithoutZone instanceof Types.TimestampNanoType);
    Assertions.assertFalse(((Types.TimestampNanoType) icebergNanoWithoutZone).shouldAdjustToUTC());

    Type icebergNanoWithZone =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.TimestampType.withTimeZone(NANO_PRECISION));
    Assertions.assertTrue(icebergNanoWithZone instanceof Types.TimestampNanoType);
    Assertions.assertTrue(((Types.TimestampNanoType) icebergNanoWithZone).shouldAdjustToUTC());

    // Regression: precision 6 still maps to the microsecond timestamp, not the nanosecond one.
    Type icebergMicro =
        CONVERTER.fromGravitino(
            org.apache.gravitino.rel.types.Types.TimestampType.withTimeZone(MICRO_PRECISION));
    Assertions.assertTrue(icebergMicro instanceof Types.TimestampType);

    // Any precision other than 6 or 9 is not representable in Iceberg and must be rejected.
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            CONVERTER.fromGravitino(
                org.apache.gravitino.rel.types.Types.TimestampType.withoutTimeZone(
                    UNSUPPORTED_PRECISION)));
  }

  @Test
  public void testFromNestedField() {
    String colName = RandomStringUtils.secure().nextAlphabetic(10);
    String doc = RandomStringUtils.secure().nextAlphabetic(20);
    Types.NestedField colField =
        Types.NestedField.optional(1, colName, Types.IntegerType.get(), doc);
    IcebergColumn icebergColumn = ConvertUtil.fromNestedField(colField);
    Assertions.assertEquals(icebergColumn.name(), colName);
    Assertions.assertTrue(icebergColumn.nullable());
    Assertions.assertEquals(icebergColumn.comment(), doc);
    Assertions.assertTrue(
        icebergColumn.dataType() instanceof org.apache.gravitino.rel.types.Types.IntegerType);

    colName = RandomStringUtils.secure().nextAlphabetic(10);
    doc = RandomStringUtils.secure().nextAlphabetic(20);
    colField = Types.NestedField.required(1, colName, Types.StringType.get(), doc);
    icebergColumn = ConvertUtil.fromNestedField(colField);
    Assertions.assertEquals(icebergColumn.name(), colName);
    Assertions.assertFalse(icebergColumn.nullable());
    Assertions.assertEquals(icebergColumn.comment(), doc);
    Assertions.assertTrue(
        icebergColumn.dataType() instanceof org.apache.gravitino.rel.types.Types.StringType);

    colName = RandomStringUtils.secure().nextAlphabetic(10);
    doc = RandomStringUtils.secure().nextAlphabetic(20);
    colField = Types.NestedField.required(1, colName, Types.DateType.get(), doc);
    icebergColumn = ConvertUtil.fromNestedField(colField);
    Assertions.assertEquals(icebergColumn.name(), colName);
    Assertions.assertFalse(icebergColumn.nullable());
    Assertions.assertEquals(icebergColumn.comment(), doc);
    Assertions.assertTrue(
        icebergColumn.dataType() instanceof org.apache.gravitino.rel.types.Types.DateType);

    colName = RandomStringUtils.secure().nextAlphabetic(10);
    doc = RandomStringUtils.secure().nextAlphabetic(20);
    colField =
        Types.NestedField.required(
            1,
            colName,
            Types.MapType.ofOptional(
                1,
                2,
                Types.ListType.ofOptional(3, Types.StringType.get()),
                Types.DecimalType.of(13, 1)),
            doc);
    icebergColumn = ConvertUtil.fromNestedField(colField);
    Assertions.assertEquals(icebergColumn.name(), colName);
    Assertions.assertFalse(icebergColumn.nullable());
    Assertions.assertEquals(icebergColumn.comment(), doc);
    Assertions.assertTrue(
        icebergColumn.dataType() instanceof org.apache.gravitino.rel.types.Types.MapType);
    Assertions.assertEquals(Column.DEFAULT_VALUE_NOT_SET, icebergColumn.defaultValue());
  }

  @Test
  public void testFromNestedFieldMapsWriteAndInitialDefaults() {
    Types.NestedField region =
        Types.NestedField.builder()
            .withId(2)
            .withName("region")
            .asRequired()
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("US"))
            .withWriteDefault(Literal.of("EU"))
            .build();
    Types.NestedField n =
        Types.NestedField.builder()
            .withId(3)
            .withName("n")
            .asRequired()
            .ofType(Types.IntegerType.get())
            .withInitialDefault(Literal.of(7))
            .withWriteDefault(Literal.of(8))
            .build();

    IcebergColumn regionColumn = ConvertUtil.fromNestedField(region);
    Assertions.assertEquals(Literals.stringLiteral("EU"), regionColumn.defaultValue());
    Assertions.assertEquals(Literals.stringLiteral("US"), regionColumn.initialDefaultValue());

    IcebergColumn nColumn = ConvertUtil.fromNestedField(n);
    Assertions.assertEquals(Literals.integerLiteral(8), nColumn.defaultValue());
    Assertions.assertEquals(Literals.integerLiteral(7), nColumn.initialDefaultValue());
  }

  @Test
  public void testFromNestedFieldMapsOnlyInitialDefault() {
    Types.NestedField field =
        Types.NestedField.builder()
            .withId(1)
            .withName("region")
            .asRequired()
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("US"))
            .build();

    IcebergColumn column = ConvertUtil.fromNestedField(field);
    Assertions.assertEquals(Column.DEFAULT_VALUE_NOT_SET, column.defaultValue());
    Assertions.assertEquals(Literals.stringLiteral("US"), column.initialDefaultValue());
  }

  @Test
  public void testFromNestedFieldTimestamptzDefaultUsesUtcLocalDateTime() {
    // Iceberg timestamptz stores a UTC instant. ConvertUtil keeps TimestampType.withTimeZone and
    // materializes the value as that instant's UTC LocalDateTime (offset is not retained on the
    // literal value).
    long micros = 1_700_000_000_123_456L;
    Types.NestedField field =
        Types.NestedField.builder()
            .withId(1)
            .withName("event_ts")
            .asOptional()
            .ofType(Types.TimestampType.withZone())
            .withWriteDefault(Literal.of(micros).to(Types.TimestampType.withZone()))
            .withInitialDefault(Literal.of(micros).to(Types.TimestampType.withZone()))
            .build();

    IcebergColumn column = ConvertUtil.fromNestedField(field);
    Assertions.assertInstanceOf(
        org.apache.gravitino.rel.types.Types.TimestampType.class, column.dataType());
    org.apache.gravitino.rel.types.Types.TimestampType tsType =
        (org.apache.gravitino.rel.types.Types.TimestampType) column.dataType();
    Assertions.assertTrue(tsType.hasTimeZone());

    LocalDateTime expectedUtc = DateTimeUtil.timestamptzFromMicros(micros).toLocalDateTime();
    Assertions.assertEquals(
        expectedUtc,
        ((org.apache.gravitino.rel.expressions.literals.Literal<?>) column.defaultValue()).value());
    Assertions.assertEquals(
        expectedUtc,
        ((org.apache.gravitino.rel.expressions.literals.Literal<?>) column.initialDefaultValue())
            .value());
  }

  @Test
  public void testFromNestedFieldTimestamptzDefaultsRoundTripThroughDtoJson() throws Exception {
    // UTC LocalDateTime + TimestampType.withTimeZone must survive ColumnDTO JSON: clients that
    // only see the wire form still get a with-time-zone type and the UTC wall-clock value.
    long micros = 1_700_000_000_123_456L;
    Types.NestedField field =
        Types.NestedField.builder()
            .withId(1)
            .withName("event_ts")
            .asOptional()
            .ofType(Types.TimestampType.withZone())
            .withWriteDefault(Literal.of(micros).to(Types.TimestampType.withZone()))
            .withInitialDefault(Literal.of(micros).to(Types.TimestampType.withZone()))
            .build();

    IcebergColumn column = ConvertUtil.fromNestedField(field);
    LocalDateTime expectedUtc = DateTimeUtil.timestamptzFromMicros(micros).toLocalDateTime();

    org.apache.gravitino.dto.rel.ColumnDTO dto =
        org.apache.gravitino.dto.util.DTOConverters.toDTO(column);
    String json = org.apache.gravitino.json.JsonUtils.objectMapper().writeValueAsString(dto);
    Assertions.assertTrue(json.contains(expectedUtc.toString()), json);
    Assertions.assertTrue(json.contains("timestamp_tz"), json);

    org.apache.gravitino.dto.rel.ColumnDTO deser =
        org.apache.gravitino.json.JsonUtils.objectMapper()
            .readValue(json, org.apache.gravitino.dto.rel.ColumnDTO.class);
    Assertions.assertInstanceOf(
        org.apache.gravitino.rel.types.Types.TimestampType.class, deser.dataType());
    Assertions.assertTrue(
        ((org.apache.gravitino.rel.types.Types.TimestampType) deser.dataType()).hasTimeZone());
    Assertions.assertEquals(
        expectedUtc.toString(),
        ((org.apache.gravitino.dto.rel.expressions.LiteralDTO) deser.defaultValue()).value());
    Assertions.assertEquals(
        expectedUtc.toString(),
        ((org.apache.gravitino.dto.rel.expressions.LiteralDTO) deser.initialDefaultValue())
            .value());
  }

  @Test
  public void testFromNestedFieldBinaryDefaultsRoundTripThroughDtoJson() throws Exception {
    byte[] bytes = new byte[] {1, 2, 3};
    Types.NestedField field =
        Types.NestedField.builder()
            .withId(1)
            .withName("payload")
            .asOptional()
            .ofType(Types.BinaryType.get())
            .withWriteDefault(Literal.of(bytes))
            .withInitialDefault(Literal.of(bytes))
            .build();

    IcebergColumn column = ConvertUtil.fromNestedField(field);
    Assertions.assertArrayEquals(
        bytes,
        (byte[])
            ((org.apache.gravitino.rel.expressions.literals.Literal<?>) column.defaultValue())
                .value());
    Assertions.assertArrayEquals(
        bytes,
        (byte[])
            ((org.apache.gravitino.rel.expressions.literals.Literal<?>)
                    column.initialDefaultValue())
                .value());

    org.apache.gravitino.dto.rel.ColumnDTO dto =
        org.apache.gravitino.dto.util.DTOConverters.toDTO(column);
    String json = org.apache.gravitino.json.JsonUtils.objectMapper().writeValueAsString(dto);
    Assertions.assertTrue(json.contains("\"0x010203\""));
    Assertions.assertFalse(json.contains("[B@"));

    org.apache.gravitino.dto.rel.ColumnDTO deser =
        org.apache.gravitino.json.JsonUtils.objectMapper()
            .readValue(json, org.apache.gravitino.dto.rel.ColumnDTO.class);
    Assertions.assertEquals(
        "0x010203",
        ((org.apache.gravitino.dto.rel.expressions.LiteralDTO) deser.defaultValue()).value());
    Assertions.assertEquals(
        "0x010203",
        ((org.apache.gravitino.dto.rel.expressions.LiteralDTO) deser.initialDefaultValue())
            .value());
  }

  private static void checkType(Type type, org.apache.gravitino.rel.types.Type expected) {
    org.apache.gravitino.rel.types.Type actual = CONVERTER.toGravitino(type);
    checkType(actual, expected);
  }

  private static void checkType(
      org.apache.gravitino.rel.types.Type actual, org.apache.gravitino.rel.types.Type expected) {
    if (actual instanceof org.apache.gravitino.rel.types.Types.MapType) {
      Assertions.assertTrue(expected instanceof org.apache.gravitino.rel.types.Types.MapType);
      checkType(
          ((org.apache.gravitino.rel.types.Types.MapType) actual).keyType(),
          ((org.apache.gravitino.rel.types.Types.MapType) expected).keyType());
      checkType(
          ((org.apache.gravitino.rel.types.Types.MapType) actual).valueType(),
          ((org.apache.gravitino.rel.types.Types.MapType) expected).valueType());
    } else if (actual instanceof org.apache.gravitino.rel.types.Types.ListType) {
      Assertions.assertTrue(expected instanceof org.apache.gravitino.rel.types.Types.ListType);
      checkType(
          ((org.apache.gravitino.rel.types.Types.ListType) actual).elementType(),
          ((org.apache.gravitino.rel.types.Types.ListType) expected).elementType());
    } else {
      Assertions.assertEquals(expected.getClass(), actual.getClass());
    }
  }
}
