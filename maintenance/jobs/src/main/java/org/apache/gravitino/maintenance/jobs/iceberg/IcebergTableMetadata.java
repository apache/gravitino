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
package org.apache.gravitino.maintenance.jobs.iceberg;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import org.apache.gravitino.dto.rel.ColumnDTO;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionEntry;
import org.apache.gravitino.maintenance.optimizer.api.common.PartitionPath;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.TypeUtil;

/**
 * Converts Iceberg table schema and partition spec into the Gravitino {@link Column} / {@link
 * Transform} form used by {@code PartitionUtils} when building rewrite {@code where} clauses.
 */
final class IcebergTableMetadata {

  private static final int PRECISION_MICROSECOND = 6;
  private static final int PRECISION_NANOSECOND = 9;

  private IcebergTableMetadata() {}

  /**
   * @param schema Iceberg table schema
   * @return Gravitino columns for the top-level schema fields
   */
  static Column[] columns(Schema schema) {
    Preconditions.checkNotNull(schema, "schema");
    List<org.apache.iceberg.types.Types.NestedField> fields = schema.columns();
    Column[] columns = new Column[fields.size()];
    for (int i = 0; i < fields.size(); i++) {
      org.apache.iceberg.types.Types.NestedField field = fields.get(i);
      columns[i] =
          ColumnDTO.builder()
              .withName(field.name())
              .withDataType(fromIcebergType(field.type()))
              .withNullable(field.isOptional())
              .withComment(field.doc())
              .build();
    }
    return columns;
  }

  /**
   * Converts the current Iceberg partition spec to Gravitino transforms. {@code void} fields are
   * omitted, matching Gravitino table metadata.
   *
   * @param spec Iceberg partition spec
   * @param schema Iceberg table schema
   * @return partition transforms, excluding {@code void}
   */
  static Transform[] partitioning(PartitionSpec spec, Schema schema) {
    Preconditions.checkNotNull(spec, "spec");
    Preconditions.checkNotNull(schema, "schema");
    List<Transform> transforms = new ArrayList<>();
    for (PartitionField field : spec.fields()) {
      Transform transform = fromPartitionField(field, schema);
      if (transform != null) {
        transforms.add(transform);
      }
    }
    return transforms.toArray(new Transform[0]);
  }

  /**
   * Drops {@code void} partition entries so {@link PartitionPath} size matches {@link
   * #partitioning(PartitionSpec, Schema)}.
   *
   * @param path partition path built from the Spark {@code files.partition} struct
   * @param spec current Iceberg partition spec
   * @return path without {@code void} fields
   */
  static PartitionPath withoutVoidFields(PartitionPath path, PartitionSpec spec) {
    Preconditions.checkNotNull(path, "path");
    Preconditions.checkNotNull(spec, "spec");
    List<PartitionEntry> entries = path.entries();
    List<PartitionField> fields = spec.fields();
    Preconditions.checkArgument(
        entries.size() == fields.size(),
        "Partition path size %s does not match partition spec size %s",
        entries.size(),
        fields.size());
    List<PartitionEntry> kept = new ArrayList<>(entries.size());
    for (int i = 0; i < fields.size(); i++) {
      if (!fields.get(i).transform().isVoid()) {
        kept.add(entries.get(i));
      }
    }
    return PartitionPath.of(kept);
  }

  private static Transform fromPartitionField(PartitionField field, Schema schema) {
    if (field.transform().isVoid()) {
      return null;
    }
    String[] sourceName = sourceFieldName(schema, field.sourceId());
    String transform = field.transform().toString();
    if ("identity".equals(transform)) {
      return Transforms.identity(sourceName);
    }
    if (transform.startsWith("bucket[")) {
      return Transforms.bucket(
          Integer.parseInt(bracketArg(transform)), new String[][] {sourceName});
    }
    if (transform.startsWith("truncate[")) {
      return Transforms.truncate(Integer.parseInt(bracketArg(transform)), sourceName);
    }
    if ("year".equals(transform)) {
      return Transforms.year(sourceName);
    }
    if ("month".equals(transform)) {
      return Transforms.month(sourceName);
    }
    if ("day".equals(transform)) {
      return Transforms.day(sourceName);
    }
    if ("hour".equals(transform)) {
      return Transforms.hour(sourceName);
    }
    throw new UnsupportedOperationException(
        "Unsupported Iceberg partition transform: " + transform);
  }

  private static String bracketArg(String transform) {
    int start = transform.indexOf('[');
    int end = transform.indexOf(']');
    Preconditions.checkArgument(
        start >= 0 && end > start, "Invalid Iceberg transform: %s", transform);
    return transform.substring(start + 1, end);
  }

  private static String[] sourceFieldName(Schema schema, int sourceId) {
    String icebergName = schema.findColumnName(sourceId);
    Preconditions.checkNotNull(icebergName, "Unknown Iceberg source field id %s", sourceId);
    return icebergName.split("\\.", -1);
  }

  private static Type fromIcebergType(org.apache.iceberg.types.Type icebergType) {
    return TypeUtil.visit(icebergType, new IcebergTypeConverter());
  }

  private static final class IcebergTypeConverter extends TypeUtil.SchemaVisitor<Type> {

    @Override
    public Type schema(Schema schema, Type structType) {
      throw new UnsupportedOperationException("Schema conversion is not supported");
    }

    @Override
    public Type struct(org.apache.iceberg.types.Types.StructType struct, List<Type> fieldResults) {
      List<Types.StructType.Field> fields = new ArrayList<>(struct.fields().size());
      for (int i = 0; i < struct.fields().size(); i++) {
        org.apache.iceberg.types.Types.NestedField nestedField = struct.fields().get(i);
        fields.add(
            Types.StructType.Field.of(
                nestedField.name(),
                fieldResults.get(i),
                nestedField.isOptional(),
                nestedField.doc()));
      }
      return Types.StructType.of(fields.toArray(new Types.StructType.Field[0]));
    }

    @Override
    public Type field(org.apache.iceberg.types.Types.NestedField field, Type fieldResult) {
      return fieldResult;
    }

    @Override
    public Type list(org.apache.iceberg.types.Types.ListType list, Type elementResult) {
      return Types.ListType.of(elementResult, list.isElementOptional());
    }

    @Override
    public Type map(org.apache.iceberg.types.Types.MapType map, Type keyResult, Type valueResult) {
      return Types.MapType.of(keyResult, valueResult, map.isValueOptional());
    }

    @Override
    public Type variant(org.apache.iceberg.types.Types.VariantType variant) {
      return Types.VariantType.get();
    }

    @Override
    public Type primitive(org.apache.iceberg.types.Type.PrimitiveType primitive) {
      switch (primitive.typeId()) {
        case BOOLEAN:
          return Types.BooleanType.get();
        case INTEGER:
          return Types.IntegerType.get();
        case LONG:
          return Types.LongType.get();
        case FLOAT:
          return Types.FloatType.get();
        case DOUBLE:
          return Types.DoubleType.get();
        case DATE:
          return Types.DateType.get();
        case TIME:
          return Types.TimeType.of(PRECISION_MICROSECOND);
        case TIMESTAMP:
          org.apache.iceberg.types.Types.TimestampType timestamp =
              (org.apache.iceberg.types.Types.TimestampType) primitive;
          return timestamp.shouldAdjustToUTC()
              ? Types.TimestampType.withTimeZone(PRECISION_MICROSECOND)
              : Types.TimestampType.withoutTimeZone(PRECISION_MICROSECOND);
        case TIMESTAMP_NANO:
          org.apache.iceberg.types.Types.TimestampNanoType timestampNano =
              (org.apache.iceberg.types.Types.TimestampNanoType) primitive;
          return timestampNano.shouldAdjustToUTC()
              ? Types.TimestampType.withTimeZone(PRECISION_NANOSECOND)
              : Types.TimestampType.withoutTimeZone(PRECISION_NANOSECOND);
        case STRING:
          return Types.StringType.get();
        case UUID:
          return Types.UUIDType.get();
        case FIXED:
          return Types.FixedType.of(
              ((org.apache.iceberg.types.Types.FixedType) primitive).length());
        case BINARY:
          return Types.BinaryType.get();
        case DECIMAL:
          org.apache.iceberg.types.Types.DecimalType decimal =
              (org.apache.iceberg.types.Types.DecimalType) primitive;
          return Types.DecimalType.of(decimal.precision(), decimal.scale());
        case UNKNOWN:
          return Types.NullType.get();
        case GEOMETRY:
          return Types.GeometryType.of(
              ((org.apache.iceberg.types.Types.GeometryType) primitive).crs());
        case GEOGRAPHY:
          org.apache.iceberg.types.Types.GeographyType geography =
              (org.apache.iceberg.types.Types.GeographyType) primitive;
          return Types.GeographyType.of(geography.crs(), geography.algorithm().toString());
        default:
          return Types.ExternalType.of(primitive.typeId().name());
      }
    }
  }
}
