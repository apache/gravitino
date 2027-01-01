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
package org.apache.gravitino.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.dto.rel.expressions.LiteralDTO;
import org.apache.gravitino.dto.rel.indexes.IndexDTO;
import org.apache.gravitino.dto.rel.partitions.IdentityPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.ListPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.PartitionDTO;
import org.apache.gravitino.dto.rel.partitions.RangePartitionDTO;
import org.apache.gravitino.dto.requests.StatisticsUpdateRequest;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.stats.StatisticValue;
import org.apache.gravitino.stats.StatisticValues;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

public class TestJsonUtils {

  private static final String INTEGRAL_RANGE_MESSAGE =
      "out of the range of a 64-bit signed integer";
  private static final String FLOATING_RANGE_MESSAGE =
      "out of the range of a 64-bit floating point number";

  private static ObjectMapper objectMapper;

  @BeforeAll
  static void setUp() {
    objectMapper = JsonUtils.objectMapper();
    SimpleModule module = new SimpleModule();
    module.addSerializer(Type.class, new JsonUtils.TypeSerializer());
    module.addDeserializer(Type.class, new JsonUtils.TypeDeserializer());
    module.addSerializer(StatisticValue.class, new JsonUtils.StatisticValueSerializer());
    module.addDeserializer(StatisticValue.class, new JsonUtils.StatisticValueDeserializer());
    objectMapper.registerModule(module);
  }

  @Test
  void testSqlServerCharacterTypeMetadataRoundTrip() throws JsonProcessingException {
    String sharedCollation = "Latin1_General_100_CI_AS_SC";
    Type[] nonNational = {
      Types.FixedCharType.of(10, "windows-1252", sharedCollation),
      Types.VarCharType.of(100, "windows-1252", sharedCollation),
      Types.StringType.of("windows-1252", sharedCollation)
    };
    Type[] national = {
      Types.FixedCharType.of(10, "UTF-16", sharedCollation),
      Types.VarCharType.of(100, "UTF-16", sharedCollation),
      Types.StringType.of("UTF-16", sharedCollation)
    };

    for (int i = 0; i < nonNational.length; i++) {
      String nonNationalJson = objectMapper.writeValueAsString(nonNational[i]);
      String nationalJson = objectMapper.writeValueAsString(national[i]);
      Assertions.assertNotEquals(
          objectMapper.readValue(nonNationalJson, Type.class),
          objectMapper.readValue(nationalJson, Type.class));
      assertEquals(nonNational[i], objectMapper.readValue(nonNationalJson, Type.class));
      assertEquals(national[i], objectMapper.readValue(nationalJson, Type.class));
    }

    Type utf8 = Types.VarCharType.of(4, "UTF-8", "Latin1_General_100_BIN2_UTF8");
    JsonNode utf8Json = objectMapper.readTree(objectMapper.writeValueAsString(utf8));
    assertEquals("varchar", utf8Json.path("type").asText());
    assertEquals(4, utf8Json.path("length").asInt());
    assertEquals("UTF-8", utf8Json.path("charset").asText());
    assertEquals("Latin1_General_100_BIN2_UTF8", utf8Json.path("collation").asText());
    assertEquals(utf8, objectMapper.treeToValue(utf8Json, Type.class));
    assertEquals("\"varchar(100)\"", objectMapper.writeValueAsString(Types.VarCharType.of(100)));
  }

  @Test
  void testGetString() throws Exception {
    String json = "{\"property\": \"value\"}";
    JsonNode node = objectMapper.readTree(json);

    String result = JsonUtils.getString("property", node);
    assertEquals("value", result);
  }

  @Test
  void testGetStringListOrNull() throws Exception {
    String json = "{\"property\": [\"value1\", \"value2\"]}";
    JsonNode node = objectMapper.readTree(json);

    List<String> result = JsonUtils.getStringListOrNull("property", node);
    assertNotNull(result);
    assertEquals(2, result.size());
    assertEquals("value1", result.get(0));
    assertEquals("value2", result.get(1));

    result = JsonUtils.getStringListOrNull("unknown", node);
    assertNull(result);

    result = JsonUtils.getStringListOrNull("unknown", node);
    assertNull(result);
  }

  @Test
  public void testTypeSerDe() throws Exception {
    Type type = Types.BooleanType.get();
    String jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    String expected = "\"boolean\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.TimestampType.withTimeZone();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"timestamp_tz\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.FixedType.of(10);
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"fixed(10)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.FixedCharType.of(20);
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"char(20)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.VarCharType.of(30);
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"varchar(30)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.StringType.of("utf8mb4", "utf8mb4_bin");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "{\"type\":\"string\",\"charset\":\"utf8mb4\",\"collation\":\"utf8mb4_bin\"}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(type, JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    type = Types.FixedCharType.of(20, "latin1", "latin1_bin");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\"type\":\"char\",\"length\":20,\"charset\":\"latin1\","
            + "\"collation\":\"latin1_bin\"}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(type, JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    type = Types.VarCharType.of(30, "utf8mb4", null);
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "{\"type\":\"varchar\",\"length\":30,\"charset\":\"utf8mb4\"}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(type, JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    Assertions.assertEquals(
        Types.StringType.get(),
        JsonUtils.objectMapper()
            .readValue("{\"type\":\"string\",\"charset\":null,\"collation\":null}", Type.class));
    Assertions.assertThrows(
        IllegalArgumentException.class,
        () ->
            JsonUtils.objectMapper()
                .readValue(
                    "{\"type\":\"varchar\",\"length\":-1,\"charset\":\"utf8mb4\"}", Type.class));

    type = Types.DecimalType.of(10, 2);
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"decimal(10,2)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.VariantType.get();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"variant\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(
        Types.VariantType.get(), JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    type = Types.GeometryType.crs84();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"geometry\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(
        Types.GeometryType.crs84(), JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    // A custom, case-sensitive CRS round-trips verbatim (it is not lowercased on parse).
    type = Types.GeometryType.of("EPSG:4326");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"geometry(EPSG:4326)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Types.GeometryType parsedGeometry =
        (Types.GeometryType) JsonUtils.objectMapper().readValue(jsonValue, Type.class);
    Assertions.assertEquals("EPSG:4326", parsedGeometry.crs());

    type = Types.GeographyType.crs84();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"geography\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Assertions.assertEquals(
        Types.GeographyType.crs84(), JsonUtils.objectMapper().readValue(jsonValue, Type.class));

    // A custom CRS + algorithm round-trips, with the case-sensitive CRS preserved verbatim.
    type = Types.GeographyType.of("EPSG:4326", "karney");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected = "\"geography(EPSG:4326,karney)\"";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
    Types.GeographyType parsedGeography =
        (Types.GeographyType) JsonUtils.objectMapper().readValue(jsonValue, Type.class);
    Assertions.assertEquals("EPSG:4326", parsedGeography.crs());
    Assertions.assertEquals("karney", parsedGeography.algorithm());

    type =
        Types.StructType.of(
            Types.StructType.Field.nullableField("name", Types.StringType.get(), "name field"),
            Types.StructType.Field.notNullField("id", Types.IntegerType.get()));
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n"
            + "    \"type\": \"struct\",\n"
            + "    \"fields\": [\n"
            + "        {\n"
            + "            \"name\": \"name\",\n"
            + "            \"type\": \"string\",\n"
            + "            \"nullable\": true,\n"
            + "            \"comment\": \"name field\"\n"
            + "        },\n"
            + "        {\n"
            + "            \"name\": \"id\",\n"
            + "            \"type\": \"integer\",\n"
            + "            \"nullable\": false\n"
            + "        }\n"
            + "    ]\n"
            + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.ListType.notNull(Types.FloatType.get());
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n"
            + "    \"type\": \"list\",\n"
            + "    \"containsNull\": false,\n"
            + "    \"elementType\": \"float\"\n"
            + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.MapType.valueNullable(Types.ShortType.get(), Types.DateType.get());
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n"
            + "    \"type\": \"map\",\n"
            + "    \"keyType\": \"short\",\n"
            + "    \"valueType\": \"date\",\n"
            + "    \"valueContainsNull\": true\n"
            + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.UnionType.of(Types.DecimalType.of(20, 8), Types.VarCharType.of(10));
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n"
            + "    \"type\": \"union\",\n"
            + "    \"types\": [\n"
            + "        \"decimal(20,8)\",\n"
            + "        \"varchar(10)\"\n"
            + "    ]\n"
            + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.UnparsedType.of("user-defined");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n" + "    \"type\": \"unparsed\",\n" + "    \"unparsedType\": \"user-defined\"\n" + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));

    type = Types.ExternalType.of("user-defined");
    jsonValue = JsonUtils.objectMapper().writeValueAsString(type);
    expected =
        "{\n" + "    \"type\": \"external\",\n" + "    \"catalogString\": \"user-defined\"\n" + "}";
    Assertions.assertEquals(objectMapper.readTree(expected), objectMapper.readTree(jsonValue));
  }

  @Test
  public void testTypeSerdeCompatibility() throws JsonProcessingException {
    String newPrimitiveType = "\"new_primitive_type\"";
    Type type = objectMapper.readValue(newPrimitiveType, Type.class);
    Assertions.assertEquals(Types.UnparsedType.of("new_primitive_type"), type);

    String newComplexType = "{\"type\": \"new_complex_type\", \"field\": \"value\"}";
    type = objectMapper.readValue(newComplexType, Type.class);
    Assertions.assertEquals(
        Types.UnparsedType.of("{\"type\":\"new_complex_type\",\"field\":\"value\"}"), type);
  }

  @Test
  void testGetLong() throws Exception {
    String jsonException = "{\"property\": \"value\"}";
    JsonNode nodeException = objectMapper.readTree(jsonException);

    Assertions.assertThrows(
        IllegalArgumentException.class, () -> JsonUtils.getLong("property", nodeException));
    String jsonNormal = "{\"property\": 1}";
    JsonNode nodeNormal = objectMapper.readTree(jsonNormal);
    Long result = JsonUtils.getLong("property", nodeNormal);
    assertEquals(1L, result);
  }

  @Test
  void testPartitionDTOSerde() throws JsonProcessingException {
    String[] field1 = {"dt"};
    String[] field2 = {"country"};
    LiteralDTO literal1 =
        LiteralDTO.builder().withDataType(Types.DateType.get()).withValue("2008-08-08").build();
    LiteralDTO literal2 =
        LiteralDTO.builder().withDataType(Types.StringType.get()).withValue("us").build();
    PartitionDTO partition =
        IdentityPartitionDTO.builder()
            .withFieldNames(new String[][] {field1, field2})
            .withValues(new LiteralDTO[] {literal1, literal2})
            .build();
    String jsonValue = JsonUtils.objectMapper().writeValueAsString(partition);

    String expected =
        "{\n"
            + "  \"type\": \"identity\",\n"
            + "  \"fieldNames\": [\n"
            + "    [\n"
            + "      \"dt\"\n"
            + "    ],\n"
            + "    [\n"
            + "      \"country\"\n"
            + "    ]\n"
            + "  ],\n"
            + "  \"values\": [\n"
            + "    {\n"
            + "      \"type\": \"literal\",\n"
            + "      \"dataType\": \"date\",\n"
            + "      \"value\": \"2008-08-08\"\n"
            + "    },\n"
            + "    {\n"
            + "      \"type\": \"literal\",\n"
            + "      \"dataType\": \"string\",\n"
            + "      \"value\": \"us\"\n"
            + "    }\n"
            + "  ]\n"
            + "}";

    Assertions.assertEquals(
        objectMapper.readValue(expected, IdentityPartitionDTO.class),
        objectMapper.readValue(jsonValue, IdentityPartitionDTO.class));

    partition =
        RangePartitionDTO.builder()
            .withName("p0")
            .withUpper(
                LiteralDTO.builder().withDataType(Types.NullType.get()).withValue("null").build())
            .withLower(
                LiteralDTO.builder().withDataType(Types.IntegerType.get()).withValue("6").build())
            .build();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(partition);
    expected =
        "{\n"
            + "  \"type\": \"range\",\n"
            + "  \"name\": \"p0\",\n"
            + "  \"upper\": {\n"
            + "    \"type\": \"literal\",\n"
            + "    \"dataType\": \"null\",\n"
            + "    \"value\": \"null\"\n"
            + "  },\n"
            + "  \"lower\": {\n"
            + "    \"type\": \"literal\",\n"
            + "    \"dataType\": \"integer\",\n"
            + "    \"value\": \"6\"\n"
            + "  }\n"
            + "}";
    Assertions.assertEquals(
        objectMapper.readValue(expected, RangePartitionDTO.class),
        objectMapper.readValue(jsonValue, RangePartitionDTO.class));

    partition =
        ListPartitionDTO.builder()
            .withName("p202204_California")
            .withLists(
                new LiteralDTO[][] {
                  {
                    LiteralDTO.builder()
                        .withDataType(Types.DateType.get())
                        .withValue("2022-04-01")
                        .build(),
                    LiteralDTO.builder()
                        .withDataType(Types.StringType.get())
                        .withValue("Los Angeles")
                        .build()
                  },
                  {
                    LiteralDTO.builder()
                        .withDataType(Types.DateType.get())
                        .withValue("2022-04-01")
                        .build(),
                    LiteralDTO.builder()
                        .withDataType(Types.StringType.get())
                        .withValue("San Francisco")
                        .build()
                  }
                })
            .build();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(partition);
    expected =
        "{\n"
            + "  \"type\": \"list\",\n"
            + "  \"name\": \"p202204_California\",\n"
            + "  \"lists\": [\n"
            + "    [\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"date\",\n"
            + "        \"value\": \"2022-04-01\"\n"
            + "      },\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"string\",\n"
            + "        \"value\": \"Los Angeles\"\n"
            + "      }\n"
            + "    ],\n"
            + "    [\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"date\",\n"
            + "        \"value\": \"2022-04-01\"\n"
            + "      },\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"string\",\n"
            + "        \"value\": \"San Francisco\"\n"
            + "      }\n"
            + "    ]\n"
            + "  ]\n"
            + "}";
    Assertions.assertEquals(
        objectMapper.readValue(expected, ListPartitionDTO.class),
        objectMapper.readValue(jsonValue, ListPartitionDTO.class));
  }

  @Test
  void testPartitionDTOSerdeWithProperties() throws JsonProcessingException {
    Map<String, String> properties = Maps.newLinkedHashMap();
    properties.put("location", "s3://bucket/p0");
    properties.put("format", "parquet");
    LiteralDTO dt =
        LiteralDTO.builder().withDataType(Types.DateType.get()).withValue("2008-08-08").build();
    LiteralDTO country =
        LiteralDTO.builder().withDataType(Types.StringType.get()).withValue("us").build();
    PartitionDTO[] partitions = {
      IdentityPartitionDTO.builder()
          .withName("dt=2008-08-08/country=us")
          .withFieldNames(new String[][] {{"dt"}, {"country"}})
          .withValues(new LiteralDTO[] {dt, country})
          .withProperties(properties)
          .build(),
      ListPartitionDTO.builder()
          .withName("p_us")
          .withLists(new LiteralDTO[][] {{dt, country}})
          .withProperties(properties)
          .build(),
      RangePartitionDTO.builder()
          .withName("p_2008")
          .withUpper(dt)
          .withLower(LiteralDTO.NULL)
          .withProperties(properties)
          .build()
    };

    for (PartitionDTO partition : partitions) {
      String json = objectMapper.writeValueAsString(partition);
      PartitionDTO deserialized = objectMapper.readValue(json, PartitionDTO.class);
      Assertions.assertEquals(partition, deserialized, json);
      Assertions.assertEquals(properties, deserialized.properties(), json);
    }

    JsonNode node =
        objectMapper.readTree(
            "{\"type\":\"list\",\"name\":\"p_us\",\"lists\":[],"
                + "\"properties\":{\"format\":\"orc\",\"owner\":\"etl\"}}");
    PartitionDTO fromJson = objectMapper.treeToValue(node, PartitionDTO.class);
    Assertions.assertEquals(
        ImmutableMap.of("format", "orc", "owner", "etl"), fromJson.properties());
  }

  @Test
  void testPartitionDTOSerdeException() {
    String illegalJson1 =
        "{\n"
            + "  \"type\": \"identity\",\n"
            + "  \"fieldNames\": [\n"
            + "    [\n"
            + "      \"dt\"\n"
            + "    ],\n"
            + "    [\n"
            + "      \"country\"\n"
            + "    ]\n"
            + "  ]\n"
            + "}";
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> objectMapper.readValue(illegalJson1, PartitionDTO.class));
    Assertions.assertTrue(
        exception.getMessage().contains("Identity partition must have array of values"),
        exception.getMessage());

    String illegalJson2 =
        "{\n"
            + "  \"type\": \"list\",\n"
            + "  \"lists\": [\n"
            + "    [\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"date\",\n"
            + "        \"value\": \"2022-04-01\"\n"
            + "      },\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"string\",\n"
            + "        \"value\": \"Los Angeles\"\n"
            + "      }\n"
            + "    ],\n"
            + "    [\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"date\",\n"
            + "        \"value\": \"2022-04-01\"\n"
            + "      },\n"
            + "      {\n"
            + "        \"type\": \"literal\",\n"
            + "        \"dataType\": \"string\",\n"
            + "        \"value\": \"San Francisco\"\n"
            + "      }\n"
            + "    ]\n"
            + "  ]\n"
            + "}";
    exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> objectMapper.readValue(illegalJson2, PartitionDTO.class));
    Assertions.assertTrue(
        exception.getMessage().contains("List partition must have name"), exception.getMessage());

    String illegalJson3 =
        "{\n"
            + "  \"type\": \"range\",\n"
            + "  \"upper\": {\n"
            + "    \"type\": \"literal\",\n"
            + "    \"dataType\": \"null\",\n"
            + "    \"value\": \"null\"\n"
            + "  },\n"
            + "  \"lower\": {\n"
            + "    \"type\": \"literal\",\n"
            + "    \"dataType\": \"integer\",\n"
            + "    \"value\": \"6\"\n"
            + "  }\n"
            + "}";
    exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> objectMapper.readValue(illegalJson3, PartitionDTO.class));
    Assertions.assertTrue(
        exception.getMessage().contains("Range partition must have name"), exception.getMessage());
  }

  @Test
  void testIndexDTOSerde() throws JsonProcessingException {
    Index idx1 =
        IndexDTO.builder()
            .withIndexType(Index.IndexType.UNIQUE_KEY)
            .withName("idx1")
            .withFieldNames(new String[][] {{"col_1"}})
            .build();

    String jsonValue = JsonUtils.objectMapper().writeValueAsString(idx1);

    String expected =
        "{\"indexType\":\"UNIQUE_KEY\",\"name\":\"idx1\",\"fieldNames\":[[\"col_1\"]]}";

    Assertions.assertEquals(
        objectMapper.readValue(expected, IndexDTO.class),
        objectMapper.readValue(jsonValue, IndexDTO.class));

    Index legacyIndex =
        IndexDTO.builder()
            .withIndexType(Index.IndexType.DATA_SKIPPING_USEARCH)
            .withName("idx_legacy_usearch")
            .withFieldNames(new String[][] {{"embedding"}})
            .withProperties(Map.of("clickhouse_type_full", "usearch(cosineDistance)"))
            .build();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(legacyIndex);
    Index legacyRoundTrip = objectMapper.readValue(jsonValue, IndexDTO.class);
    Assertions.assertEquals(Index.IndexType.DATA_SKIPPING_USEARCH, legacyRoundTrip.type());
    Assertions.assertEquals("idx_legacy_usearch", legacyRoundTrip.name());
    Assertions.assertEquals(
        Map.of("clickhouse_type_full", "usearch(cosineDistance)"), legacyRoundTrip.properties());

    Index idx2 =
        IndexDTO.builder()
            .withIndexType(Index.IndexType.PRIMARY_KEY)
            .withName("idx2")
            .withFieldNames(new String[][] {{"col_2"}, {"col_3"}})
            .build();

    jsonValue = JsonUtils.objectMapper().writeValueAsString(idx2);

    expected =
        "{\"indexType\":\"PRIMARY_KEY\",\"name\":\"idx2\",\"fieldNames\":[[\"col_2\"],[\"col_3\"]]}";

    Assertions.assertEquals(
        objectMapper.readValue(expected, IndexDTO.class),
        objectMapper.readValue(jsonValue, IndexDTO.class));

    Index textIndex =
        IndexDTO.builder()
            .withIndexType(Index.IndexType.DATA_SKIPPING_TEXT)
            .withName("idx_text")
            .withFieldNames(new String[][] {{"body"}})
            .withProperties(Map.of("tokenizer", "ngrams", "ngram_size", "3"))
            .build();
    String textJson = JsonUtils.objectMapper().writeValueAsString(textIndex);
    Assertions.assertTrue(textJson.contains("\"indexType\":\"DATA_SKIPPING_TEXT\""));
    Assertions.assertEquals(textIndex, objectMapper.readValue(textJson, IndexDTO.class));

    Index vectorIndex =
        IndexDTO.builder()
            .withIndexType(Index.IndexType.DATA_SKIPPING_VECTOR_SIMILARITY)
            .withName("idx_vector")
            .withFieldNames(new String[][] {{"embedding"}})
            .withProperties(
                Map.of("type", "hnsw", "distance_function", "L2Distance", "dimensions", "3"))
            .build();
    jsonValue = JsonUtils.objectMapper().writeValueAsString(vectorIndex);
    expected =
        "{\"indexType\":\"DATA_SKIPPING_VECTOR_SIMILARITY\",\"name\":\"idx_vector\","
            + "\"fieldNames\":[[\"embedding\"]],\"properties\":{\"dimensions\":\"3\","
            + "\"distance_function\":\"L2Distance\",\"type\":\"hnsw\"}}";
    Assertions.assertEquals(expected, jsonValue);
    Assertions.assertEquals(vectorIndex, objectMapper.readValue(jsonValue, IndexDTO.class));
  }

  @Test
  void testStatisticValueSerde() throws JsonProcessingException {
    String expectJson = "\"1\"";
    String strValue = objectMapper.writeValueAsString(StatisticValues.stringValue("1"));
    Assertions.assertEquals(strValue, expectJson);
    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(strValue, StatisticValue.class));

    expectJson = "1";
    String longValue = objectMapper.writeValueAsString(StatisticValues.longValue(1));
    Assertions.assertEquals(longValue, expectJson);
    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(longValue, StatisticValue.class));

    expectJson = "1.0";
    String doubleValue = objectMapper.writeValueAsString(StatisticValues.doubleValue(1.0));
    Assertions.assertEquals(doubleValue, expectJson);
    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(doubleValue, StatisticValue.class));

    expectJson = "true";
    String booleanValue = objectMapper.writeValueAsString(StatisticValues.booleanValue(true));
    Assertions.assertEquals(booleanValue, "true");
    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(booleanValue, StatisticValue.class));

    expectJson = "[\"1\",\"2\"]";
    String listValue =
        objectMapper.writeValueAsString(
            StatisticValues.listValue(
                Lists.newArrayList(
                    StatisticValues.stringValue("1"), StatisticValues.stringValue("2"))));
    Assertions.assertEquals(listValue, expectJson);
    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(listValue, StatisticValue.class));

    expectJson = "{\"key1\":\"value1\",\"key2\":2}";
    Map<String, StatisticValue<?>> values = Maps.newHashMap();
    values.put("key1", StatisticValues.stringValue("value1"));
    values.put("key2", StatisticValues.longValue(2L));

    String objectValue = objectMapper.writeValueAsString(StatisticValues.objectValue(values));
    Assertions.assertEquals(
        objectValue, expectJson, "Object value serialization should match expected format");

    Assertions.assertEquals(
        objectMapper.readValue(expectJson, StatisticValue.class),
        objectMapper.readValue(objectValue, StatisticValue.class));
  }

  @Test
  void testStatisticValueRejectsOutOfRangeIntegral() throws JsonProcessingException {
    // The 64-bit boundaries themselves must still be accepted.
    Assertions.assertEquals(
        StatisticValues.longValue(Long.MAX_VALUE),
        objectMapper.readValue("9223372036854775807", StatisticValue.class));
    Assertions.assertEquals(
        StatisticValues.longValue(Long.MIN_VALUE),
        objectMapper.readValue("-9223372036854775808", StatisticValue.class));

    // Anything past a boundary has no lossless long representation and must be rejected rather
    // than wrapped around.
    assertRejected("9223372036854775808", INTEGRAL_RANGE_MESSAGE);
    assertRejected("-9223372036854775809", INTEGRAL_RANGE_MESSAGE);
    assertRejected("123456789012345678901234567890", INTEGRAL_RANGE_MESSAGE);
    assertRejected("-123456789012345678901234567890", INTEGRAL_RANGE_MESSAGE);

    // The deserializer reads the whole tree and recurses in plain Java, so an element nested in a
    // list or an object is rejected at the same level as a scalar. This covers those two branches,
    // not Jackson's own nesting - see testStatisticsUpdateRequestRejectsOutOfRangeValue for that.
    assertRejected("[1,123456789012345678901234567890]", INTEGRAL_RANGE_MESSAGE);
    assertRejected("{\"key\":123456789012345678901234567890}", INTEGRAL_RANGE_MESSAGE);
  }

  @Test
  void testStatisticValueRejectsNonFiniteFloatingPoint() {
    // A magnitude beyond the double range is only representable as an infinity, which the
    // serializer writes back out as the JSON string "Infinity" - the value would come back as a
    // string on the next round trip. The message reports the parsed double rather than echoing the
    // literal, because the node Jackson hands us already holds the infinity; assert it in full so
    // that stays visible.
    assertRejected(
        "1.5E400", FLOATING_RANGE_MESSAGE + ", the literal parsed to " + Double.POSITIVE_INFINITY);
    assertRejected(
        "-1.5E400", FLOATING_RANGE_MESSAGE + ", the literal parsed to " + Double.NEGATIVE_INFINITY);
  }

  @Test
  void testStatisticsUpdateRequestRejectsOutOfRangeValue() {
    // The shape the REST layer actually deserializes: the value is Map content, so Jackson wraps
    // the rejection into a JsonMappingException, which the server maps to 400. Use a bare mapper
    // rather than the shared one, because setUp registers a StatisticValue deserializer onto that
    // singleton and the assertion would then hold even without the DTO's @JsonDeserialize
    // annotation. The server's ObjectMapperProvider registers no such module, so the annotation is
    // what has to carry the deserializer here.
    ObjectMapper mapper = new ObjectMapper();
    JsonMappingException e =
        Assertions.assertThrows(
            JsonMappingException.class,
            () ->
                mapper.readValue(
                    "{\"updates\":{\"rowCount\":9223372036854775808}}",
                    StatisticsUpdateRequest.class));

    Assertions.assertInstanceOf(IllegalArgumentException.class, e.getCause());
    Assertions.assertTrue(e.getCause().getMessage().contains(INTEGRAL_RANGE_MESSAGE));
  }

  @Test
  void testStatisticValueRejectsUnsupportedNodeType() {
    // A BINARY node cannot come from JSON text, but convertValue reaches the terminal branch
    // through an embedded-object token. Note that convertValue itself wraps any IOException the
    // deserializer throws into an IllegalArgumentException carrying the same message, so the cause
    // is what distinguishes our own rejection from a laundered checked exception.
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> objectMapper.convertValue(new byte[] {1, 2}, StatisticValue.class));

    Assertions.assertTrue(
        e.getMessage().contains("Don't support json node type BINARY"),
        () -> "Unexpected rejection reason: " + e.getMessage());
    Assertions.assertNull(e.getCause());
  }

  private static void assertRejected(String json, String expectedMessagePart) {
    IllegalArgumentException e =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> objectMapper.readValue(json, StatisticValue.class));

    Assertions.assertTrue(
        e.getMessage().contains(expectedMessagePart),
        () -> "Unexpected rejection reason: " + e.getMessage());
  }
}
