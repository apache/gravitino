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

package org.apache.gravitino.dto.util;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.io.BaseEncoding;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.dto.AuditDTO;
import org.apache.gravitino.dto.job.JobTemplateDTO;
import org.apache.gravitino.dto.job.ShellJobTemplateDTO;
import org.apache.gravitino.dto.job.SparkJobTemplateDTO;
import org.apache.gravitino.dto.policy.PolicyContentDTO;
import org.apache.gravitino.dto.rel.ColumnDTO;
import org.apache.gravitino.dto.rel.expressions.FunctionArg;
import org.apache.gravitino.dto.rel.expressions.LiteralDTO;
import org.apache.gravitino.dto.rel.partitioning.ListPartitioningDTO;
import org.apache.gravitino.dto.rel.partitioning.RangePartitioningDTO;
import org.apache.gravitino.dto.rel.partitions.IdentityPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.ListPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.PartitionDTO;
import org.apache.gravitino.dto.rel.partitions.RangePartitionDTO;
import org.apache.gravitino.job.JobTemplate;
import org.apache.gravitino.job.ShellJobTemplate;
import org.apache.gravitino.job.SparkJobTemplate;
import org.apache.gravitino.json.JsonUtils;
import org.apache.gravitino.policy.AccessControlContent;
import org.apache.gravitino.policy.PolicyContent;
import org.apache.gravitino.policy.PolicyContents;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.expressions.Expression;
import org.apache.gravitino.rel.expressions.literals.Literal;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.expressions.transforms.Transforms;
import org.apache.gravitino.rel.partitions.IdentityPartition;
import org.apache.gravitino.rel.partitions.ListPartition;
import org.apache.gravitino.rel.partitions.Partition;
import org.apache.gravitino.rel.partitions.Partitions;
import org.apache.gravitino.rel.partitions.RangePartition;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestDTOConverters {

  @ParameterizedTest
  @ValueSource(strings = {"4142", "0080ff", ""})
  void testBinaryLiteralBytesUseHex(String hex) {
    byte[] bytes = BaseEncoding.base16().lowerCase().decode(hex);
    LiteralDTO dto =
        (LiteralDTO) DTOConverters.toFunctionArg(Literals.of(bytes, Types.BinaryType.get()));
    Assertions.assertEquals(Types.BinaryType.get(), dto.dataType());
    Assertions.assertEquals("0x" + hex, dto.value());
    Assertions.assertArrayEquals(
        bytes, (byte[]) ((Literal<?>) DTOConverters.fromFunctionArg(dto)).value());
  }

  @Test
  void testGeneratedColumnRoundTrip() throws Exception {
    ColumnDTO computed =
        ColumnDTO.builder()
            .withName("computed")
            .withDataType(Types.IntegerType.get())
            .withGenerated(true)
            .build();
    String json = JsonUtils.objectMapper().writeValueAsString(DTOConverters.toDTO(computed));
    Assertions.assertTrue(JsonUtils.objectMapper().readValue(json, ColumnDTO.class).generated());
    Assertions.assertFalse(json.contains("defaultValue"));
    Column ordinary = Column.of("ordinary", Types.IntegerType.get());
    Assertions.assertFalse(
        JsonUtils.objectMapper()
            .writeValueAsString(DTOConverters.toDTO(ordinary))
            .contains("generated"));

    ColumnDTO computedWithDefault =
        ColumnDTO.builder()
            .withName("computed_with_default")
            .withDataType(Types.IntegerType.get())
            .withGenerated(true)
            .withDefaultValue(
                LiteralDTO.builder().withDataType(Types.IntegerType.get()).withValue("1").build())
            .build();
    Assertions.assertTrue(DTOConverters.fromDTO(computedWithDefault).generated());
    IllegalArgumentException error =
        Assertions.assertThrows(IllegalArgumentException.class, computedWithDefault::validate);
    Assertions.assertTrue(error.getMessage().contains("computed_with_default"));
    Assertions.assertTrue(error.getMessage().contains("read-only"));
  }

  @Test
  void testBinaryOrFixedLiteralKeepsUnprefixedWireValue() {
    LiteralDTO unprefixedBinary =
        LiteralDTO.builder().withDataType(Types.BinaryType.get()).withValue("AB").build();
    Literal<?> binaryLiteral = (Literal<?>) DTOConverters.fromFunctionArg(unprefixedBinary);
    Assertions.assertEquals(Types.BinaryType.get(), binaryLiteral.dataType());
    Assertions.assertEquals("AB", binaryLiteral.value());

    LiteralDTO unprefixedFixed =
        LiteralDTO.builder().withDataType(Types.FixedType.of(3)).withValue("legacy").build();
    Literal<?> fixedLiteral = (Literal<?>) DTOConverters.fromFunctionArg(unprefixedFixed);
    Assertions.assertEquals(Types.FixedType.of(3), fixedLiteral.dataType());
    Assertions.assertEquals("legacy", fixedLiteral.value());

    // byte[] still round-trips through the 0x wire form.
    Assertions.assertEquals(
        "legacy",
        ((LiteralDTO) DTOConverters.toFunctionArg(Literals.of("legacy", Types.BinaryType.get())))
            .value());
  }

  @Test
  void testIdentityPartitionDTOConvert() {

    // given
    String[] field1 = {"dt"};
    String[] field2 = {"country"};
    LiteralDTO literal1 =
        LiteralDTO.builder().withDataType(Types.DateType.get()).withValue("2008-08-08").build();
    LiteralDTO literal2 =
        LiteralDTO.builder().withDataType(Types.StringType.get()).withValue("us").build();
    String[][] fieldNames = {field1, field2};
    LiteralDTO[] values = {literal1, literal2};
    Literal<?>[] expectedValues = {
      (Literal<?>) DTOConverters.fromFunctionArg(literal1),
      (Literal<?>) DTOConverters.fromFunctionArg(literal2)
    };

    Map<String, String> properties = Collections.singletonMap("key", "value");
    PartitionDTO identityPartitionDTO =
        IdentityPartitionDTO.builder()
            .withFieldNames(fieldNames)
            .withName("IdentityPartition")
            .withValues(values)
            .withProperties(properties)
            .build();
    // when
    IdentityPartition identityPartition =
        (IdentityPartition) DTOConverters.fromDTO(identityPartitionDTO);

    // then
    Assertions.assertTrue(Arrays.equals(fieldNames, identityPartition.fieldNames()));
    Assertions.assertEquals("IdentityPartition", identityPartition.name());
    Assertions.assertTrue(Arrays.equals(expectedValues, identityPartition.values()));
    Assertions.assertEquals(properties, identityPartition.properties());
  }

  @Test
  void testRangePartitionDTOConvert() {

    // given
    LiteralDTO lower =
        LiteralDTO.builder().withDataType(Types.DateType.get()).withValue("2008-08-08").build();
    LiteralDTO upper =
        LiteralDTO.builder().withDataType(Types.StringType.get()).withValue("us").build();
    Literal<?> expectedLower = (Literal<?>) DTOConverters.fromFunctionArg(lower);
    Literal<?> expectedUpper = (Literal<?>) DTOConverters.fromFunctionArg(upper);

    Map<String, String> properties = Collections.singletonMap("key", "value");
    PartitionDTO rangePartitionDTO =
        RangePartitionDTO.builder()
            .withName("RangePartition")
            .withLower(lower)
            .withProperties(properties)
            .withUpper(upper)
            .build();
    // when
    RangePartition rangePartition = (RangePartition) DTOConverters.fromDTO(rangePartitionDTO);

    // then
    Assertions.assertEquals("RangePartition", rangePartition.name());
    Assertions.assertEquals(expectedLower, rangePartition.lower());
    Assertions.assertEquals(expectedUpper, rangePartition.upper());
    Assertions.assertEquals(properties, rangePartition.properties());
  }

  @Test
  void testListPartitionDTOConvert() {

    // given
    LiteralDTO literal1 =
        LiteralDTO.builder().withDataType(Types.DateType.get()).withValue("2008-08-08").build();
    LiteralDTO literal2 =
        LiteralDTO.builder().withDataType(Types.StringType.get()).withValue("us").build();

    Map<String, String> properties = Collections.singletonMap("key", "value");
    LiteralDTO[][] literalDTOs = {new LiteralDTO[] {literal1}, new LiteralDTO[] {literal2}};
    Literal<?>[][] expectedValues = {
      new Literal<?>[] {(Literal<?>) DTOConverters.fromFunctionArg(literal1)},
      new Literal<?>[] {(Literal<?>) DTOConverters.fromFunctionArg(literal2)}
    };
    ListPartitionDTO listPartitionDTO =
        ListPartitionDTO.builder()
            .withName("ListPartition")
            .withLists(literalDTOs)
            .withProperties(properties)
            .build();

    // when
    ListPartition listPartition = (ListPartition) DTOConverters.fromDTO(listPartitionDTO);

    // then
    Assertions.assertEquals("ListPartition", listPartition.name());
    Assertions.assertTrue(Arrays.deepEquals(expectedValues, listPartition.lists()));
    Assertions.assertEquals(properties, listPartition.properties());
  }

  @Test
  void testIdentityPartitionConvert() {

    // given
    String[] field1 = {"dt"};
    String[] field2 = {"country"};
    Literal<?> literal1 = Literals.stringLiteral("2008-08-08");
    Literal<?> literal2 = Literals.stringLiteral("us");

    String[][] fieldNames = {field1, field2};
    Literal<?>[] values = {literal1, literal2};

    Map<String, String> properties = Collections.singletonMap("key", "value");
    Partition identityPartition = Partitions.identity("identity", fieldNames, values, properties);

    // when
    IdentityPartitionDTO partitionDTO =
        (IdentityPartitionDTO) DTOConverters.toDTO(identityPartition);

    // then
    Assertions.assertEquals("identity", partitionDTO.name());
    Assertions.assertEquals(PartitionDTO.Type.IDENTITY, partitionDTO.type());
    Assertions.assertTrue(Arrays.equals(fieldNames, partitionDTO.fieldNames()));
    Assertions.assertEquals(properties, partitionDTO.properties());
  }

  @Test
  void testRangePartitionConvert() {

    // given
    Literal<?> lower = Literals.stringLiteral("2008-08-08");
    Literal<?> upper = Literals.stringLiteral("us");

    Map<String, String> properties = Collections.singletonMap("key", "value");
    Partition identityPartition = Partitions.range("range", upper, lower, properties);

    // when
    RangePartitionDTO rangePartitionDTO =
        (RangePartitionDTO) DTOConverters.toDTO(identityPartition);

    // then
    Assertions.assertEquals("range", rangePartitionDTO.name());
    Assertions.assertEquals(PartitionDTO.Type.RANGE, rangePartitionDTO.type());
    Assertions.assertEquals(lower.dataType(), rangePartitionDTO.lower().dataType());
    Assertions.assertEquals(upper.dataType(), rangePartitionDTO.upper().dataType());
    Assertions.assertEquals(properties, rangePartitionDTO.properties());
  }

  @Test
  void testListPartitionConvert() {

    // given
    Literal<?> lower = Literals.stringLiteral(Types.StringType.get().simpleString());
    Literal<?> upper = Literals.booleanLiteral(Boolean.FALSE);

    Literal<?>[][] values = {new Literal[] {lower}, new Literal[] {upper}};

    Map<String, String> properties = Collections.singletonMap("key", "value");
    Partition identityPartition = Partitions.list("list", values, properties);

    // when
    ListPartitionDTO listPartitionDTO = (ListPartitionDTO) DTOConverters.toDTO(identityPartition);

    // then
    Assertions.assertEquals("list", listPartitionDTO.name());
    Assertions.assertEquals(PartitionDTO.Type.LIST, listPartitionDTO.type());
    Assertions.assertEquals(values.length, listPartitionDTO.lists().length);
    Assertions.assertEquals(properties, listPartitionDTO.properties());
  }

  @Test
  void testPartitionDTOConvert() {
    Literal<?> lower = Literals.stringLiteral("2008-08-08");
    Literal<?> upper = Literals.stringLiteral("us");
    Map<String, String> properties = Collections.singletonMap("key", "value");
    RangePartition rangePartition = Partitions.range("range", upper, lower, properties);
    Transform rangeTransform =
        Transforms.range(new String[] {"col1"}, new RangePartition[] {rangePartition});

    RangePartitioningDTO rangePartitioning =
        (RangePartitioningDTO) DTOConverters.toDTO(rangeTransform);
    String[] rangePartitionFieldName = rangePartitioning.fieldName();
    RangePartitionDTO[] rangePartitionAssignments = rangePartitioning.assignments();

    Assertions.assertEquals("col1", rangePartitionFieldName[0]);
    Assertions.assertEquals(lower.dataType(), rangePartitionAssignments[0].lower().dataType());
    Assertions.assertEquals("2008-08-08", rangePartitionAssignments[0].lower().value());
    Assertions.assertEquals(upper.dataType(), rangePartitionAssignments[0].upper().dataType());
    Assertions.assertEquals("us", rangePartitionAssignments[0].upper().value());
    Assertions.assertEquals(properties, rangePartitionAssignments[0].properties());

    Literal<?> value = Literals.stringLiteral(Types.StringType.get().simpleString());
    Literal<?>[][] values = {new Literal[] {value}};
    ListPartition listPartition = Partitions.list("list", values, properties);
    Transform listTransform =
        Transforms.list(new String[][] {{"col2"}}, new ListPartition[] {listPartition});
    ListPartitioningDTO listPartitioning = (ListPartitioningDTO) DTOConverters.toDTO(listTransform);
    String[][] listPartitionFieldNames = listPartitioning.fieldNames();
    ListPartitionDTO[] listPartitionAssignments = listPartitioning.assignments();

    Assertions.assertEquals("col2", listPartitionFieldNames[0][0]);
    Assertions.assertEquals(value.dataType(), listPartitionAssignments[0].lists()[0][0].dataType());
    Assertions.assertEquals(
        Types.StringType.get().simpleString(), listPartitionAssignments[0].lists()[0][0].value());
    Assertions.assertEquals(properties, listPartitionAssignments[0].properties());
  }

  @Test
  void testJobTemplateToDTOConvertsShellJobTemplate() {

    // given
    JobTemplate shellJobTemplate =
        ShellJobTemplate.builder()
            .withName("shell-job-template")
            .withComment("This is a shell job template")
            .withExecutable("/bin/echo")
            .withArguments(Lists.newArrayList("Hello, World!"))
            .withEnvironments(ImmutableMap.of("ENV_VAR", "value"))
            .withScripts(Lists.newArrayList("/path/to/script.sh"))
            .build();
    AuditDTO audit = AuditDTO.builder().withCreator("test").withCreateTime(Instant.now()).build();

    // when
    JobTemplateDTO jobTemplateDTO = DTOConverters.toDTO(shellJobTemplate, audit);

    // then
    Assertions.assertInstanceOf(ShellJobTemplateDTO.class, jobTemplateDTO);
    Assertions.assertEquals(JobTemplate.JobType.SHELL, jobTemplateDTO.jobType());
    Assertions.assertEquals(shellJobTemplate.name(), jobTemplateDTO.name());
    Assertions.assertEquals(shellJobTemplate.comment(), jobTemplateDTO.comment());
    Assertions.assertEquals(shellJobTemplate.executable(), jobTemplateDTO.executable());
    Assertions.assertEquals(shellJobTemplate.arguments(), jobTemplateDTO.arguments());
    Assertions.assertEquals(shellJobTemplate.environments(), jobTemplateDTO.environments());
    Assertions.assertEquals(shellJobTemplate.customFields(), jobTemplateDTO.customFields());
    Assertions.assertEquals(
        ((ShellJobTemplate) shellJobTemplate).scripts(),
        ((ShellJobTemplateDTO) jobTemplateDTO).scripts());
    Assertions.assertEquals(audit, jobTemplateDTO.audit());

    // Round-tripping back through fromDTO must reproduce the original template.
    Assertions.assertEquals(shellJobTemplate, DTOConverters.fromDTO(jobTemplateDTO));
  }

  @Test
  void testJobTemplateToDTOConvertsSparkJobTemplate() {

    // given
    JobTemplate sparkJobTemplate =
        SparkJobTemplate.builder()
            .withName("spark-job-template")
            .withComment("This is a spark job template")
            .withExecutable("/path/to/spark-demo.jar")
            .withClassName("org.example.SparkDemo")
            .withArguments(
                Lists.newArrayList("--input", "/path/to/input", "--output", "/path/to/output"))
            .withEnvironments(ImmutableMap.of("SPARK_ENV_VAR", "value"))
            .withConfigs(ImmutableMap.of("spark.executor.memory", "2g"))
            .withJars(Lists.newArrayList("/path/to/dependency.jar"))
            .withFiles(Lists.newArrayList("/path/to/config.yaml"))
            .withArchives(Lists.newArrayList("/path/to/archive.zip"))
            .build();
    AuditDTO audit = AuditDTO.builder().withCreator("test").withCreateTime(Instant.now()).build();

    // when
    JobTemplateDTO jobTemplateDTO = DTOConverters.toDTO(sparkJobTemplate, audit);

    // then
    Assertions.assertInstanceOf(SparkJobTemplateDTO.class, jobTemplateDTO);
    Assertions.assertEquals(JobTemplate.JobType.SPARK, jobTemplateDTO.jobType());
    Assertions.assertEquals(sparkJobTemplate.name(), jobTemplateDTO.name());
    Assertions.assertEquals(sparkJobTemplate.comment(), jobTemplateDTO.comment());
    Assertions.assertEquals(sparkJobTemplate.executable(), jobTemplateDTO.executable());
    Assertions.assertEquals(sparkJobTemplate.arguments(), jobTemplateDTO.arguments());
    Assertions.assertEquals(sparkJobTemplate.environments(), jobTemplateDTO.environments());
    Assertions.assertEquals(sparkJobTemplate.customFields(), jobTemplateDTO.customFields());
    SparkJobTemplate expectedSpark = (SparkJobTemplate) sparkJobTemplate;
    SparkJobTemplateDTO actualSparkDTO = (SparkJobTemplateDTO) jobTemplateDTO;
    Assertions.assertEquals(expectedSpark.className(), actualSparkDTO.className());
    Assertions.assertEquals(expectedSpark.jars(), actualSparkDTO.jars());
    Assertions.assertEquals(expectedSpark.files(), actualSparkDTO.files());
    Assertions.assertEquals(expectedSpark.archives(), actualSparkDTO.archives());
    Assertions.assertEquals(expectedSpark.configs(), actualSparkDTO.configs());
    Assertions.assertEquals(audit, jobTemplateDTO.audit());

    // Round-tripping back through fromDTO must reproduce the original template.
    Assertions.assertEquals(sparkJobTemplate, DTOConverters.fromDTO(jobTemplateDTO));
  }

  @Test
  public void testFromRuntimeJobTemplateJsonNull() {
    Assertions.assertNull(DTOConverters.fromRuntimeJobTemplateJson(null, "job-1"));
  }

  @Test
  public void testFromRuntimeJobTemplateJson() {
    String runtimeJobTemplateJson =
        "{\"jobType\":\"shell\",\"name\":\"shell_template_1\",\"executable\":\"/bin/echo\"}";
    JobTemplateDTO jobTemplateDTO =
        DTOConverters.fromRuntimeJobTemplateJson(runtimeJobTemplateJson, "job-1");
    Assertions.assertInstanceOf(ShellJobTemplateDTO.class, jobTemplateDTO);
    Assertions.assertEquals("shell_template_1", jobTemplateDTO.name());
    Assertions.assertEquals("/bin/echo", ((ShellJobTemplateDTO) jobTemplateDTO).executable());
  }

  @Test
  public void testFromRuntimeJobTemplateJsonMalformedMessageOmitsRawContent() {
    // The message must name the job (for debugging which row is affected) but must not echo the
    // raw stored content - the resolved template can carry sensitive values (env vars, custom
    // fields, credentials substituted from jobConf), and untrusted content in a log/exception
    // message is also a log-injection risk.
    String malformedJson = "{not-valid-json";
    RuntimeException exception =
        Assertions.assertThrows(
            RuntimeException.class,
            () -> DTOConverters.fromRuntimeJobTemplateJson(malformedJson, "job-1"));
    Assertions.assertTrue(exception.getMessage().contains("job-1"));
    Assertions.assertFalse(exception.getMessage().contains(malformedJson));
  }

  @Test
  public void testAccessControlPolicyContentConvert() {
    PolicyContent content =
        PolicyContents.accessControl(
            ImmutableList.of(Privilege.Name.SELECT_TABLE, Privilege.Name.READ_FILESET),
            ImmutableList.of("analyst"));

    PolicyContentDTO contentDTO = DTOConverters.toDTO(content);
    Assertions.assertInstanceOf(PolicyContentDTO.AccessControlContentDTO.class, contentDTO);

    PolicyContentDTO.AccessControlContentDTO accessControlContentDTO =
        (PolicyContentDTO.AccessControlContentDTO) contentDTO;
    Assertions.assertEquals(
        ImmutableList.of(Privilege.Name.SELECT_TABLE, Privilege.Name.READ_FILESET),
        accessControlContentDTO.privileges());
    Assertions.assertEquals(ImmutableList.of("analyst"), accessControlContentDTO.applicableRoles());

    PolicyContent roundTripped = DTOConverters.fromDTO(contentDTO);
    Assertions.assertInstanceOf(AccessControlContent.class, roundTripped);
    Assertions.assertEquals(content, roundTripped);
  }

  @Test
  void testBinaryAndFixedLiteralsUseHexEncoding() throws Exception {
    byte[] bytes = new byte[] {1, 2, 3};
    Expression binaryLiteral = Literals.of(bytes, Types.BinaryType.get());
    Expression fixedLiteral = Literals.of(bytes, Types.FixedType.of(3));

    FunctionArg binaryArg = DTOConverters.toFunctionArg(binaryLiteral);
    FunctionArg fixedArg = DTOConverters.toFunctionArg(fixedLiteral);
    Assertions.assertInstanceOf(LiteralDTO.class, binaryArg);
    Assertions.assertInstanceOf(LiteralDTO.class, fixedArg);
    // Wire format: 0x + lowercase hex (#14609); reversible encoding of Iceberg-style bytes.
    Assertions.assertEquals("0x010203", ((LiteralDTO) binaryArg).value());
    Assertions.assertEquals("0x010203", ((LiteralDTO) fixedArg).value());
    Assertions.assertFalse(((LiteralDTO) binaryArg).value().contains("[B@"));

    Literal<?> roundTripBinary = (Literal<?>) DTOConverters.fromFunctionArg(binaryArg);
    Literal<?> roundTripFixed = (Literal<?>) DTOConverters.fromFunctionArg(fixedArg);
    Assertions.assertArrayEquals(bytes, (byte[]) roundTripBinary.value());
    Assertions.assertArrayEquals(bytes, (byte[]) roundTripFixed.value());

    // Uppercase hex after 0x must also parse.
    byte[] mixedCaseBytes = new byte[] {0x0a, 0x1b, (byte) 0x2c};
    LiteralDTO uppercase =
        LiteralDTO.builder().withDataType(Types.BinaryType.get()).withValue("0x0A1B2C").build();
    Assertions.assertArrayEquals(
        mixedCaseBytes, (byte[]) ((Literal<?>) DTOConverters.fromFunctionArg(uppercase)).value());

    ColumnDTO viaConverters =
        DTOConverters.toDTO(
            Column.of(
                "bin_col", Types.BinaryType.get(), null, true, false, binaryLiteral, fixedLiteral));
    String json = JsonUtils.objectMapper().writeValueAsString(viaConverters);
    Assertions.assertTrue(json.contains("\"0x010203\""));
    Assertions.assertFalse(json.contains("[B@"));
    ColumnDTO deser = JsonUtils.objectMapper().readValue(json, ColumnDTO.class);
    Assertions.assertEquals("0x010203", ((LiteralDTO) deser.defaultValue()).value());
    Assertions.assertEquals("0x010203", ((LiteralDTO) deser.initialDefaultValue()).value());
  }
}
