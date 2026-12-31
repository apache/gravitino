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

package org.apache.gravitino.policy;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.authorization.Privilege;
import org.apache.gravitino.authorization.Privileges;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class TestPolicyContents {

  @Test
  void testIcebergCompactionContentUsesDefaults() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();

    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES, content.targetFileSizeBytes());
    Assertions.assertEquals(IcebergDataCompactionContent.DEFAULT_TOLERANCE, content.tolerance());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
        content.rules().get("minDataFileMse"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
        content.rules().get("minDeleteFileNumber"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_INPUT_FILES, content.minInputFiles());
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_MIN_INPUT_FILES, content.rules().get("minInputFiles"));
    Assertions.assertEquals(1L, content.rules().get("dataFileMseWeight"));
    Assertions.assertEquals(100L, content.rules().get("deleteFileNumberWeight"));
    Assertions.assertEquals(50L, content.rules().get("max-partition-num"));
    Assertions.assertEquals("binpack", content.rules().get("rewriteStrategy"));
    Assertions.assertEquals("", content.rules().get("sortOrder"));
    Assertions.assertEquals(
        Long.toString(IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES),
        content.rules().get("job.options.target-file-size-bytes"));
    Assertions.assertNull(content.rules().get("job.options.min-input-files"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        content.rules().get("job.options.delete-file-threshold"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES,
        content.rules().get("job.options.remove-dangling-deletes"));
    Assertions.assertEquals(
        Long.toString(IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES),
        content.rewriteOptions().get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testIcebergCompactionContentDerivesMinDataFileMseFromTargetAndTolerance() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                268435456L,
                0.2D,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                null);

    Assertions.assertEquals(268435456L, content.targetFileSizeBytes());
    Assertions.assertEquals(0.2D, content.tolerance());
    Assertions.assertEquals(
        IcebergDataCompactionContent.computeMinDataFileMse(268435456L, 0.2D),
        content.minDataFileMse());
    Assertions.assertEquals(
        (long) (IcebergDataCompactionContent.DEFAULT_MIN_FILE_SIZE_RATIO * 268435456L),
        IcebergDataCompactionContent.defaultMinFileSizeBytes(268435456L));
    Assertions.assertEquals(
        (long) (IcebergDataCompactionContent.DEFAULT_MAX_FILE_SIZE_RATIO * 268435456L),
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(268435456L));
    Assertions.assertEquals(
        100663296L,
        IcebergDataCompactionContent.defaultMinFileSizeBytes(
            IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES));
    Assertions.assertEquals(
        241591910L,
        IcebergDataCompactionContent.defaultMaxFileSizeBytes(
            IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES));
    Assertions.assertEquals(
        "268435456",
        content.rewriteOptions().get(IcebergDataCompactionContent.TARGET_FILE_SIZE_OPTION));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testIcebergCompactionContentRejectsMismatchedRewriteTarget() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                134217728L,
                0.15D,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                mapOf("target-file-size-bytes", "1048576"));

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("targetFileSizeBytes"));
  }

  @Test
  void testIcebergCompactionContentFillsDeleteFileThresholdWhenOmitted() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf("min-input-files", "2"));

    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        content.rewriteOptions().get(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        content.rules().get("job.options.delete-file-threshold"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES,
        content.rewriteOptions().get(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES,
        content.rules().get("job.options.remove-dangling-deletes"));
  }

  @Test
  void testIcebergCompactionContentPreservesExplicitRemoveDanglingDeletes() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION, "false"));

    Assertions.assertEquals(
        "false",
        content.rewriteOptions().get(IcebergDataCompactionContent.REMOVE_DANGLING_DELETES_OPTION));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        content.rewriteOptions().get(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
  }

  @Test
  void testIcebergCompactionContentPreservesExplicitDeleteFileThreshold() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION, "5"));

    Assertions.assertEquals(
        "5",
        content.rewriteOptions().get(IcebergDataCompactionContent.DELETE_FILE_THRESHOLD_OPTION));
  }

  @Test
  void testIcebergCompactionContentGeneratesOptimizerFields() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                1048576L,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf("target-file-size-bytes", "1048576", "min-input-files", "2"));

    Assertions.assertEquals("iceberg-data-compaction", content.properties().get("strategy.type"));
    Assertions.assertEquals(
        "builtin-iceberg-rewrite-data-files", content.properties().get("job.template-name"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.computeMinDataFileMse(
            1048576L, IcebergDataCompactionContent.DEFAULT_TOLERANCE),
        content.rules().get("minDataFileMse"));
    Assertions.assertEquals(1L, content.rules().get("minDeleteFileNumber"));
    Assertions.assertEquals(2L, content.rules().get("minInputFiles"));
    Assertions.assertEquals(1L, content.rules().get("dataFileMseWeight"));
    Assertions.assertEquals(100L, content.rules().get("deleteFileNumberWeight"));
    Assertions.assertEquals(50L, content.rules().get("max-partition-num"));
    Assertions.assertEquals(
        "(custom-data-file-mse >= minDataFileMse && (custom-rewrite-file-number >= minInputFiles"
            + " || custom-rewrite-total-size > targetFileSizeBytes))"
            + " || custom-delete-file-number >= minDeleteFileNumber",
        content.rules().get("trigger-expr"));
    Assertions.assertEquals(
        "custom-data-file-mse * dataFileMseWeight"
            + " + custom-delete-file-number * deleteFileNumberWeight",
        content.rules().get("score-expr"));
    Assertions.assertEquals("1048576", content.rules().get("job.options.target-file-size-bytes"));
    Assertions.assertEquals("2", content.rules().get("job.options.min-input-files"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_THRESHOLD,
        content.rules().get("job.options.delete-file-threshold"));
    Assertions.assertEquals(
        IcebergDataCompactionContent.DEFAULT_REMOVE_DANGLING_DELETES,
        content.rules().get("job.options.remove-dangling-deletes"));
    Assertions.assertEquals("binpack", content.rules().get("rewriteStrategy"));
    Assertions.assertEquals("", content.rules().get("sortOrder"));
    Assertions.assertEquals(
        ImmutableSet.of(
            MetadataObject.Type.CATALOG, MetadataObject.Type.SCHEMA, MetadataObject.Type.TABLE),
        content.supportedObjectTypes());
  }

  @Test
  void testIcebergCompactionContentSupportsCustomWeights() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                1048576L,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                3L,
                200L,
                88L,
                mapOf("target-file-size-bytes", "1048576", "min-input-files", "2"));

    Assertions.assertEquals(3L, content.rules().get("dataFileMseWeight"));
    Assertions.assertEquals(200L, content.rules().get("deleteFileNumberWeight"));
    Assertions.assertEquals(88L, content.rules().get("max-partition-num"));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testIcebergCompactionContentSupportsSortStrategy() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                1L,
                100L,
                50L,
                "sort",
                "zorder(c1,c2)",
                mapOf("min-input-files", "5"));

    Assertions.assertEquals("sort", content.rewriteStrategy());
    Assertions.assertEquals("zorder(c1,c2)", content.sortOrder());
    Assertions.assertEquals("sort", content.rules().get("rewriteStrategy"));
    Assertions.assertEquals("zorder(c1,c2)", content.rules().get("sortOrder"));
    Assertions.assertEquals("5", content.rules().get("job.options.min-input-files"));
    Assertions.assertEquals(5L, content.rules().get("minInputFiles"));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testIcebergCompactionContentRejectsSortWithoutSortOrder() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                1L,
                100L,
                50L,
                "sort",
                "",
                Map.of());

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("sortOrder"));
  }

  @Test
  void testIcebergCompactionContentRejectsBinpackWithSortOrder() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                1L,
                100L,
                50L,
                "binpack",
                "zorder(c1)",
                Map.of());

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("sortOrder must be empty"));
  }

  @Test
  void testIcebergCompactionContentRejectsUnsupportedStrategy() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                1L,
                100L,
                50L,
                "unknown",
                "",
                Map.of());

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("rewriteStrategy"));
  }

  @Test
  void testIcebergCompactionContentRejectsInvalidRewriteOptionKey() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf("job.options.target-file-size-bytes", "1048576"));

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("must not start with"));
  }

  @Test
  void testIcebergCompactionContentRejectsInvalidMaxPartitionNum() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                2L,
                10L,
                0L,
                Map.of());

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("maxPartitionNum"));
  }

  @Test
  void testIcebergCompactionContentRejectsUnknownOrInvalidRewriteOptions() {
    IllegalArgumentException unknown =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        1L,
                        mapOf("no-such-option", "x"))
                    .validate());
    Assertions.assertTrue(unknown.getMessage().contains("no-such-option"));

    IllegalArgumentException negative =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        1L,
                        mapOf("target-file-size-bytes", "-1"))
                    .validate());
    Assertions.assertTrue(negative.getMessage().contains("target-file-size-bytes"));

    IllegalArgumentException notBool =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        1L,
                        mapOf("rewrite-all", "yes"))
                    .validate());
    Assertions.assertTrue(notBool.getMessage().contains("rewrite-all"));

    IllegalArgumentException minInputFiles =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        1L,
                        mapOf("min-input-files", "1"))
                    .validate());
    Assertions.assertTrue(minInputFiles.getMessage().contains("minInputFiles"));
  }

  @Test
  void testIcebergCompactionContentRewriteAllForcesTrigger() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                1L,
                mapOf(IcebergDataCompactionContent.REWRITE_ALL_OPTION, "true"));

    Assertions.assertEquals("true", content.rules().get("trigger-expr"));
    Assertions.assertEquals("true", content.rules().get("job.options.rewrite-all"));
    Assertions.assertDoesNotThrow(content::validate);
  }

  @Test
  void testIcebergCompactionContentRejectsRewriteOptionsThatFailEveryRun() {
    long defaultTarget = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    assertRewriteOptionsRejected(
        defaultTarget, mapOf("delete-ratio-threshold", "0"), "delete-ratio-threshold");
    // The default max is (long) (1.8 * 1), which leaves no room above the target.
    assertRewriteOptionsRejected(1L, ImmutableMap.of(), "max-file-size-bytes");
    assertRewriteOptionsRejected(
        defaultTarget, mapOf("min-file-size-bytes", "9223372036854775807"), "min-file-size-bytes");
    assertRewriteOptionsRejected(
        defaultTarget, mapOf("max-file-size-bytes", "1"), "max-file-size-bytes");
    assertRewriteOptionsRejected(
        100L,
        mapOf("min-file-size-bytes", "100", "max-file-size-bytes", "101"),
        "min-file-size-bytes");
    // Omitted targetFileSizeBytes means 128 MiB, which these sizes don't surround.
    assertRewriteOptionsRejected(
        defaultTarget,
        mapOf("min-file-size-bytes", "100", "max-file-size-bytes", "102"),
        "max-file-size-bytes");

    Assertions.assertDoesNotThrow(
        () ->
            compactionWithRewriteOptions(
                    101L, mapOf("min-file-size-bytes", "100", "max-file-size-bytes", "102"))
                .validate());
    Assertions.assertDoesNotThrow(
        () ->
            compactionWithRewriteOptions(
                    1048576L,
                    ImmutableMap.of(
                        "delete-ratio-threshold",
                        "0.3",
                        "target-file-size-bytes",
                        "1048576",
                        "min-file-size-bytes",
                        "786432",
                        "max-file-size-bytes",
                        "1887436"))
                .validate());
  }

  @Test
  void testOfRejectsNegativeMinIntervalMsOnExecutableContent() {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                    IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                    IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                    IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                    IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                    IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                    IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                    IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
                    IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
                    null,
                    null,
                    null,
                    null,
                    -1L,
                    null,
                    null));
    Assertions.assertTrue(exception.getMessage().contains("minIntervalMs"));
  }

  @Test
  void testExecutionPeersOnlyOnExecutablePolicyContent() {
    Assertions.assertInstanceOf(
        ExecutablePolicyContent.class, PolicyContents.icebergDataCompaction());
    Assertions.assertInstanceOf(
        ExecutablePolicyContent.class, PolicyContents.icebergOrphanFileRemoval());
    Assertions.assertFalse(
        PolicyContents.custom(
                ImmutableMap.of("rule", "v"), ImmutableSet.of(MetadataObject.Type.TABLE), null)
            instanceof ExecutablePolicyContent);
  }

  @Test
  void testCustomContentRejectsNullSupportedObjectTypes() {
    Set<MetadataObject.Type> types = new HashSet<>();
    types.add(MetadataObject.Type.TABLE);
    types.add(null);

    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> PolicyContents.custom(ImmutableMap.of("rule", "v"), types, null));
    Assertions.assertEquals("supportedObjectTypes cannot contain null", exception.getMessage());
  }

  @Test
  void testValidateAcceptsBuiltInContentsWithoutExecutionPeers() {
    Assertions.assertDoesNotThrow(() -> PolicyContents.icebergDataCompaction().validate());
    Assertions.assertDoesNotThrow(() -> PolicyContents.icebergOrphanFileRemoval().validate());
    Assertions.assertDoesNotThrow(
        () ->
            PolicyContents.custom(
                    ImmutableMap.of("rule", "v"), ImmutableSet.of(MetadataObject.Type.TABLE), null)
                .validate());
  }

  @Test
  void testOrphanFileRemovalRejectsCommitTrigger() {
    PolicyContent content =
        PolicyContents.icebergOrphanFileRemoval(
            IcebergOrphanFileRemovalContent.DEFAULT_OLDER_THAN_DAYS,
            null,
            IcebergOrphanFileRemovalContent.DEFAULT_DRY_RUN,
            null,
            null,
            true,
            null,
            null,
            null);

    IllegalArgumentException exception =
        Assertions.assertThrows(IllegalArgumentException.class, content::validate);
    Assertions.assertTrue(exception.getMessage().contains("commitTrigger"));
  }

  @Test
  void testAccessControlContent() {
    AccessControlContent content =
        (AccessControlContent)
            PolicyContents.accessControl(
                Arrays.asList(Privilege.Name.SELECT_TABLE, Privilege.Name.MODIFY_TABLE),
                Arrays.asList("analyst", "data_engineer"));

    Assertions.assertDoesNotThrow(content::validate);
    Assertions.assertEquals(
        Arrays.asList(Privilege.Name.SELECT_TABLE, Privilege.Name.MODIFY_TABLE),
        content.privileges());
    Assertions.assertEquals(Arrays.asList("analyst", "data_engineer"), content.applicableRoles());
    Assertions.assertEquals(
        Arrays.asList("SELECT_TABLE", "MODIFY_TABLE"),
        content.rules().get(AccessControlContent.PRIVILEGES_KEY));
    Assertions.assertEquals(
        Arrays.asList("analyst", "data_engineer"),
        content.rules().get(AccessControlContent.APPLICABLE_ROLES_KEY));
    Assertions.assertTrue(content.properties().isEmpty());
  }

  @Test
  void testAccessControlContentSupportedObjectTypes() {
    Assertions.assertEquals(
        ImmutableSet.of(
            MetadataObject.Type.CATALOG,
            MetadataObject.Type.SCHEMA,
            MetadataObject.Type.TABLE,
            MetadataObject.Type.VIEW,
            MetadataObject.Type.FILESET,
            MetadataObject.Type.TOPIC,
            MetadataObject.Type.MODEL,
            MetadataObject.Type.FUNCTION,
            MetadataObject.Type.SEMANTIC_MODEL,
            MetadataObject.Type.ONTOLOGY),
        PolicyContents.accessControl(
                Collections.singletonList(Privilege.Name.SELECT_TABLE),
                Collections.singletonList("analyst"))
            .supportedObjectTypes());
  }

  @Test
  void testAccessControlContentSupportedObjectTypesTrackPermittedPrivileges() {
    Set<MetadataObject.Type> union =
        Arrays.stream(MetadataObject.Type.values())
            .filter(type -> type != MetadataObject.Type.METALAKE)
            .filter(
                type ->
                    AccessControlContent.PERMITTED_PRIVILEGES.stream()
                        .anyMatch(name -> Privileges.allow(name).canBindTo(type)))
            .collect(Collectors.toSet());

    Assertions.assertEquals(
        union,
        PolicyContents.accessControl(
                Collections.singletonList(Privilege.Name.SELECT_TABLE),
                Collections.singletonList("analyst"))
            .supportedObjectTypes(),
        "supportedObjectTypes must stay the union of canBindTo over PERMITTED_PRIVILEGES, "
            + "minus METALAKE, which a tag cannot be applied to");
  }

  @Test
  void testAccessControlContentAcceptsEveryPermittedPrivilege() {
    for (Privilege.Name privilege : AccessControlContent.PERMITTED_PRIVILEGES) {
      PolicyContent content =
          PolicyContents.accessControl(
              Collections.singletonList(privilege), Collections.singletonList("analyst"));
      Assertions.assertDoesNotThrow(content::validate, privilege + " should be permitted");
    }
  }

  @Test
  void testAccessControlContentRejectsPrivilegesOutsideAllowlist() {
    for (Privilege.Name privilege : Privilege.Name.values()) {
      if (AccessControlContent.PERMITTED_PRIVILEGES.contains(privilege)) {
        continue;
      }

      PolicyContent content =
          PolicyContents.accessControl(
              Collections.singletonList(privilege), Collections.singletonList("analyst"));
      IllegalArgumentException exception =
          Assertions.assertThrows(
              IllegalArgumentException.class,
              content::validate,
              privilege + " should not be conferrable by a tag");
      Assertions.assertTrue(exception.getMessage().contains(privilege.name()));
    }
  }

  @Test
  void testAccessControlContentRejectsEmptyPrivileges() {
    List<String> roles = Collections.singletonList("analyst");
    Assertions.assertTrue(
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PolicyContents.accessControl(null, roles).validate())
            .getMessage()
            .contains("privileges cannot be empty"));
    Assertions.assertTrue(
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PolicyContents.accessControl(Collections.emptyList(), roles).validate())
            .getMessage()
            .contains("privileges cannot be empty"));
  }

  @Test
  void testAccessControlContentRejectsInvalidApplicableRoles() {
    List<Privilege.Name> privileges = Collections.singletonList(Privilege.Name.SELECT_TABLE);
    Assertions.assertTrue(
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PolicyContents.accessControl(privileges, Collections.emptyList()).validate())
            .getMessage()
            .contains("applicableRoles cannot be empty"));
    Assertions.assertTrue(
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> PolicyContents.accessControl(privileges, null).validate())
            .getMessage()
            .contains("applicableRoles cannot be empty"));

    for (List<String> roles :
        Arrays.asList(
            Arrays.asList("analyst", " "),
            Arrays.asList("analyst", ""),
            Arrays.asList("analyst", (String) null))) {
      Assertions.assertTrue(
          Assertions.assertThrows(
                  IllegalArgumentException.class,
                  () -> PolicyContents.accessControl(privileges, roles).validate())
              .getMessage()
              .contains("applicable role name cannot be blank"),
          roles + " should be rejected");
    }
  }

  @Test
  void testAccessControlContentEquality() {
    List<Privilege.Name> privileges = Collections.singletonList(Privilege.Name.SELECT_TABLE);
    PolicyContent content =
        PolicyContents.accessControl(privileges, Collections.singletonList("analyst"));

    Assertions.assertEquals(
        content, PolicyContents.accessControl(privileges, Collections.singletonList("analyst")));
    Assertions.assertEquals(
        content.hashCode(),
        PolicyContents.accessControl(privileges, Collections.singletonList("analyst")).hashCode());
    Assertions.assertNotEquals(
        content,
        PolicyContents.accessControl(privileges, Collections.singletonList("data_engineer")));
  }

  @Test
  void testExecutableContentAcceptsSparkCatalogJobOptions() {
    Map<String, String> jobOptions =
        ImmutableMap.of(
            "spark.executor.memory",
            "4g",
            "type",
            "rest",
            "uri",
            "http://irc",
            "warehouse",
            "s3://wh",
            "spark.sql.catalog.iceberg.type",
            "rest");
    PolicyContents.icebergSnapshotExpiration(
            7L, 3L, false, null, null, null, null, jobOptions, Map.of())
        .validate();
    PolicyContents.icebergSnapshotExpiration(
            7L,
            3L,
            false,
            null,
            null,
            null,
            null,
            ImmutableMap.of("spark.sql.catalog.iceberg.uri", "http://irc"),
            Map.of())
        .validate();
  }

  @Test
  void testExecutableContentRejectsReservedOptionBagKeys() {
    IllegalArgumentException jobEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergSnapshotExpiration(
                        7L,
                        3L,
                        false,
                        null,
                        null,
                        null,
                        null,
                        ImmutableMap.of("older_than", "1"),
                        Map.of())
                    .validate());
    Assertions.assertTrue(jobEx.getMessage().contains("older_than"));

    IllegalArgumentException sparkConfEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
                        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
                        null,
                        null,
                        null,
                        null,
                        null,
                        ImmutableMap.of("spark_conf", "{\"spark.executor.memory\":\"1g\"}"),
                        Map.of())
                    .validate());
    Assertions.assertTrue(sparkConfEx.getMessage().contains("spark_conf"));

    IllegalArgumentException actionIdsEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
                        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
                        null,
                        null,
                        null,
                        null,
                        null,
                        ImmutableMap.of("action_ids", "1"),
                        Map.of())
                    .validate());
    Assertions.assertTrue(actionIdsEx.getMessage().contains("action_ids"));

    IllegalArgumentException whereEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergDataCompaction(
                        IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                        IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                        IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                        IcebergDataCompactionContent.DEFAULT_DATA_FILE_MSE_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_DELETE_FILE_NUMBER_WEIGHT,
                        IcebergDataCompactionContent.DEFAULT_MAX_PARTITION_NUM,
                        IcebergDataCompactionContent.DEFAULT_REWRITE_STRATEGY,
                        IcebergDataCompactionContent.DEFAULT_SORT_ORDER,
                        null,
                        null,
                        null,
                        null,
                        null,
                        ImmutableMap.of("where_clause", "id > 1"),
                        Map.of())
                    .validate());
    Assertions.assertTrue(whereEx.getMessage().contains("where_clause"));

    IllegalArgumentException updaterEx =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () ->
                PolicyContents.icebergSnapshotExpiration(
                        7L,
                        3L,
                        false,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        ImmutableMap.of("olderThanDays", "7"))
                    .validate());
    Assertions.assertTrue(updaterEx.getMessage().contains("olderThanDays"));
  }

  private static Map<String, String> mapOf(String key, String value) {
    Map<String, String> map = new HashMap<>();
    map.put(key, value);
    return map;
  }

  private static Map<String, String> mapOf(String key1, String value1, String key2, String value2) {
    Map<String, String> map = new HashMap<>();
    map.put(key1, value1);
    map.put(key2, value2);
    return map;
  }

  private static PolicyContent compactionWithRewriteOptions(
      long targetFileSizeBytes, Map<String, String> rewriteOptions) {
    return PolicyContents.icebergDataCompaction(
        targetFileSizeBytes, IcebergDataCompactionContent.DEFAULT_TOLERANCE, 1L, rewriteOptions);
  }

  private static void assertRewriteOptionsRejected(
      long targetFileSizeBytes, Map<String, String> rewriteOptions, String expectedOption) {
    IllegalArgumentException exception =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> compactionWithRewriteOptions(targetFileSizeBytes, rewriteOptions).validate());
    Assertions.assertTrue(exception.getMessage().contains(expectedOption), exception.getMessage());
  }
}
