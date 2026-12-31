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
package org.apache.gravitino.maintenance.optimizer.recommender.handler.compaction;

import java.util.HashMap;
import java.util.Map;
import org.apache.gravitino.policy.IcebergDataCompactionContent;
import org.apache.gravitino.policy.PolicyContents;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link CompactionTriggerEvaluator}. */
public class TestCompactionTriggerEvaluator {

  @Test
  public void testCompactionContentDefaultExpr() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    Map<String, Object> below = mseMetrics(0L, 0L, 0L, 0L);
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(content, below));

    Map<String, Object> above =
        mseMetrics(
            IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
            0L,
            IcebergDataCompactionContent.DEFAULT_MIN_INPUT_FILES,
            0L);
    Assertions.assertTrue(CompactionTriggerEvaluator.shouldMaintain(content, above));
  }

  @Test
  public void testMseTriggerRequiresMinInputFiles() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    long highMse = IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE;
    long belowTarget = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;

    Assertions.assertFalse(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 1L, belowTarget)));
    Assertions.assertFalse(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 4L, belowTarget)));
    Assertions.assertTrue(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 5L, belowTarget)));
  }

  @Test
  public void testMseTriggerIgnoresDeleteFilesInFileCount() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    Map<String, Object> metrics =
        mseMetrics(
            IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
            0L,
            4L,
            IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES);
    metrics.put(IcebergDataCompactionContent.FILE_NUMBER_METRIC, 5L);
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(content, metrics));
  }

  @Test
  public void testMseTriggerIgnoresFilesIcebergWouldSkip() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    Map<String, Object> metrics =
        mseMetrics(
            IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE,
            0L,
            5L,
            IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES * 5);
    metrics.put(IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC, 0L);
    metrics.put(IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC, 0L);
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(content, metrics));
  }

  @Test
  public void testMseTriggerWhenDataFileSizeExceedsTarget() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    long highMse = IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE;
    long target = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;

    Assertions.assertFalse(
        CompactionTriggerEvaluator.shouldMaintain(content, mseMetrics(highMse, 0L, 3L, target)));
    Assertions.assertTrue(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 3L, target + 1)));
  }

  @Test
  public void testDeleteTriggerIgnoresFileCount() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent) PolicyContents.icebergDataCompaction();
    Assertions.assertTrue(
        CompactionTriggerEvaluator.shouldMaintain(content, mseMetrics(0L, 1L, 1L, 0L)));
  }

  @Test
  public void testMinInputFilesFollowsRewriteOption() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                Map.of(IcebergDataCompactionContent.MIN_INPUT_FILES_OPTION, "4"));
    Assertions.assertEquals(4L, content.minInputFiles());

    long highMse = IcebergDataCompactionContent.DEFAULT_MIN_DATA_FILE_MSE;
    long belowTarget = IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES;
    Assertions.assertFalse(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 3L, belowTarget)));
    Assertions.assertTrue(
        CompactionTriggerEvaluator.shouldMaintain(
            content, mseMetrics(highMse, 0L, 4L, belowTarget)));
  }

  @Test
  public void testRewriteAllForcesTrigger() {
    IcebergDataCompactionContent content =
        (IcebergDataCompactionContent)
            PolicyContents.icebergDataCompaction(
                IcebergDataCompactionContent.DEFAULT_TARGET_FILE_SIZE_BYTES,
                IcebergDataCompactionContent.DEFAULT_TOLERANCE,
                IcebergDataCompactionContent.DEFAULT_MIN_DELETE_FILE_NUMBER,
                Map.of(IcebergDataCompactionContent.REWRITE_ALL_OPTION, "true"));
    Assertions.assertEquals("true", content.rules().get("trigger-expr"));
    Assertions.assertTrue(
        CompactionTriggerEvaluator.shouldMaintain(content, mseMetrics(0L, 0L, 1L, 0L)));
  }

  @Test
  public void testCustomTriggerExprAndNumericRuleBinding() {
    Map<String, Object> rules = new HashMap<>();
    rules.put(
        IcebergDataCompactionContent.TRIGGER_EXPR_KEY, "custom-data-file-mse >= minDataFileMse");
    rules.put(IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY, 10);
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 10L);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, 0L);
    Assertions.assertTrue(CompactionTriggerEvaluator.shouldMaintain(rules, metrics));

    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 9L);
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(rules, metrics));
  }

  @Test
  public void testMissingOrBlankTriggerExprIsFalse() {
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 500L);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, 0L);
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(Map.of(), metrics));

    Map<String, Object> blank = new HashMap<>();
    blank.put(IcebergDataCompactionContent.TRIGGER_EXPR_KEY, "   ");
    Assertions.assertFalse(CompactionTriggerEvaluator.shouldMaintain(blank, metrics));
  }

  @Test
  public void testMetricValuesOverlayNumericRules() {
    Map<String, Object> rules = new HashMap<>();
    rules.put(
        IcebergDataCompactionContent.TRIGGER_EXPR_KEY, "custom-data-file-mse >= minDataFileMse");
    rules.put(IcebergDataCompactionContent.MIN_DATA_FILE_MSE_KEY, 100);
    // Metric uses the same name as a rule key; metric overlay wins.
    rules.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 0L);
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, 100L);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, 0L);
    Assertions.assertTrue(CompactionTriggerEvaluator.shouldMaintain(rules, metrics));
  }

  private static Map<String, Object> mseMetrics(
      long dataFileMse, long deleteFileNumber, long dataFileNumber, long dataFileSize) {
    Map<String, Object> metrics = new HashMap<>();
    metrics.put(IcebergDataCompactionContent.DATA_FILE_MSE_METRIC, dataFileMse);
    metrics.put(IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC, deleteFileNumber);
    metrics.put(IcebergDataCompactionContent.DATA_FILE_NUMBER_METRIC, dataFileNumber);
    metrics.put(IcebergDataCompactionContent.DATA_TOTAL_SIZE_METRIC, dataFileSize);
    metrics.put(IcebergDataCompactionContent.REWRITE_FILE_NUMBER_METRIC, dataFileNumber);
    metrics.put(IcebergDataCompactionContent.REWRITE_TOTAL_SIZE_METRIC, dataFileSize);
    return metrics;
  }
}
