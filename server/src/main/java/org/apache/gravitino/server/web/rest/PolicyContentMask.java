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
package org.apache.gravitino.server.web.rest;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.connector.HiddenPropertyMaskUtils;
import org.apache.gravitino.dto.policy.PolicyContentDTO;
import org.apache.gravitino.secret.SecretPropertyUtils;

/** Masks sensitive maintenance option values on policy REST responses. */
final class PolicyContentMask {

  private PolicyContentMask() {}

  /**
   * Returns a response copy of {@code content} with sensitive {@code jobOptions} and {@code
   * updaterOptions} values replaced by {@link HiddenPropertyMaskUtils#MASKED_VALUE}.
   *
   * @param content policy content DTO, or {@code null}
   * @return masked content, or the original instance when nothing needs masking
   */
  @Nullable
  static PolicyContentDTO maskForResponse(@Nullable PolicyContentDTO content) {
    if (!(content instanceof PolicyContentDTO.ExecutionPeersDTO)) {
      return content;
    }
    PolicyContentDTO.ExecutionPeersDTO peers = (PolicyContentDTO.ExecutionPeersDTO) content;
    Map<String, String> jobOptions = maskOptionMap(peers.jobOptions());
    Map<String, String> updaterOptions = maskOptionMap(peers.updaterOptions());
    if (jobOptions.equals(peers.jobOptions()) && updaterOptions.equals(peers.updaterOptions())) {
      return content;
    }
    Map<String, String> maskedJobOptions = emptyToNull(jobOptions);
    Map<String, String> maskedUpdaterOptions = emptyToNull(updaterOptions);
    if (content instanceof PolicyContentDTO.IcebergCompactionContentDTO) {
      PolicyContentDTO.IcebergCompactionContentDTO compaction =
          (PolicyContentDTO.IcebergCompactionContentDTO) content;
      return PolicyContentDTO.IcebergCompactionContentDTO.builder()
          .withMinDataFileMse(compaction.minDataFileMse())
          .withMinDeleteFileNumber(compaction.minDeleteFileNumber())
          .withDataFileMseWeight(compaction.dataFileMseWeight())
          .withDeleteFileNumberWeight(compaction.deleteFileNumberWeight())
          .withMaxPartitionNum(compaction.maxPartitionNum())
          .withRewriteStrategy(compaction.rewriteStrategy())
          .withSortOrder(compaction.sortOrder())
          .withRewriteOptions(compaction.rewriteOptions())
          .withTimeTrigger(compaction.timeTrigger())
          .withCommitTrigger(compaction.commitTrigger())
          .withMinIntervalMs(compaction.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) {
      PolicyContentDTO.IcebergOrphanFileRemovalContentDTO orphan =
          (PolicyContentDTO.IcebergOrphanFileRemovalContentDTO) content;
      return PolicyContentDTO.IcebergOrphanFileRemovalContentDTO.builder()
          .withOlderThanDays(orphan.olderThanDays())
          .withLocation(orphan.location())
          .withDryRun(orphan.dryRun())
          .withPrefixListing(orphan.prefixListing())
          .withTimeTrigger(orphan.timeTrigger())
          .withCommitTrigger(orphan.commitTrigger())
          .withMinIntervalMs(orphan.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergSnapshotExpirationContentDTO) {
      PolicyContentDTO.IcebergSnapshotExpirationContentDTO expiration =
          (PolicyContentDTO.IcebergSnapshotExpirationContentDTO) content;
      return PolicyContentDTO.IcebergSnapshotExpirationContentDTO.builder()
          .withOlderThanDays(expiration.olderThanDays())
          .withRetainLast(expiration.retainLast())
          .withStreamResults(expiration.streamResults())
          .withTimeTrigger(expiration.timeTrigger())
          .withCommitTrigger(expiration.commitTrigger())
          .withMinIntervalMs(expiration.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    if (content instanceof PolicyContentDTO.IcebergRewriteManifestsContentDTO) {
      PolicyContentDTO.IcebergRewriteManifestsContentDTO rewrite =
          (PolicyContentDTO.IcebergRewriteManifestsContentDTO) content;
      return PolicyContentDTO.IcebergRewriteManifestsContentDTO.builder()
          .withManifestCountThreshold(rewrite.manifestCountThreshold())
          .withSpecId(rewrite.specId())
          .withUseCaching(rewrite.useCaching())
          .withTimeTrigger(rewrite.timeTrigger())
          .withCommitTrigger(rewrite.commitTrigger())
          .withMinIntervalMs(rewrite.minIntervalMs())
          .withJobOptions(maskedJobOptions)
          .withUpdaterOptions(maskedUpdaterOptions)
          .build();
    }
    throw new IllegalStateException(
        "Unsupported executable policy content type: " + content.getClass().getName());
  }

  /**
   * Rejects {@code jobOptions} or {@code updaterOptions} values equal to the read-path masked
   * placeholder.
   *
   * @param content request content, or {@code null}
   * @throws IllegalArgumentException if a masked placeholder is present
   */
  static void rejectMaskedPlaceholders(@Nullable PolicyContentDTO content) {
    if (!(content instanceof PolicyContentDTO.ExecutionPeersDTO)) {
      return;
    }
    PolicyContentDTO.ExecutionPeersDTO peers = (PolicyContentDTO.ExecutionPeersDTO) content;
    HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(peers.jobOptions());
    HiddenPropertyMaskUtils.validateNoMaskedPlaceholders(peers.updaterOptions());
  }

  private static Map<String, String> maskOptionMap(Map<String, String> options) {
    if (options == null || options.isEmpty()) {
      return options == null ? Collections.emptyMap() : options;
    }
    Map<String, String> masked = new LinkedHashMap<>();
    boolean changed = false;
    for (Map.Entry<String, String> entry : options.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (SecretPropertyUtils.isSensitivePropertyKey(key)
          || SecretPropertyUtils.isSecretProperty(key, value)) {
        masked.put(key, HiddenPropertyMaskUtils.MASKED_VALUE);
        changed = true;
      } else {
        masked.put(key, value);
      }
    }
    return changed ? Collections.unmodifiableMap(masked) : options;
  }

  @Nullable
  private static Map<String, String> emptyToNull(Map<String, String> options) {
    return options == null || options.isEmpty() ? null : options;
  }
}
