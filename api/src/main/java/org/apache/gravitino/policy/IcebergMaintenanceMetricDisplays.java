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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * UI display names and value formatting for Iceberg maintenance before/after metrics.
 *
 * <p>Jobs keep storing raw metric values (sizes in bytes, counts as numbers, fragmentation as a
 * unitless ratio). This class maps those keys to history-page labels and formats values for
 * display, including binary byte units ({@code B}, {@code KiB}, {@code MiB}, {@code GiB}, {@code
 * TiB}) aligned with policy thresholds such as 32 MiB / 128 MiB.
 */
public final class IcebergMaintenanceMetricDisplays {

  /** How a metric value should be rendered on the history page. */
  public enum ValueKind {
    /** Integer or long counts with no unit. */
    COUNT,
    /** Sizes stored in bytes; formatted with a binary unit suffix. */
    BYTES,
    /** Fragmentation multiple of the policy MSE threshold. */
    RATIO,
    /** Opaque string (for example partition-field summaries). */
    TEXT
  }

  /** Display metadata for one {@code custom-*} metric key. */
  public static final class Spec {
    private final String metricKey;
    private final String displayName;
    @Nullable private final String dryRunDisplayName;
    private final ValueKind valueKind;
    private final boolean visibleOnHistoryPage;

    private Spec(
        String metricKey,
        String displayName,
        @Nullable String dryRunDisplayName,
        ValueKind valueKind,
        boolean visibleOnHistoryPage) {
      this.metricKey = metricKey;
      this.displayName = displayName;
      this.dryRunDisplayName = dryRunDisplayName;
      this.valueKind = valueKind;
      this.visibleOnHistoryPage = visibleOnHistoryPage;
    }

    /**
     * @return wire metric key (for example {@code custom-file-number})
     */
    public String metricKey() {
      return metricKey;
    }

    /**
     * @return default history-page label
     */
    public String displayName() {
      return displayName;
    }

    /**
     * Label used when the orphan-cleanup job ran with {@code dryRun=true}. Empty for other metrics.
     *
     * @return dry-run label, or {@code null} when the default label applies
     */
    @Nullable
    public String dryRunDisplayName() {
      return dryRunDisplayName;
    }

    /**
     * @param dryRun whether the action was a dry run
     * @return label for the history page
     */
    public String displayName(boolean dryRun) {
      if (dryRun && dryRunDisplayName != null) {
        return dryRunDisplayName;
      }
      return displayName;
    }

    /**
     * @return value formatting kind
     */
    public ValueKind valueKind() {
      return valueKind;
    }

    /**
     * @return {@code true} when the history page should show this metric
     */
    public boolean visibleOnHistoryPage() {
      return visibleOnHistoryPage;
    }
  }

  private static final List<String> BYTE_UNITS =
      ImmutableList.of("B", "KiB", "MiB", "GiB", "TiB", "PiB");

  private static final Map<String, Spec> SPECS = buildSpecs();

  private IcebergMaintenanceMetricDisplays() {}

  /**
   * Looks up display metadata for a metric key.
   *
   * @param metricKey wire key such as {@code custom-file-number}
   * @return the spec when known
   */
  public static Optional<Spec> find(String metricKey) {
    if (metricKey == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(SPECS.get(metricKey));
  }

  /**
   * History-page label for a metric key.
   *
   * @param metricKey wire key
   * @param dryRun whether the action was a dry run (affects orphan cleanup labels)
   * @return display name, or empty when the key is unknown
   */
  public static Optional<String> displayName(String metricKey, boolean dryRun) {
    return find(metricKey).map(spec -> spec.displayName(dryRun));
  }

  /**
   * Formats a raw metric value for the history page (includes units where applicable).
   *
   * <p>Unknown keys fall back to {@link Objects#toString(Object)}.
   *
   * @param metricKey wire key
   * @param rawValue value as stored in {@code metricsJson}
   * @return formatted display string
   */
  public static String formatValue(String metricKey, @Nullable Object rawValue) {
    if (rawValue == null) {
      return "";
    }
    Optional<Spec> spec = find(metricKey);
    if (!spec.isPresent()) {
      return Objects.toString(rawValue);
    }
    switch (spec.get().valueKind()) {
      case BYTES:
        return formatBytes(toDouble(rawValue));
      case RATIO:
        return formatFragmentationRatio(toDouble(rawValue));
      case COUNT:
        return formatCount(rawValue);
      case TEXT:
      default:
        return Objects.toString(rawValue);
    }
  }

  /**
   * Formats a byte size with a binary unit suffix (IEC: KiB/MiB/GiB/…).
   *
   * <p>Stored metrics stay in bytes; only the UI string is converted.
   *
   * @param bytes size in bytes (may be fractional for averages)
   * @return human-readable size such as {@code 128 MiB} or {@code 1.5 GiB}
   */
  public static String formatBytes(double bytes) {
    if (Double.isNaN(bytes) || Double.isInfinite(bytes)) {
      return Objects.toString(bytes);
    }
    double absolute = Math.abs(bytes);
    if (absolute < 1024d) {
      return stripTrailingZero(bytes) + " B";
    }

    int unit = 0;
    double value = absolute;
    while (value >= 1024d && unit < BYTE_UNITS.size() - 1) {
      value /= 1024d;
      unit++;
    }
    if (bytes < 0) {
      value = -value;
    }
    return formatScaled(value) + " " + BYTE_UNITS.get(unit);
  }

  /**
   * Formats compaction fragmentation as a multiple of the policy MSE threshold.
   *
   * @param ratio {@code custom-data-file-mse / minDataFileMse}
   * @return display such as {@code 2.1× threshold}
   */
  public static String formatFragmentationRatio(double ratio) {
    if (Double.isNaN(ratio) || Double.isInfinite(ratio)) {
      return Objects.toString(ratio);
    }
    return formatScaled(ratio) + "× threshold";
  }

  /**
   * Known specs in a stable history-page order for the given built-in maintenance type. Unknown or
   * non-maintenance types yield an empty list.
   *
   * @param builtInType policy built-in type
   * @return visible specs only (raw MSE is omitted)
   */
  public static List<Spec> visibleSpecsFor(Policy.BuiltInType builtInType) {
    switch (builtInType) {
      case ICEBERG_COMPACTION:
        return filterVisible(
            IcebergDataCompactionContent.FILE_NUMBER_METRIC,
            IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC,
            IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC,
            IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC,
            IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC,
            IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC);
      case ICEBERG_REWRITE_MANIFESTS:
        return filterVisible(
            IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
            IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
            IcebergRewriteManifestsContent.REWRITTEN_MANIFEST_NUMBER_METRIC,
            IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC,
            IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC);
      case ICEBERG_SNAPSHOT_EXPIRATION:
        return filterVisible(
            IcebergSnapshotExpirationContent.SNAPSHOT_NUMBER_METRIC,
            IcebergSnapshotExpirationContent.EXPIRED_SNAPSHOT_NUMBER_METRIC,
            IcebergSnapshotExpirationContent.EXPIRED_FILE_SIZE_METRIC);
      case ICEBERG_ORPHAN_FILE_REMOVAL:
        return filterVisible(
            IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC,
            IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC);
      default:
        return ImmutableList.of();
    }
  }

  private static List<Spec> filterVisible(String... keys) {
    ImmutableList.Builder<Spec> builder = ImmutableList.builder();
    for (String key : keys) {
      Spec spec = SPECS.get(key);
      if (spec != null && spec.visibleOnHistoryPage()) {
        builder.add(spec);
      }
    }
    return builder.build();
  }

  private static Map<String, Spec> buildSpecs() {
    ImmutableMap.Builder<String, Spec> builder = ImmutableMap.builder();

    // Compaction — raw MSE stays in metricsJson for scoring but is hidden on the history page.
    put(
        builder,
        IcebergDataCompactionContent.FILE_NUMBER_METRIC,
        "Files",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergDataCompactionContent.SMALL_FILE_NUMBER_METRIC,
        "Small files",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergDataCompactionContent.AVG_FILE_SIZE_METRIC,
        "Average file size",
        null,
        ValueKind.BYTES,
        true);
    put(
        builder,
        IcebergDataCompactionContent.TOTAL_FILE_SIZE_METRIC,
        "Total size",
        null,
        ValueKind.BYTES,
        true);
    put(
        builder,
        IcebergDataCompactionContent.DELETE_FILE_NUMBER_METRIC,
        "Delete files",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergDataCompactionContent.DATA_MSE_RATIO_METRIC,
        "Fragmentation",
        null,
        ValueKind.RATIO,
        true);
    put(
        builder,
        IcebergDataCompactionContent.DATA_FILE_MSE_METRIC,
        "Data file MSE",
        null,
        ValueKind.COUNT,
        false);

    // Manifest rewrite.
    put(
        builder,
        IcebergRewriteManifestsContent.MANIFEST_NUMBER_METRIC,
        "Manifests",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergRewriteManifestsContent.AVG_MANIFEST_SIZE_METRIC,
        "Average manifest size",
        null,
        ValueKind.BYTES,
        true);
    put(
        builder,
        IcebergRewriteManifestsContent.REWRITTEN_MANIFEST_NUMBER_METRIC,
        "Manifests rewritten",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergRewriteManifestsContent.MANIFEST_SPEC_ID_METRIC,
        "Spec ID",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergRewriteManifestsContent.MANIFEST_PARTITION_SPEC_METRIC,
        "Partition fields",
        null,
        ValueKind.TEXT,
        true);

    // Snapshot expiration.
    put(
        builder,
        IcebergSnapshotExpirationContent.SNAPSHOT_NUMBER_METRIC,
        "Snapshots",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergSnapshotExpirationContent.EXPIRED_SNAPSHOT_NUMBER_METRIC,
        "Snapshots expired",
        null,
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergSnapshotExpirationContent.EXPIRED_FILE_SIZE_METRIC,
        "Space reclaimed",
        null,
        ValueKind.BYTES,
        true);

    // Orphan cleanup — dry-run uses alternate labels; keys stay the same.
    put(
        builder,
        IcebergOrphanFileRemovalContent.REMOVED_FILE_NUMBER_METRIC,
        "Orphan files removed",
        "Orphan files found",
        ValueKind.COUNT,
        true);
    put(
        builder,
        IcebergOrphanFileRemovalContent.REMOVED_FILE_SIZE_METRIC,
        "Space reclaimed",
        "Space that would be reclaimed",
        ValueKind.BYTES,
        true);

    return builder.build();
  }

  private static void put(
      ImmutableMap.Builder<String, Spec> builder,
      String key,
      String displayName,
      @Nullable String dryRunDisplayName,
      ValueKind valueKind,
      boolean visibleOnHistoryPage) {
    builder.put(
        key, new Spec(key, displayName, dryRunDisplayName, valueKind, visibleOnHistoryPage));
  }

  private static String formatCount(Object rawValue) {
    if (rawValue instanceof Number) {
      Number number = (Number) rawValue;
      if (number.doubleValue() == number.longValue()) {
        return Long.toString(number.longValue());
      }
      return formatScaled(number.doubleValue());
    }
    return Objects.toString(rawValue);
  }

  private static double toDouble(Object rawValue) {
    if (rawValue instanceof Number) {
      return ((Number) rawValue).doubleValue();
    }
    return Double.parseDouble(rawValue.toString());
  }

  private static String formatScaled(double value) {
    double absolute = Math.abs(value);
    if (absolute == 0d || (absolute >= 10d && absolute == Math.rint(absolute))) {
      return stripTrailingZero(value);
    }
    if (absolute >= 100d) {
      return String.format(Locale.ROOT, "%.0f", value);
    }
    if (absolute >= 10d) {
      return stripTrailingZero(Math.rint(value * 10d) / 10d);
    }
    return stripTrailingZero(Math.rint(value * 100d) / 100d);
  }

  private static String stripTrailingZero(double value) {
    if (value == Math.rint(value) && !Double.isInfinite(value)) {
      return Long.toString((long) value);
    }
    return String.format(Locale.ROOT, "%.2f", value).replaceAll("0+$", "").replaceAll("\\.$", "");
  }
}
