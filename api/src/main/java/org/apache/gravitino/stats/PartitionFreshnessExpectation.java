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
package org.apache.gravitino.stats;

import com.google.common.base.Preconditions;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.annotation.Evolving;

/**
 * Defines a table owner's freshness and completeness expectation for a daily Iceberg partition,
 * including expected arrival time, time zone, optional minimum live row count, and maximum
 * acceptable evidence staleness.
 */
@Evolving
public final class PartitionFreshnessExpectation {

  /** Table property key for enabling daily partition freshness checks. */
  public static final String PROP_ENABLED = "partition-freshness.enabled";

  /** Table property key for the partition column or key name (e.g., {@code dt}). */
  public static final String PROP_PARTITION_KEY = "partition-freshness.partition-key";

  /** Table property key for the IANA time zone ID (e.g., {@code UTC}, {@code America/New_York}). */
  public static final String PROP_TIMEZONE = "partition-freshness.timezone";

  /** Table property key for the expected daily arrival time in ISO-8601 local time (HH:mm). */
  public static final String PROP_ARRIVAL_TIME = "partition-freshness.arrival-time";

  /**
   * Table property key for the day offset relative to the partition date when arrival is expected.
   * Defaults to {@code 1} (e.g., yesterday's partition is expected by {@code arrival-time} today).
   */
  public static final String PROP_ARRIVAL_DAY_OFFSET = "partition-freshness.arrival-day-offset";

  /** Table property key for the optional minimum expected live row count. */
  public static final String PROP_MIN_ROW_COUNT = "partition-freshness.min-row-count";

  /**
   * Table property key for the maximum age of ingestion evidence in ISO-8601 duration format (e.g.,
   * {@code PT2H}). Defaults to {@code PT1H}.
   */
  public static final String PROP_MAX_EVIDENCE_STALENESS =
      "partition-freshness.max-evidence-staleness";

  private static final Duration DEFAULT_MAX_EVIDENCE_STALENESS = Duration.ofHours(1);
  private static final int DEFAULT_ARRIVAL_DAY_OFFSET = 1;

  private final String partitionKey;
  private final ZoneId timeZone;
  private final LocalTime expectedArrivalTime;
  private final int arrivalDayOffset;
  @Nullable private final Long minRowCount;
  private final Duration maxEvidenceStaleness;

  private PartitionFreshnessExpectation(
      String partitionKey,
      ZoneId timeZone,
      LocalTime expectedArrivalTime,
      int arrivalDayOffset,
      @Nullable Long minRowCount,
      Duration maxEvidenceStaleness) {
    Preconditions.checkArgument(
        StringUtils.isNotBlank(partitionKey), "partitionKey must not be blank");
    Preconditions.checkArgument(timeZone != null, "timeZone must not be null");
    Preconditions.checkArgument(
        expectedArrivalTime != null, "expectedArrivalTime must not be null");
    Preconditions.checkArgument(arrivalDayOffset >= 0, "arrivalDayOffset must be non-negative");
    Preconditions.checkArgument(
        minRowCount == null || minRowCount >= 0, "minRowCount must be non-negative");
    Preconditions.checkArgument(
        maxEvidenceStaleness != null && !maxEvidenceStaleness.isNegative(),
        "maxEvidenceStaleness must be non-negative");
    this.partitionKey = partitionKey;
    this.timeZone = timeZone;
    this.expectedArrivalTime = expectedArrivalTime;
    this.arrivalDayOffset = arrivalDayOffset;
    this.minRowCount = minRowCount;
    this.maxEvidenceStaleness = maxEvidenceStaleness;
  }

  /**
   * Parses a {@link PartitionFreshnessExpectation} from table properties if configured and enabled.
   *
   * @param properties The table properties map.
   * @return An optional expectation if {@link #PROP_ENABLED} is {@code true}.
   */
  public static Optional<PartitionFreshnessExpectation> fromTableProperties(
      @Nullable Map<String, String> properties) {
    if (properties == null || !Boolean.parseBoolean(properties.get(PROP_ENABLED))) {
      return Optional.empty();
    }
    String partitionKey = properties.get(PROP_PARTITION_KEY);
    String tz = properties.getOrDefault(PROP_TIMEZONE, "UTC");
    String arrivalTime = properties.get(PROP_ARRIVAL_TIME);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(partitionKey),
        "Missing required property '%s' when partition freshness is enabled",
        PROP_PARTITION_KEY);
    Preconditions.checkArgument(
        StringUtils.isNotBlank(arrivalTime),
        "Missing required property '%s' when partition freshness is enabled",
        PROP_ARRIVAL_TIME);

    Builder builder =
        builder()
            .withPartitionKey(partitionKey)
            .withTimeZone(ZoneId.of(tz))
            .withExpectedArrivalTime(LocalTime.parse(arrivalTime));

    String offsetStr = properties.get(PROP_ARRIVAL_DAY_OFFSET);
    if (StringUtils.isNotBlank(offsetStr)) {
      builder.withArrivalDayOffset(Integer.parseInt(offsetStr));
    }

    String minRowsStr = properties.get(PROP_MIN_ROW_COUNT);
    if (StringUtils.isNotBlank(minRowsStr)) {
      builder.withMinRowCount(Long.parseLong(minRowsStr));
    }

    String stalenessStr = properties.get(PROP_MAX_EVIDENCE_STALENESS);
    if (StringUtils.isNotBlank(stalenessStr)) {
      builder.withMaxEvidenceStaleness(Duration.parse(stalenessStr));
    }

    return Optional.of(builder.build());
  }

  /**
   * Serializes this expectation into table properties.
   *
   * @return An unmodifiable map of table properties.
   */
  public Map<String, String> toTableProperties() {
    Map<String, String> props = new LinkedHashMap<>();
    props.put(PROP_ENABLED, "true");
    props.put(PROP_PARTITION_KEY, partitionKey);
    props.put(PROP_TIMEZONE, timeZone.getId());
    props.put(PROP_ARRIVAL_TIME, expectedArrivalTime.toString());
    props.put(PROP_ARRIVAL_DAY_OFFSET, String.valueOf(arrivalDayOffset));
    if (minRowCount != null) {
      props.put(PROP_MIN_ROW_COUNT, String.valueOf(minRowCount));
    }
    props.put(PROP_MAX_EVIDENCE_STALENESS, maxEvidenceStaleness.toString());
    return Collections.unmodifiableMap(props);
  }

  /**
   * Computes the expected partition name (e.g. {@code dt=2026-12-28}) for a given partition date.
   *
   * @param partitionDate The logical date of the partition.
   * @return The formatted partition name.
   */
  public String formatPartitionName(LocalDate partitionDate) {
    return partitionKey + "=" + DateTimeFormatter.ISO_LOCAL_DATE.format(partitionDate);
  }

  /**
   * Computes the UTC {@link Instant} deadline for a given partition date in the configured time
   * zone.
   *
   * @param partitionDate The logical date of the partition.
   * @return The deadline instant.
   */
  public Instant deadlineFor(LocalDate partitionDate) {
    LocalDate arrivalDate = partitionDate.plusDays(arrivalDayOffset);
    return ZonedDateTime.of(arrivalDate, expectedArrivalTime, timeZone).toInstant();
  }

  /**
   * Returns the partition key name.
   *
   * @return The partition key name.
   */
  public String partitionKey() {
    return partitionKey;
  }

  /**
   * Returns the time zone used to interpret the expected arrival time.
   *
   * @return The time zone.
   */
  public ZoneId timeZone() {
    return timeZone;
  }

  /**
   * Returns the expected local arrival time in {@link #timeZone()}.
   *
   * @return The expected local arrival time.
   */
  public LocalTime expectedArrivalTime() {
    return expectedArrivalTime;
  }

  /**
   * Returns the day offset from the partition date for the arrival deadline.
   *
   * @return The arrival day offset.
   */
  public int arrivalDayOffset() {
    return arrivalDayOffset;
  }

  /**
   * Returns the optional minimum expected live row count.
   *
   * @return The minimum expected live row count, if configured.
   */
  public Optional<Long> minRowCount() {
    return Optional.ofNullable(minRowCount);
  }

  /**
   * Returns the maximum allowed age of ingestion evidence before it is considered stale.
   *
   * @return The maximum evidence staleness duration.
   */
  public Duration maxEvidenceStaleness() {
    return maxEvidenceStaleness;
  }

  /**
   * Creates a new builder for {@link PartitionFreshnessExpectation}.
   *
   * @return A new builder.
   */
  public static Builder builder() {
    return new Builder();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof PartitionFreshnessExpectation)) {
      return false;
    }
    PartitionFreshnessExpectation that = (PartitionFreshnessExpectation) o;
    return arrivalDayOffset == that.arrivalDayOffset
        && Objects.equals(partitionKey, that.partitionKey)
        && Objects.equals(timeZone, that.timeZone)
        && Objects.equals(expectedArrivalTime, that.expectedArrivalTime)
        && Objects.equals(minRowCount, that.minRowCount)
        && Objects.equals(maxEvidenceStaleness, that.maxEvidenceStaleness);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        partitionKey,
        timeZone,
        expectedArrivalTime,
        arrivalDayOffset,
        minRowCount,
        maxEvidenceStaleness);
  }

  /** Builder for {@link PartitionFreshnessExpectation}. */
  public static final class Builder {
    private String partitionKey;
    private ZoneId timeZone = ZoneId.of("UTC");
    private LocalTime expectedArrivalTime;
    private int arrivalDayOffset = DEFAULT_ARRIVAL_DAY_OFFSET;
    @Nullable private Long minRowCount;
    private Duration maxEvidenceStaleness = DEFAULT_MAX_EVIDENCE_STALENESS;

    private Builder() {}

    /**
     * Sets the partition key name.
     *
     * @param partitionKey The partition key name.
     * @return This builder.
     */
    public Builder withPartitionKey(String partitionKey) {
      this.partitionKey = partitionKey;
      return this;
    }

    /**
     * Sets the time zone for interpreting the expected arrival time.
     *
     * @param timeZone The time zone.
     * @return This builder.
     */
    public Builder withTimeZone(ZoneId timeZone) {
      this.timeZone = timeZone;
      return this;
    }

    /**
     * Sets the expected local arrival time.
     *
     * @param expectedArrivalTime The expected local arrival time.
     * @return This builder.
     */
    public Builder withExpectedArrivalTime(LocalTime expectedArrivalTime) {
      this.expectedArrivalTime = expectedArrivalTime;
      return this;
    }

    /**
     * Sets the day offset from the partition date for the arrival deadline.
     *
     * @param arrivalDayOffset The arrival day offset.
     * @return This builder.
     */
    public Builder withArrivalDayOffset(int arrivalDayOffset) {
      this.arrivalDayOffset = arrivalDayOffset;
      return this;
    }

    /**
     * Sets the optional minimum live row count.
     *
     * @param minRowCount The minimum live row count, or {@code null} for no row-count check.
     * @return This builder.
     */
    public Builder withMinRowCount(@Nullable Long minRowCount) {
      this.minRowCount = minRowCount;
      return this;
    }

    /**
     * Sets the maximum allowed age of ingestion evidence before it is considered stale.
     *
     * @param maxEvidenceStaleness The maximum evidence staleness duration.
     * @return This builder.
     */
    public Builder withMaxEvidenceStaleness(Duration maxEvidenceStaleness) {
      this.maxEvidenceStaleness = maxEvidenceStaleness;
      return this;
    }

    /**
     * Builds the {@link PartitionFreshnessExpectation}.
     *
     * @return A new {@link PartitionFreshnessExpectation}.
     */
    public PartitionFreshnessExpectation build() {
      return new PartitionFreshnessExpectation(
          partitionKey,
          timeZone,
          expectedArrivalTime,
          arrivalDayOffset,
          minRowCount,
          maxEvidenceStaleness);
    }
  }
}
