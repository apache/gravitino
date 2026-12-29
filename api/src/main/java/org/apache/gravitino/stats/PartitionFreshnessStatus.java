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

import org.apache.gravitino.annotation.Evolving;

/** Status of an expected daily partition freshness and completeness check. */
@Evolving
public enum PartitionFreshnessStatus {
  /** The expected partition arrived on or before the deadline and met row-count expectations. */
  ON_TIME,
  /** The expected partition arrived after the deadline and met row-count expectations. */
  LATE_RECOVERED,
  /** The deadline has passed and trusted evidence confirms the expected partition is absent. */
  MISSED_DEADLINE,
  /** The deadline has not yet passed and the expected partition has not arrived yet. */
  PENDING,
  /** The expected partition arrived, but its live row count is below the configured minimum. */
  FAILED_COUNT,
  /**
   * Freshness or completeness cannot be determined because ingestion evidence or live row-count
   * measurements are unavailable, missing, stale, or unreliable due to deletes.
   */
  UNKNOWN
}
