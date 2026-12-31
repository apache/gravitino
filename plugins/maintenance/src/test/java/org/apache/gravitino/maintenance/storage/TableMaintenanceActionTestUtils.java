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
package org.apache.gravitino.maintenance.storage;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import org.apache.gravitino.maintenance.model.OccupancyClaim;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Assertions;

/** Database fixtures for maintenance-action lease tests. */
public final class TableMaintenanceActionTestUtils {

  private TableMaintenanceActionTestUtils() {}

  /**
   * Backdates an unbound claim without waiting for the database clock to advance.
   *
   * @param claim the claim to expire
   * @param timeoutMs the lease timeout
   * @return the expired claim carrying its updated fencing token
   * @throws SQLException if the fixture cannot be updated
   */
  public static OccupancyClaim expireClaim(OccupancyClaim claim, long timeoutMs)
      throws SQLException {
    long expiredAt = claim.createdAt() - 2 * timeoutMs;
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE table_maintenance_action SET created_at = ? "
                        + "WHERE action_id = ? AND job_id IS NULL AND finished_at = 0")) {
      statement.setLong(1, expiredAt);
      statement.setLong(2, claim.actionId());
      Assertions.assertEquals(1, statement.executeUpdate());
    }
    return new OccupancyClaim(claim.actionId(), expiredAt);
  }

  /**
   * Moves a completed action's {@code finished_at} by {@code deltaMs} on the database clock, so a
   * test can place a finish in the past without sleeping.
   *
   * @param actionId the action row id
   * @param deltaMs the signed shift in milliseconds
   * @throws SQLException if the fixture cannot be updated
   */
  public static void shiftFinishedAt(long actionId, long deltaMs) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE table_maintenance_action SET finished_at = finished_at + ? "
                        + "WHERE action_id = ? AND finished_at > 0")) {
      statement.setLong(1, deltaMs);
      statement.setLong(2, actionId);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }

  /**
   * Sets the job's {@code job_finished_at}, the time its terminal state was recorded.
   *
   * @param jobId the {@code job_run_meta.job_run_id}
   * @param finishedAt the finish time in epoch millis
   * @throws SQLException if the fixture cannot be updated
   */
  public static void setJobFinishedAt(long jobId, long finishedAt) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE job_run_meta SET job_finished_at = ? WHERE job_run_id = ?")) {
      statement.setLong(1, finishedAt);
      statement.setLong(2, jobId);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }

  /**
   * Soft-deletes a job the way a template or metalake drop does, setting {@code deleted_at}.
   *
   * @param jobId the {@code job_run_meta.job_run_id}
   * @param deletedAt the delete time in epoch millis, must be positive
   * @throws SQLException if the fixture cannot be updated
   */
  public static void setJobDeletedAt(long jobId, long deletedAt) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement("UPDATE job_run_meta SET deleted_at = ? WHERE job_run_id = ?")) {
      statement.setLong(1, deletedAt);
      statement.setLong(2, jobId);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }

  /**
   * Removes the {@code job_run_meta} row outright, leaving a bound action pointing at a job that no
   * longer exists.
   *
   * @param jobId the {@code job_run_meta.job_run_id}
   * @throws SQLException if the fixture cannot be updated
   */
  public static void deleteJobRunRow(long jobId) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement("DELETE FROM job_run_meta WHERE job_run_id = ?")) {
      statement.setLong(1, jobId);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }

  /**
   * Inserts a {@code job_run_meta} row so callback writes can see a bound job without going through
   * {@code JobManager}.
   *
   * @param jobId the {@code job_run_meta.job_run_id}
   * @param status the {@code JobHandle.Status} name to store
   * @throws SQLException if the fixture cannot be inserted
   */
  public static void insertJobRun(long jobId, String status) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "INSERT INTO job_run_meta (job_run_id, job_template_id, metalake_id,"
                        + " job_execution_id, job_run_status, job_started_at, job_finished_at,"
                        + " audit_info, current_version, last_version, deleted_at)"
                        + " VALUES (?, 1, 1, ?, ?, 0, 0, '{}', 1, 1, 0)")) {
      statement.setLong(1, jobId);
      statement.setString(2, "maint-test-" + jobId);
      statement.setString(3, status);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }

  /**
   * Moves a job to a status without going through {@code JobManager}, so a test can place a bound
   * action's job in a terminal state the way a cancel or a driver crash does.
   *
   * @param jobId the {@code job_run_meta.job_run_id}
   * @param status the {@code JobHandle.Status} name to store
   * @throws SQLException if the fixture cannot be updated
   */
  public static void setJobRunStatus(long jobId, String status) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE job_run_meta SET job_run_status = ? WHERE job_run_id = ?")) {
      statement.setString(1, status);
      statement.setLong(2, jobId);
      Assertions.assertEquals(1, statement.executeUpdate());
    }
  }
}
