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
package org.apache.gravitino.storage.relational.mapper.provider.h2;

import static org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper.OWNER_TABLE_NAME;

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.provider.base.OwnerMetaBaseSQLProvider;
import org.apache.gravitino.storage.relational.po.OwnerRelForDeletion;
import org.apache.ibatis.annotations.Param;

/**
 * Owner SQL provider for H2.
 *
 * <p>Retiring an owner row advances {@code deleted_at} past every retired row of the same object,
 * so fast owner changes within one millisecond cannot repeat a value and break the {@code
 * uk_ow_me_del} unique key. {@code updated_at} still uses the database clock.
 */
public class OwnerMetaH2Provider extends OwnerMetaBaseSQLProvider {

  /**
   * Builds SQL to retire the active owner row of one metadata object.
   *
   * <p>{@code deleted_at} advances past the newest retired row of the object, while {@code
   * updated_at} uses the database clock.
   *
   * @param metadataObjectId ID of the metadata object
   * @param metadataObjectType type of the metadata object
   * @return SQL for retiring the object's active owner row
   */
  @Override
  public String softDeleteOwnerRelByMetadataObjectIdAndType(
      Long metadataObjectId, String metadataObjectType) {
    String now = currentTimestampMillisExpression();
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + newerRetiredAtExpression(now)
        + ", updated_at = "
        + now
        + " WHERE metadata_object_id = #{metadataObjectId} AND metadata_object_type = #{metadataObjectType} AND deleted_at = 0";
  }

  /**
   * Builds SQL to retire the active owner rows of several metadata objects.
   *
   * <p>Each object's {@code deleted_at} advances past its newest retired row, while {@code
   * updated_at} uses the database clock.
   *
   * @param deletions metadata objects whose active owner rows should be retired
   * @return SQL for retiring the objects' active owner rows
   */
  @Override
  public String batchSoftDeleteOwnerRelByMetadataObjects(
      @Param("deletions") List<OwnerRelForDeletion> deletions) {
    String now = currentTimestampMillisExpression();
    return "<script>"
        + "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + newerRetiredAtExpression(now)
        + ", updated_at = "
        + now
        + " WHERE deleted_at = 0 AND ("
        + "<foreach collection='deletions' item='t' separator=' OR '>"
        + "(metadata_object_id = #{t.metadataObjectId} AND metadata_object_type = #{t.metadataObjectType})"
        + "</foreach>"
        + ")"
        + "</script>";
  }

  @Override
  protected String softDeleteOwnerRelOfJobs(String jobRunIds) {
    String now = currentTimestampMillisExpression();
    return H2SubqueryStatements.merge(
        OWNER_TABLE_NAME,
        "metadata_object_id",
        jobRunIds,
        "t.deleted_at = 0 AND t.metadata_object_type = 'JOB'",
        "UPDATE SET deleted_at = " + now + ", updated_at = " + now);
  }
}
