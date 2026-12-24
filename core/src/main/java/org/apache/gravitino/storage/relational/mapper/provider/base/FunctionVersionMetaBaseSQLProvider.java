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
package org.apache.gravitino.storage.relational.mapper.provider.base;

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.FunctionMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FunctionVersionMetaMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.po.FunctionVersionPO;
import org.apache.ibatis.annotations.Param;

public class FunctionVersionMetaBaseSQLProvider {

  public String insertFunctionVersionMeta(
      @Param("functionVersionMeta") FunctionVersionPO functionVersionPO) {
    return "INSERT INTO "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " (metalake_id, catalog_id, schema_id, function_id, version,"
        + " function_comment, definitions, audit_info, deleted_at)"
        + " VALUES (#{functionVersionMeta.metalakeId}, #{functionVersionMeta.catalogId},"
        + " #{functionVersionMeta.schemaId}, #{functionVersionMeta.functionId},"
        + " #{functionVersionMeta.functionVersion}, #{functionVersionMeta.functionComment},"
        + " #{functionVersionMeta.definitions}, #{functionVersionMeta.auditInfo},"
        + " #{functionVersionMeta.deletedAt})";
  }

  public String softDeleteFunctionVersionMetasBySchemaIds(
      @Param("schemaIds") List<Long> schemaIds) {
    return "<script>"
        // History follows the stable entity ID, not the parent recorded in each snapshot.
        // Include deleted roots: cascade cleanup soft-deletes roots before their versions.
        + softDeleteByFunctionIds(
            "SELECT function_id FROM "
                + FunctionMetaMapper.TABLE_NAME
                + " WHERE schema_id IN ("
                + "<foreach collection='schemaIds' item='schemaId' separator=','>"
                + "#{schemaId}"
                + "</foreach>"
                + ")")
        + "</script>";
  }

  public String softDeleteFunctionVersionMetasByCatalogId(@Param("catalogId") Long catalogId) {
    return softDeleteByFunctionIds(
        "SELECT function_id FROM "
            + FunctionMetaMapper.TABLE_NAME
            + " WHERE catalog_id = #{catalogId}");
  }

  public String softDeleteFunctionVersionMetasByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return softDeleteByFunctionIds(
        "SELECT function_id FROM "
            + FunctionMetaMapper.TABLE_NAME
            + " WHERE metalake_id = #{metalakeId}");
  }

  public String deleteFunctionVersionMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  public String selectFunctionVersionsByRetentionCount(
      @Param("versionRetentionCount") Long versionRetentionCount) {
    return "SELECT function_id as functionId,"
        + " MAX(version) as version"
        + " FROM "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " WHERE version > #{versionRetentionCount} AND deleted_at = 0"
        + " GROUP BY function_id";
  }

  public String softDeleteFunctionVersionsByRetentionLine(
      @Param("functionId") Long functionId,
      @Param("versionRetentionLine") long versionRetentionLine,
      @Param("limit") int limit) {
    return "UPDATE "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE function_id = #{functionId} AND version <= #{versionRetentionLine}"
        + " AND deleted_at = 0 LIMIT #{limit}";
  }

  public String softDeleteFunctionVersionsByFunctionId(@Param("functionId") Long functionId) {
    return "UPDATE "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE function_id = #{functionId} AND deleted_at = 0";
  }

  /**
   * Builds the statement soft-deleting the live rows of the functions a subquery selects.
   *
   * @param functionIds subquery selecting the IDs
   * @return the SQL statement
   */
  protected String softDeleteByFunctionIds(String functionIds) {
    return "UPDATE "
        + FunctionVersionMetaMapper.TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE function_id IN ("
        + functionIds
        + ") AND deleted_at = 0";
  }
}
