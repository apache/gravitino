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

import static org.apache.gravitino.storage.relational.mapper.PolicyTagRelMapper.POLICY_TAG_RELATION_TABLE_NAME;

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.PolicyMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TagMetaMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.po.PolicyTagRelPO;
import org.apache.ibatis.annotations.Param;

/** Base SQL provider for policy-to-tag relations. */
public class PolicyTagRelBaseSQLProvider {

  /** Returns SQL for listing relations anchored by tag names. */
  public String listByTagNames(
      @Param("metalakeName") String metalakeName, @Param("tagNames") List<String> tagNames) {
    return listRelations("tm.metalake_id", "tm.tag_name", "tagNames", "tagName");
  }

  /** Returns SQL for listing relations anchored by policy names. */
  public String listByPolicyNames(
      @Param("metalakeName") String metalakeName, @Param("policyNames") List<String> policyNames) {
    return listRelations("pm.metalake_id", "pm.policy_name", "policyNames", "policyName");
  }

  /** Returns SQL for getting one active relation. */
  public String getByPolicyIdAndTagId(
      @Param("policyId") Long policyId, @Param("tagId") Long tagId) {
    return selectColumns()
        + joins()
        + " WHERE ptr.policy_id = #{policyId} AND ptr.tag_id = #{tagId}"
        + activePredicates();
  }

  /** Returns SQL for listing read-restriction policy types referencing a tag. */
  public String listReadRestrictionPolicyTypesByTagId(@Param("tagId") Long tagId) {
    return "SELECT DISTINCT LOWER(pm.policy_type) FROM "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " ptr JOIN "
        + PolicyMetaMapper.POLICY_META_TABLE_NAME
        + " pm ON ptr.policy_id = pm.policy_id"
        + " WHERE ptr.tag_id = #{tagId} AND ptr.deleted_at = 0 AND pm.deleted_at = 0"
        + " AND LOWER(pm.policy_type) IN ('system_row_filter', 'system_column_mask')"
        + " ORDER BY LOWER(pm.policy_type)";
  }

  /** Returns SQL for inserting one relation if the active pair does not exist. */
  public String insertIfAbsent(@Param("relation") PolicyTagRelPO relation) {
    return "INSERT IGNORE INTO "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " (policy_id, tag_id, selector, audit_info, current_version, last_version, deleted_at)"
        + " VALUES (#{relation.policyId}, #{relation.tagId}, #{relation.selector},"
        + " #{relation.auditInfo}, #{relation.currentVersion}, #{relation.lastVersion},"
        + " #{relation.deletedAt})";
  }

  /** Returns SQL for soft-deleting one relation with a version CAS. */
  public String softDeleteByIdAndVersion(@Param("relation") PolicyTagRelPO relation) {
    return "UPDATE "
        + POLICY_TAG_RELATION_TABLE_NAME
        // Advance the OCC token in the same statement as the soft delete. Assign last_version
        // first so MySQL computes both columns from the version observed before this update.
        + " SET last_version = current_version + 1,"
        + " current_version = current_version + 1,"
        + " deleted_at = "
        + deletedAtNowExpression()
        + " WHERE id = #{relation.id} AND current_version = #{relation.currentVersion}"
        + " AND deleted_at = 0";
  }

  /** Returns SQL for soft-deleting relations when a metalake is deleted. */
  public String softDeleteByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return "UPDATE "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " SET deleted_at = "
        + deletedAtNowExpression()
        + " WHERE EXISTS (SELECT * FROM "
        + PolicyMetaMapper.POLICY_META_TABLE_NAME
        + " pm WHERE pm.metalake_id = #{metalakeId} AND pm.policy_id = "
        + POLICY_TAG_RELATION_TABLE_NAME
        + ".policy_id)"
        + " AND deleted_at = 0";
  }

  /** Returns SQL for soft-deleting tag relations when a policy is deleted. */
  public String softDeleteByPolicyId(@Param("policyId") Long policyId) {
    return "UPDATE "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " SET deleted_at = "
        + deletedAtNowExpression()
        + " WHERE policy_id = #{policyId} AND deleted_at = 0";
  }

  /** Returns SQL for soft-deleting policy relations when a tag is deleted. */
  public String softDeleteByTagId(@Param("tagId") Long tagId) {
    return "UPDATE "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " SET deleted_at = "
        + deletedAtNowExpression()
        + " WHERE tag_id = #{tagId} AND deleted_at = 0";
  }

  /** Returns SQL for physically deleting expired relation rows. */
  public String deleteByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  /** Returns the database expression for the current epoch-millisecond timestamp. */
  protected String deletedAtNowExpression() {
    return DatabaseTimeSQL.MYSQL;
  }

  private String listRelations(
      String metalakeIdColumn, String nameColumn, String collection, String item) {
    return "<script>"
        + selectColumns()
        + joins()
        + " WHERE "
        + metalakeIdColumn
        + " IN (SELECT mm.metalake_id FROM "
        + MetalakeMetaMapper.TABLE_NAME
        + " mm WHERE mm.metalake_name = #{metalakeName} AND mm.deleted_at = 0)"
        + " AND "
        + nameColumn
        + " IN <foreach item='"
        + item
        + "' collection='"
        + collection
        + "' open='(' separator=',' close=')'>#{"
        + item
        + "}</foreach>"
        + activePredicates()
        + " ORDER BY tm.tag_name, pm.policy_name"
        + "</script>";
  }

  private String selectColumns() {
    return "SELECT ptr.id AS id, ptr.policy_id AS policyId, pm.policy_name AS policyName,"
        + " ptr.tag_id AS tagId, tm.tag_name AS tagName, ptr.selector,"
        + " ptr.audit_info AS auditInfo, ptr.current_version AS currentVersion,"
        + " ptr.last_version AS lastVersion, ptr.deleted_at AS deletedAt";
  }

  private String joins() {
    return " FROM "
        + POLICY_TAG_RELATION_TABLE_NAME
        + " ptr JOIN "
        + PolicyMetaMapper.POLICY_META_TABLE_NAME
        + " pm ON ptr.policy_id = pm.policy_id JOIN "
        + TagMetaMapper.TAG_TABLE_NAME
        + " tm ON ptr.tag_id = tm.tag_id";
  }

  private String activePredicates() {
    return " AND ptr.deleted_at = 0 AND pm.deleted_at = 0 AND tm.deleted_at = 0";
  }
}
