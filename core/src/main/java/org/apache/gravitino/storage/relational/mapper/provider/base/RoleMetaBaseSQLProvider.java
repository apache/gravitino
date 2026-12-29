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

import static org.apache.gravitino.storage.relational.mapper.RoleMetaMapper.GROUP_ROLE_RELATION_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.RoleMetaMapper.ROLE_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.RoleMetaMapper.USER_ROLE_RELATION_TABLE_NAME;

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.po.RolePO;
import org.apache.ibatis.annotations.Param;

public class RoleMetaBaseSQLProvider {

  public String selectRoleMetaByMetalakeIdAndName(
      @Param("metalakeId") Long metalakeId, @Param("roleName") String roleName) {
    return "SELECT role_id as roleId, role_name as roleName,"
        + " metalake_id as metalakeId, properties as properties,"
        + " audit_info as auditInfo, current_version as currentVersion,"
        + " last_version as lastVersion, deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " WHERE metalake_id = #{metalakeId} AND role_name = #{roleName}"
        + " AND deleted_at = 0";
  }

  /** Returns SQL that selects an active role by ID. */
  protected String selectRoleMetaById(Long roleId) {
    return "SELECT role_id as roleId, role_name as roleName, metalake_id as metalakeId,"
        + " properties, audit_info as auditInfo, current_version as currentVersion,"
        + " last_version as lastVersion, deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " WHERE role_id = #{roleId} AND deleted_at = 0";
  }

  /** Returns SQL that selects and locks an active role by ID. */
  public String selectRoleMetaByIdForUpdate(@Param("roleId") Long roleId) {
    return selectRoleMetaById(roleId) + " FOR UPDATE";
  }

  /** Returns SQL that selects an active role by ID and locks it for shared access. */
  public String selectRoleMetaByIdForShare(@Param("roleId") Long roleId) {
    return selectRoleMetaById(roleId) + " LOCK IN SHARE MODE";
  }

  public String selectRoleIdByMetalakeIdAndName(
      @Param("metalakeId") Long metalakeId, @Param("roleName") String name) {
    return "SELECT role_id as roleId FROM "
        + ROLE_TABLE_NAME
        + " WHERE metalake_id = #{metalakeId} AND role_name = #{roleName}"
        + " AND deleted_at = 0";
  }

  public String listRolesByUserId(@Param("userId") Long userId) {
    return "SELECT ro.role_id as roleId, ro.role_name as roleName,"
        + " ro.metalake_id as metalakeId, ro.properties as properties,"
        + " ro.audit_info as auditInfo, ro.current_version as currentVersion,"
        + " ro.last_version as lastVersion, ro.deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " ro JOIN "
        + USER_ROLE_RELATION_TABLE_NAME
        + " re ON ro.role_id = re.role_id"
        + " WHERE re.user_id = #{userId}"
        + " AND ro.deleted_at = 0 AND re.deleted_at = 0";
  }

  public String listRolesByGroupId(@Param("groupId") Long groupId) {
    return "SELECT ro.role_id as roleId, ro.role_name as roleName,"
        + " ro.metalake_id as metalakeId, ro.properties as properties,"
        + " ro.audit_info as auditInfo, ro.current_version as currentVersion,"
        + " ro.last_version as lastVersion, ro.deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " ro JOIN "
        + GROUP_ROLE_RELATION_TABLE_NAME
        + " ge ON ro.role_id = ge.role_id"
        + " WHERE ge.group_id = #{groupId}"
        + " AND ro.deleted_at = 0 AND ge.deleted_at = 0";
  }

  public String listRolesByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    return "SELECT DISTINCT ro.role_id as roleId, ro.role_name as roleName,"
        + " ro.metalake_id as metalakeId, ro.properties as properties,"
        + " ro.audit_info as auditInfo, ro.current_version as currentVersion,"
        + " ro.last_version as lastVersion, ro.deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " ro JOIN "
        + SecurableObjectMapper.SECURABLE_OBJECT_TABLE_NAME
        + " se ON ro.role_id = se.role_id"
        + " WHERE se.metadata_object_id = #{metadataObjectId}"
        + " AND se.type = #{metadataObjectType}"
        + " AND ro.deleted_at = 0 AND se.deleted_at = 0";
  }

  public String listRolePOsByMetalake(@Param("metalakeName") String metalakeName) {
    return "SELECT rt.role_id as roleId, rt.role_name as roleName,"
        + " rt.metalake_id as metalakeId, rt.properties as properties,"
        + " rt.audit_info as auditInfo, rt.current_version as currentVersion,"
        + " rt.last_version as lastVersion, rt.deleted_at as deletedAt"
        + " FROM "
        + ROLE_TABLE_NAME
        + " rt JOIN "
        + MetalakeMetaMapper.TABLE_NAME
        + " mt ON rt.metalake_id = mt.metalake_id"
        + " WHERE mt.metalake_name = #{metalakeName}"
        + " AND rt.deleted_at = 0 AND mt.deleted_at = 0";
  }

  public String insertRoleMeta(@Param("roleMeta") RolePO rolePO) {
    return "INSERT INTO "
        + ROLE_TABLE_NAME
        + " (role_id, role_name,"
        + " metalake_id, properties,"
        + " audit_info, current_version, last_version, deleted_at)"
        + " VALUES ("
        + " #{roleMeta.roleId},"
        + " #{roleMeta.roleName},"
        + " #{roleMeta.metalakeId},"
        + " #{roleMeta.properties},"
        + " #{roleMeta.auditInfo},"
        + " #{roleMeta.currentVersion},"
        + " #{roleMeta.lastVersion},"
        + " #{roleMeta.deletedAt}"
        + " )";
  }

  public String insertRoleMetaOnDuplicateKeyUpdate(@Param("roleMeta") RolePO rolePO) {
    return "INSERT INTO "
        + ROLE_TABLE_NAME
        + " (role_id, role_name,"
        + " metalake_id, properties,"
        + " audit_info, current_version, last_version, deleted_at)"
        + " VALUES ("
        + " #{roleMeta.roleId},"
        + " #{roleMeta.roleName},"
        + " #{roleMeta.metalakeId},"
        + " #{roleMeta.properties},"
        + " #{roleMeta.auditInfo},"
        + " #{roleMeta.currentVersion},"
        + " #{roleMeta.lastVersion},"
        + " #{roleMeta.deletedAt}"
        + " ) ON DUPLICATE KEY UPDATE"
        + " role_name = #{roleMeta.roleName},"
        + " metalake_id = #{roleMeta.metalakeId},"
        + " properties = #{roleMeta.properties},"
        + " audit_info = #{roleMeta.auditInfo},"
        // Advance rather than reset the OCC token so a writer holding a pre-overwrite snapshot
        // cannot pass a later compare-and-set (an ABA conflict).
        + " last_version = current_version + 1,"
        + " current_version = current_version + 1,"
        + " deleted_at = #{roleMeta.deletedAt}";
  }

  public String updateRoleMeta(
      @Param("newRoleMeta") RolePO newRolePO, @Param("oldRoleMeta") RolePO oldRolePO) {
    return "UPDATE "
        + ROLE_TABLE_NAME
        + " SET role_name = #{newRoleMeta.roleName},"
        + " metalake_id = #{newRoleMeta.metalakeId},"
        + " properties = #{newRoleMeta.properties},"
        + " audit_info = #{newRoleMeta.auditInfo},"
        + " current_version = #{newRoleMeta.currentVersion},"
        + " last_version = #{newRoleMeta.lastVersion},"
        + " deleted_at = #{newRoleMeta.deletedAt}"
        + " WHERE role_id = #{oldRoleMeta.roleId}"
        + " AND current_version = #{oldRoleMeta.currentVersion}"
        + " AND deleted_at = 0";
  }

  public String softDeleteRoleMetaByRoleId(
      @Param("roleId") Long roleId, @Param("currentVersion") Long currentVersion) {
    return "UPDATE "
        + ROLE_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE role_id = #{roleId}"
        + " AND current_version = #{currentVersion} AND deleted_at = 0";
  }

  public String softDeleteRoleMetasByMetalakeId(@Param("metalakeId") Long metalakeId) {
    return "UPDATE "
        + ROLE_TABLE_NAME
        + " SET deleted_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE metalake_id = #{metalakeId} AND deleted_at = 0";
  }

  public String deleteRoleMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    return "DELETE FROM "
        + ROLE_TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  public String touchRoleUpdatedAt(@Param("roleId") long roleId) {
    return "UPDATE "
        + ROLE_TABLE_NAME
        + " SET updated_at = "
        + DatabaseTimeSQL.MYSQL
        + " WHERE role_id = #{roleId} AND deleted_at = 0";
  }

  public String batchGetRoleUpdatedAt(@Param("roleIds") List<Long> roleIds) {
    if (roleIds == null || roleIds.isEmpty()) {
      return "SELECT role_id as roleId, role_name as roleName, updated_at as updatedAt FROM "
          + ROLE_TABLE_NAME
          + " WHERE 1 = 0";
    }
    return "<script>SELECT role_id as roleId, role_name as roleName, updated_at as updatedAt FROM "
        + ROLE_TABLE_NAME
        + " WHERE role_id IN <foreach item='id' collection='roleIds' open='(' separator=','"
        + " close=')'>#{id}</foreach> AND deleted_at = 0</script>";
  }

  /**
   * Returns a single-statement role and privilege snapshot by name.
   *
   * @param metalakeId the metalake ID
   * @param roleName the role name
   * @return the aggregate select SQL
   */
  public String selectRoleWithPrivilegesByMetalakeIdAndName(
      @Param("metalakeId") Long metalakeId, @Param("roleName") String roleName) {
    return withPrivileges(selectRoleMetaByMetalakeIdAndName(metalakeId, roleName));
  }

  /**
   * Returns matching roles together with all their privileges.
   *
   * @param metadataObjectId the metadata object ID
   * @param metadataObjectType the metadata object type
   * @return the aggregate select SQL
   */
  public String listRolesWithPrivilegesByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    return withPrivileges(listRolesByMetadataObjectIdAndType(metadataObjectId, metadataObjectType));
  }

  /**
   * Returns role snapshots containing only direct privileges on the requested resource.
   *
   * @param metadataObjectId the resource ID
   * @param metadataObjectType the resource type
   * @return the scoped snapshot query
   */
  public String listRolesWithResourcePrivileges(Long metadataObjectId, String metadataObjectType) {
    return withPrivileges(listRolesByMetadataObjectIdAndType(metadataObjectId, metadataObjectType))
        + " AND p.metadata_object_id = #{metadataObjectId}"
        + " AND p.type = #{metadataObjectType}";
  }

  private String withPrivileges(String roleSql) {
    // Role overwrites replace their privilege rows. Resolve both from one statement snapshot,
    // including empty roles, rather than combining a root read with a later privilege read.
    return "SELECT r.*, p.id AS priv_relationId, p.role_id AS priv_roleId, p.metadata_object_id AS"
        + " priv_metadataObjectId, p.type AS priv_type, p.privilege_names AS"
        + " priv_privilegeNames, p.privilege_conditions AS priv_privilegeConditions,"
        + " p.current_version AS priv_currentVersion, p.last_version AS priv_lastVersion,"
        + " p.deleted_at AS priv_deletedAt FROM ("
        + roleSql
        + ") r LEFT JOIN "
        + SecurableObjectMapper.SECURABLE_OBJECT_TABLE_NAME
        + " p"
        + " ON r.roleId = p.role_id AND p.deleted_at = 0";
  }

  /**
   * Builds a batch compare-and-set for role privilege changes. Callers must roll back if any role
   * fails the version check.
   *
   * @param roles the observed role snapshots with updated audit information
   * @return the batch update
   */
  public String batchCompareAndSetPrivileges(@Param("roles") List<RolePO> roles) {
    return batchCompareAndSetPrivilegesSql(DatabaseTimeSQL.MYSQL);
  }

  /**
   * Builds a batch update using the storage dialect's timestamp expression.
   *
   * @param databaseTime the SQL expression for the current database time
   * @return the batch update
   */
  protected String batchCompareAndSetPrivilegesSql(String databaseTime) {
    return "<script>UPDATE "
        + ROLE_TABLE_NAME
        + " SET audit_info = CASE role_id"
        + " <foreach collection='roles' item='role'>"
        + " WHEN #{role.roleId} THEN #{role.auditInfo}"
        + " </foreach> END,"
        + " last_version = current_version + 1, current_version = current_version + 1,"
        + " updated_at = "
        + databaseTime
        + " WHERE deleted_at = 0 AND "
        + " <foreach collection='roles' item='role' open='(' close=')' separator=' OR '>"
        + " (role_id = #{role.roleId} AND current_version = #{role.currentVersion})"
        + " </foreach></script>";
  }

  /** Returns SQL for reading the specified roles and their privileges. */
  public String listRolePrivilegeSnapshots(long metalakeId, List<String> names) {
    return "<script>"
        + withPrivileges(
            "SELECT role_id AS roleId, role_name AS roleName, metalake_id AS metalakeId,"
                + " properties, audit_info AS auditInfo, current_version AS currentVersion,"
                + " last_version AS lastVersion, deleted_at AS deletedAt FROM "
                + ROLE_TABLE_NAME
                + " WHERE metalake_id = #{metalakeId} AND deleted_at = 0 AND role_name IN "
                + "<foreach collection='names' item='name' open='(' close=')' separator=','>"
                + "#{name}</foreach>")
        + "</script>";
  }
}
