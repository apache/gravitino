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
package org.apache.gravitino.storage.relational.mapper;

import java.util.List;
import javax.annotation.Nullable;
import org.apache.gravitino.Entity;
import org.apache.gravitino.storage.relational.po.GroupOwnerRelPO;
import org.apache.gravitino.storage.relational.po.GroupPO;
import org.apache.gravitino.storage.relational.po.OwnerRelForDeletion;
import org.apache.gravitino.storage.relational.po.OwnerRelPO;
import org.apache.gravitino.storage.relational.po.UserOwnerRelPO;
import org.apache.gravitino.storage.relational.po.UserPO;
import org.apache.gravitino.storage.relational.po.auth.ChangedOwnerInfo;
import org.apache.gravitino.storage.relational.po.auth.OwnerInfo;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.UpdateProvider;

/**
 * A MyBatis Mapper for owner meta operation SQLs.
 *
 * <p>This interface class is a specification defined by MyBatis. It requires this interface class
 * to identify the corresponding SQLs for execution. We can write SQLs in an additional XML file, or
 * write SQLs with annotations in this interface Mapper. See: <a
 * href="https://mybatis.org/mybatis-3/getting-started.html"></a>
 */
public interface OwnerMetaMapper {

  String OWNER_TABLE_NAME = "owner_meta";

  /**
   * Locks an active metadata object before owner assignment.
   *
   * @return the object ID, or null if the object is no longer active
   */
  @Nullable
  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "selectMetadataObjectIdForUpdate")
  Long selectMetadataObjectIdForUpdate(
      @Param("entityId") Long entityId,
      @Param("metalakeId") Long metalakeId,
      @Param("entityType") Entity.EntityType entityType);

  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "selectUserOwnerMetaByMetadataObjectIdAndType")
  UserPO selectUserOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType);

  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "batchSelectUserOwnerMetaByMetadataObjectIdAndType")
  List<UserOwnerRelPO> batchSelectUserOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectIds") List<Long> metadataObjectIds,
      @Param("metadataObjectType") String metadataObjectType);

  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "selectGroupOwnerMetaByMetadataObjectIdAndType")
  GroupPO selectGroupOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType);

  /**
   * Selects group owners for the specified metadata objects.
   *
   * @param metadataObjectIds IDs of the metadata objects
   * @param metadataObjectType type of the metadata objects
   * @return group owners with their owned metadata object IDs
   */
  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "batchSelectGroupOwnerMetaByMetadataObjectIdAndType")
  List<GroupOwnerRelPO> batchSelectGroupOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectIds") List<Long> metadataObjectIds,
      @Param("metadataObjectType") String metadataObjectType);

  @InsertProvider(type = OwnerMetaSQLProviderFactory.class, method = "insertOwnerRel")
  void insertOwnerRel(@Param("ownerRelPO") OwnerRelPO ownerRelPO);

  @InsertProvider(type = OwnerMetaSQLProviderFactory.class, method = "batchInsertOwnerRels")
  void batchInsertOwnerRels(@Param("ownerRelPOs") List<OwnerRelPO> ownerRelPOs);

  /**
   * Returns the newest deleted_at among the owner rows of the given objects that are not older than
   * the current time, or 0 if there is none.
   *
   * @param deletions the objects whose owner rows are read
   * @return the newest deleted_at
   */
  @SelectProvider(type = OwnerMetaSQLProviderFactory.class, method = "selectLatestOwnerRetiredAt")
  long selectLatestOwnerRetiredAt(@Param("deletions") List<OwnerRelForDeletion> deletions);

  /**
   * Retires the live owner rows of the given objects with a deleted_at that is not older than the
   * given value.
   *
   * @param deletions the objects whose live owner rows are retired
   * @param earliestRetiredAt the smallest deleted_at the retired rows may get
   */
  @UpdateProvider(type = OwnerMetaSQLProviderFactory.class, method = "retireOwnerRelsNotBefore")
  void retireOwnerRelsNotBefore(
      @Param("deletions") List<OwnerRelForDeletion> deletions,
      @Param("earliestRetiredAt") long earliestRetiredAt);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "batchSoftDeleteOwnerRelByMetadataObjects")
  void batchSoftDeleteOwnerRelByMetadataObjects(
      @Param("deletions") List<OwnerRelForDeletion> deletions);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelByMetadataObjectIdAndType")
  void softDeleteOwnerRelByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelByOwnerIdAndType")
  void softDeleteOwnerRelByOwnerIdAndType(
      @Param("ownerId") Long ownerId, @Param("ownerType") String ownerType);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelByMetalakeId")
  void softDeleteOwnerRelByMetalakeId(@Param("metalakeId") Long metalakeId);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelByCatalogId")
  void softDeleteOwnerRelByCatalogId(
      @Param("metalakeId") Long metalakeId, @Param("catalogId") Long catalogId);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelBySchemaIds")
  void softDeleteOwnerRelBySchemaIds(
      @Param("metalakeId") Long metalakeId, @Param("schemaIds") List<Long> schemaIds);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "softDeleteOwnerRelOfJobsByTemplateId")
  void softDeleteOwnerRelOfJobsByTemplateId(@Param("jobTemplateId") Long jobTemplateId);

  @UpdateProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "deleteOwnerMetasByLegacyTimeline")
  Integer deleteOwnerMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit);

  @SelectProvider(
      type = OwnerMetaSQLProviderFactory.class,
      method = "selectOwnerByMetadataObjectIdAndType")
  OwnerInfo selectOwnerByMetadataObjectIdAndType(
      @Param("metadataObjectId") long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType);

  /**
   * Reads live ownership assignments, newest first for each object, matching the single-object
   * lookup even when multiple assignments are live.
   *
   * @param ids stable metadata object IDs
   * @param type the metadata object type
   * @return object and owner identities ordered by object and assignment recency
   */
  @Select(
      """
      <script>
      SELECT metadata_object_id AS metadataObjectId, owner_id AS ownerId, owner_type AS ownerType
      FROM owner_meta
      WHERE metadata_object_type=#{type} AND deleted_at=0 AND metadata_object_id IN
      <foreach item="id" collection="ids" open="(" separator="," close=")">#{id}</foreach>
      ORDER BY metadata_object_id, updated_at DESC, id DESC
      </script>
      """)
  List<OwnerRelPO> listCurrentOwnerAssignments(
      @Param("ids") List<Long> ids, @Param("type") String type);

  /** Resolves the current term identity and owner in one read, including after name reuse. */
  @SelectProvider(type = OwnerMetaSQLProviderFactory.class, method = "selectGlossaryTermOwner")
  OwnerInfo selectGlossaryTermOwner(@Param("metalake") String metalake, @Param("key") String key);

  @SelectProvider(type = OwnerMetaSQLProviderFactory.class, method = "selectChangedOwners")
  List<ChangedOwnerInfo> selectChangedOwners(
      @Param("lastConsumedUpdatedAt") long lastConsumedUpdatedAt,
      @Param("lastConsumedUpdatedAtId") long lastConsumedUpdatedAtId);

  @SelectProvider(type = OwnerMetaSQLProviderFactory.class, method = "selectMaxChangedOwner")
  ChangedOwnerInfo selectMaxChangedOwner();
}
