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
import org.apache.gravitino.semantic.SemanticModelRevisionSelector;
import org.apache.gravitino.storage.relational.po.SemanticModelPO;
import org.apache.gravitino.storage.relational.po.SemanticModelVersionInfoPO;
import org.apache.ibatis.annotations.DeleteProvider;
import org.apache.ibatis.annotations.InsertProvider;
import org.apache.ibatis.annotations.One;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.SelectProvider;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.annotations.UpdateProvider;

/** A MyBatis mapper for Semantic Model identity metadata operations. */
public interface SemanticModelMetaMapper {

  /** The Semantic Model identity table name. */
  String TABLE_NAME = "semantic_model_meta";

  /** The Semantic Model version snapshot table name. */
  String VERSION_TABLE_NAME = "semantic_model_version_info";

  /** Declares the nested result mapping for a Semantic Model version snapshot. */
  @Results(
      id = "mapToSemanticModelVersionInfoPO",
      value = {
        @Result(property = "id", column = "id", id = true),
        @Result(property = "metalakeId", column = "version_metalake_id"),
        @Result(property = "catalogId", column = "version_catalog_id"),
        @Result(property = "schemaId", column = "version_schema_id"),
        @Result(property = "semanticModelId", column = "version_semantic_model_id"),
        @Result(property = "version", column = "version"),
        @Result(property = "publicationStatus", column = "publication_status"),
        @Result(property = "publishedBy", column = "published_by"),
        @Result(property = "publishedAt", column = "published_at"),
        @Result(property = "semanticModelComment", column = "semantic_model_comment"),
        @Result(property = "datasets", column = "datasets"),
        @Result(property = "relationships", column = "relationships"),
        @Result(property = "metrics", column = "metrics"),
        @Result(property = "aiContext", column = "ai_context"),
        @Result(property = "customExtensions", column = "custom_extensions"),
        @Result(property = "properties", column = "properties"),
        @Result(property = "auditInfo", column = "version_audit_info"),
        @Result(property = "deletedAt", column = "version_deleted_at")
      })
  @Select("SELECT 1")
  SemanticModelVersionInfoPO mapToSemanticModelVersionInfoPO();

  /** Lists current Semantic Model snapshots under a schema ID. */
  @Results(
      id = "semanticModelPOResultMap",
      value = {
        @Result(property = "semanticModelId", column = "semantic_model_id", id = true),
        @Result(property = "semanticModelName", column = "semantic_model_name"),
        @Result(property = "metalakeId", column = "metalake_id"),
        @Result(property = "catalogId", column = "catalog_id"),
        @Result(property = "schemaId", column = "schema_id"),
        @Result(property = "currentVersion", column = "current_version"),
        @Result(property = "activeVersion", column = "active_version"),
        @Result(property = "lastVersion", column = "last_version"),
        @Result(property = "auditInfo", column = "audit_info"),
        @Result(property = "deletedAt", column = "deleted_at"),
        @Result(
            property = "semanticModelVersionInfoPO",
            javaType = SemanticModelVersionInfoPO.class,
            column =
                "{id,version_metalake_id,version_catalog_id,version_schema_id,"
                    + "version_semantic_model_id,version,publication_status,published_by,published_at,"
                    + "semantic_model_comment,datasets,relationships,metrics,ai_context,"
                    + "custom_extensions,properties,"
                    + "version_audit_info,version_deleted_at}",
            one = @One(resultMap = "mapToSemanticModelVersionInfoPO"))
      })
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "listSemanticModelPOsBySchemaId")
  List<SemanticModelPO> listSemanticModelPOsBySchemaId(
      @Param("schemaId") Long schemaId,
      @Param("selector") @Nullable SemanticModelRevisionSelector selector);

  /**
   * Lists active Semantic Model identities by stable IDs without loading definition snapshots.
   *
   * @param semanticModelIds the IDs to look up
   * @return active identity rows
   */
  @Select({
    "<script>",
    "SELECT semantic_model_id AS semanticModelId, semantic_model_name AS semanticModelName,",
    "schema_id AS schemaId FROM " + TABLE_NAME + " WHERE deleted_at = 0 AND semantic_model_id IN",
    "<foreach collection='semanticModelIds' item='id' open='(' separator=',' close=')'>#{id}</foreach>",
    "</script>"
  })
  List<SemanticModelPO> listSemanticModelPOsByIds(
      @Param("semanticModelIds") List<Long> semanticModelIds);

  /**
   * Lists active versions of live Semantic Models in one schema by name without loading definition
   * snapshots.
   *
   * @param metalakeName the metalake name
   * @param catalogName the catalog name
   * @param schemaName the physical schema name
   * @param semanticModelNames the model names to look up
   * @return identity rows carrying each model's name and active version
   */
  @Select({
    "<script>",
    "SELECT smm.semantic_model_name AS semanticModelName, smm.active_version AS activeVersion",
    "FROM " + TABLE_NAME + " smm",
    "INNER JOIN " + SchemaMetaMapper.TABLE_NAME + " sm",
    "  ON smm.schema_id = sm.schema_id AND sm.deleted_at = 0",
    "INNER JOIN " + CatalogMetaMapper.TABLE_NAME + " cm",
    "  ON sm.catalog_id = cm.catalog_id AND cm.deleted_at = 0",
    "INNER JOIN " + MetalakeMetaMapper.TABLE_NAME + " mm",
    "  ON cm.metalake_id = mm.metalake_id AND mm.deleted_at = 0",
    "WHERE mm.metalake_name = #{metalakeName}",
    "  AND cm.catalog_name = #{catalogName}",
    "  AND sm.schema_name = #{schemaName}",
    "  AND smm.deleted_at = 0",
    "  AND smm.semantic_model_name IN",
    "<foreach collection='semanticModelNames' item='name' open='(' separator=',' close=')'>"
        + "#{name}</foreach>",
    "</script>"
  })
  List<SemanticModelPO> listActiveVersionsByFullQualifiedNames(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("semanticModelNames") List<String> semanticModelNames);

  /** Lists current Semantic Model snapshots under a fully qualified schema name. */
  @ResultMap("semanticModelPOResultMap")
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "listSemanticModelPOsByFullQualifiedName")
  List<SemanticModelPO> listSemanticModelPOsByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("selector") @Nullable SemanticModelRevisionSelector selector);

  /** Selects an active Semantic Model ID by schema ID and name. */
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelIdBySchemaIdAndName")
  Long selectSemanticModelIdBySchemaIdAndName(
      @Param("schemaId") Long schemaId, @Param("semanticModelName") String semanticModelName);

  /** Selects a current Semantic Model snapshot by schema ID and name. */
  @ResultMap("semanticModelPOResultMap")
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelMetaBySchemaIdAndName")
  SemanticModelPO selectSemanticModelMetaBySchemaIdAndName(
      @Param("schemaId") Long schemaId,
      @Param("semanticModelName") String semanticModelName,
      @Param("selector") @Nullable SemanticModelRevisionSelector selector);

  /** Selects and locks an active Semantic Model identity by schema ID and name. */
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelMetaBySchemaIdAndNameForUpdate")
  SemanticModelPO selectSemanticModelMetaBySchemaIdAndNameForUpdate(
      @Param("schemaId") Long schemaId, @Param("semanticModelName") String semanticModelName);

  /** Selects a current Semantic Model snapshot by stable ID. */
  @ResultMap("semanticModelPOResultMap")
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelMetaById")
  SemanticModelPO selectSemanticModelMetaById(
      @Param("semanticModelId") Long semanticModelId,
      @Param("selector") SemanticModelRevisionSelector selector);

  /** Selects and locks a Semantic Model identity by stable ID. */
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelMetaByIdForUpdate")
  SemanticModelPO selectSemanticModelMetaByIdForUpdate(
      @Param("semanticModelId") Long semanticModelId);

  /** Selects a current Semantic Model snapshot by fully qualified name. */
  @ResultMap("semanticModelPOResultMap")
  @SelectProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "selectSemanticModelByFullQualifiedName")
  SemanticModelPO selectSemanticModelByFullQualifiedName(
      @Param("metalakeName") String metalakeName,
      @Param("catalogName") String catalogName,
      @Param("schemaName") String schemaName,
      @Param("semanticModelName") String semanticModelName,
      @Param("selector") @Nullable SemanticModelRevisionSelector selector);

  /** Inserts a Semantic Model identity row. */
  @InsertProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "insertSemanticModelMeta")
  void insertSemanticModelMeta(@Param("semanticModelMeta") SemanticModelPO semanticModelPO);

  /** Updates a Semantic Model identity while its current version is unchanged. */
  @UpdateProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "updateSemanticModelMeta")
  Integer updateSemanticModelMeta(
      @Param("newSemanticModelMeta") SemanticModelPO newSemanticModelPO,
      @Param("oldSemanticModelMeta") SemanticModelPO oldSemanticModelPO);

  /**
   * Renames an identity that still has the observed name and optional expected revision, moving it
   * to another schema when {@code newSchemaId} is given.
   */
  @Update(
      """
      <script>
      UPDATE semantic_model_meta SET semantic_model_name = #{newName}, audit_info = #{auditInfo}
      <if test="newSchemaId != null">, schema_id = #{newSchemaId}</if>
      WHERE semantic_model_id = #{observed.semanticModelId}
        AND semantic_model_name = #{observed.semanticModelName}
        AND schema_id = #{observed.schemaId} AND deleted_at = 0
      <if test="expectedRevision != null">AND current_version = #{expectedRevision}</if>
      </script>
      """)
  int renameSemanticModel(
      @Param("observed") SemanticModelPO observed,
      @Param("newName") String newName,
      @Param("newSchemaId") @Nullable Long newSchemaId,
      @Param("auditInfo") String auditInfo,
      @Param("expectedRevision") @Nullable Integer expectedRevision);

  /** Activates a revision if it is still the latest saved revision. */
  @Update(
      """
      UPDATE semantic_model_meta SET active_version = #{revision}
      WHERE semantic_model_id = #{modelId} AND current_version = #{revision} AND deleted_at = 0
      """)
  int activateRevision(@Param("modelId") long modelId, @Param("revision") int revision);

  /** Soft-deletes a Semantic Model identity by stable ID, observed name, and observed schema. */
  @UpdateProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "softDeleteSemanticModelMetasBySemanticModelId")
  Integer softDeleteSemanticModelMetasBySemanticModelId(
      @Param("semanticModelId") Long semanticModelId,
      @Param("semanticModelName") String semanticModelName,
      @Param("schemaId") Long schemaId);

  /** Soft-deletes Semantic Model identities under a metalake. */
  @UpdateProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "softDeleteSemanticModelMetasByMetalakeId")
  Integer softDeleteSemanticModelMetasByMetalakeId(@Param("metalakeId") Long metalakeId);

  /** Soft-deletes Semantic Model identities under a catalog. */
  @UpdateProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "softDeleteSemanticModelMetasByCatalogId")
  Integer softDeleteSemanticModelMetasByCatalogId(@Param("catalogId") Long catalogId);

  /** Soft-deletes Semantic Model identities under schemas. */
  @UpdateProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "softDeleteSemanticModelMetasBySchemaIds")
  Integer softDeleteSemanticModelMetasBySchemaIds(@Param("schemaIds") List<Long> schemaIds);

  /** Permanently deletes soft-deleted Semantic Model identities older than a timeline. */
  @DeleteProvider(
      type = SemanticModelMetaSQLProviderFactory.class,
      method = "deleteSemanticModelMetasByLegacyTimeline")
  Integer deleteSemanticModelMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit);
}
