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

import static org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper.OWNER_TABLE_NAME;

import java.util.List;
import org.apache.gravitino.storage.relational.mapper.CatalogMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FilesetMetaMapper;
import org.apache.gravitino.storage.relational.mapper.FunctionMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GlossaryTermMetaMapper;
import org.apache.gravitino.storage.relational.mapper.GroupMetaMapper;
import org.apache.gravitino.storage.relational.mapper.JobMetaMapper;
import org.apache.gravitino.storage.relational.mapper.MetalakeMetaMapper;
import org.apache.gravitino.storage.relational.mapper.ModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SchemaMetaMapper;
import org.apache.gravitino.storage.relational.mapper.SemanticModelMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TableColumnMapper;
import org.apache.gravitino.storage.relational.mapper.TableMetaMapper;
import org.apache.gravitino.storage.relational.mapper.TopicMetaMapper;
import org.apache.gravitino.storage.relational.mapper.UserMetaMapper;
import org.apache.gravitino.storage.relational.mapper.ViewMetaMapper;
import org.apache.gravitino.storage.relational.mapper.provider.DatabaseTimeSQL;
import org.apache.gravitino.storage.relational.mapper.provider.MetadataObjectSQL;
import org.apache.gravitino.storage.relational.po.OwnerRelForDeletion;
import org.apache.gravitino.storage.relational.po.OwnerRelPO;
import org.apache.ibatis.annotations.Param;

public class OwnerMetaBaseSQLProvider {
  protected String currentTimestampMillisExpression() {
    return DatabaseTimeSQL.MYSQL;
  }

  /**
   * Returns a deleted_at that is newer than every retired owner row of the same object. A
   * millisecond clock can repeat a value when owner changes happen in quick succession, which would
   * break the owner_meta unique key. Owner writes on one object are serialized by its row lock, so
   * reading the maximum here cannot race another owner change.
   *
   * @param now the current-time expression for this database
   * @return an expression for a deleted_at newer than any retired row of the same object
   */
  protected String newerRetiredAtExpression(String now) {
    return "GREATEST("
        + now
        + ", (SELECT COALESCE(MAX(retired.deleted_at), 0) + 1 FROM "
        + OWNER_TABLE_NAME
        + " retired WHERE retired.metadata_object_id = "
        + OWNER_TABLE_NAME
        + ".metadata_object_id AND retired.metadata_object_type = "
        + OWNER_TABLE_NAME
        + ".metadata_object_type))";
  }

  /**
   * Returns whether the newest deleted_at has to be read by its own statement, because this
   * database cannot read the table it updates in a subquery.
   *
   * @return false if {@link #newerRetiredAtExpression(String)} can be used
   */
  public boolean requiresRetiredAtLookup() {
    return false;
  }

  /**
   * Builds SQL that reads the newest deleted_at among the owner rows of the given objects that are
   * not older than the current time. Older rows cannot collide with a new retirement, and skipping
   * them keeps the lookup small however long the owner history is.
   *
   * @param deletions the objects whose owner rows are read
   * @return the SQL
   */
  public String selectLatestOwnerRetiredAt(
      @Param("deletions") List<OwnerRelForDeletion> deletions) {
    return "<script>"
        + "SELECT COALESCE(MAX(deleted_at), 0) FROM "
        + OWNER_TABLE_NAME
        + " WHERE deleted_at &gt;= "
        + currentTimestampMillisExpression()
        + " AND ("
        + "<foreach collection='deletions' item='t' separator=' OR '>"
        + "(metadata_object_id = #{t.metadataObjectId} AND metadata_object_type = #{t.metadataObjectType})"
        + "</foreach>"
        + ")"
        + "</script>";
  }

  /**
   * Builds SQL that retires live owner rows with a deleted_at not older than the given value.
   *
   * @param deletions the objects whose live owner rows are retired
   * @param earliestRetiredAt the smallest deleted_at the retired rows may get
   * @return the SQL
   */
  public String retireOwnerRelsNotBefore(
      @Param("deletions") List<OwnerRelForDeletion> deletions,
      @Param("earliestRetiredAt") long earliestRetiredAt) {
    String now = currentTimestampMillisExpression();
    return "<script>"
        + "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = GREATEST("
        + now
        + ", #{earliestRetiredAt}), updated_at = "
        + now
        + " WHERE deleted_at = 0 AND ("
        + "<foreach collection='deletions' item='t' separator=' OR '>"
        + "(metadata_object_id = #{t.metadataObjectId} AND metadata_object_type = #{t.metadataObjectType})"
        + "</foreach>"
        + ")"
        + "</script>";
  }

  public String selectUserOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    return "SELECT ut.user_id as userId,"
        + " ut.user_name as userName,"
        + " ut.metalake_id as metalakeId,"
        + " ut.audit_info as auditInfo,"
        + " ut.current_version as currentVersion,"
        + " ut.last_version as lastVersion,"
        + " ut.deleted_at as deletedAt"
        + " FROM "
        + OWNER_TABLE_NAME
        + " ot JOIN "
        + UserMetaMapper.USER_TABLE_NAME
        + " ut ON ut.user_id = ot.owner_id"
        + " WHERE ot.metadata_object_id = #{metadataObjectId} AND"
        + " ot.metadata_object_type = #{metadataObjectType} AND"
        + " ot.owner_type = 'USER' AND"
        + " ot.deleted_at = 0 AND ut.deleted_at = 0";
  }

  public String batchSelectUserOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectIds") List<Long> metadataObjectIds,
      @Param("metadataObjectType") String metadataObjectType) {
    return "<script>"
        + "SELECT ot.metadata_object_id as metadataObjectId,"
        + "ut.user_id as userId, "
        + "ut.user_name as userName, "
        + "ut.metalake_id as metalakeId, "
        + "ut.audit_info as auditInfo, "
        + "ut.current_version as currentVersion, "
        + "ut.last_version as lastVersion, "
        + "ut.deleted_at as deletedAt "
        + "FROM "
        + OWNER_TABLE_NAME
        + " ot LEFT JOIN "
        + UserMetaMapper.USER_TABLE_NAME
        + " ut ON ut.user_id = ot.owner_id "
        + "WHERE "
        + "ot.metadata_object_type = #{metadataObjectType} "
        + "AND ot.owner_type = 'USER' "
        + "AND ot.metadata_object_id IN "
        + "<foreach collection='metadataObjectIds' item='itemId' open='(' separator=',' close=')'>"
        + "#{itemId}"
        + "</foreach> "
        + "AND ot.deleted_at = 0 AND ut.deleted_at = 0 "
        + "</script>";
  }

  public String selectGroupOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    return "SELECT gt.group_id as groupId,"
        + " gt.group_name as groupName,"
        + " gt.metalake_id as metalakeId,"
        + " gt.audit_info as auditInfo,"
        + " gt.current_version as currentVersion,"
        + " gt.last_version as lastVersion,"
        + " gt.deleted_at as deletedAt"
        + " FROM "
        + OWNER_TABLE_NAME
        + " ot JOIN "
        + GroupMetaMapper.GROUP_TABLE_NAME
        + " gt ON gt.group_id = ot.owner_id"
        + " WHERE ot.metadata_object_id = #{metadataObjectId} AND"
        + " ot.metadata_object_type = #{metadataObjectType} AND"
        + " ot.owner_type = 'GROUP' AND"
        + " ot.deleted_at = 0 AND gt.deleted_at = 0";
  }

  /**
   * Builds SQL to select group owners for the specified metadata objects.
   *
   * @param metadataObjectIds IDs of the metadata objects
   * @param metadataObjectType type of the metadata objects
   * @return SQL for selecting group owners
   */
  public String batchSelectGroupOwnerMetaByMetadataObjectIdAndType(
      @Param("metadataObjectIds") List<Long> metadataObjectIds,
      @Param("metadataObjectType") String metadataObjectType) {
    return "<script>"
        + "SELECT ot.metadata_object_id as metadataObjectId,"
        + "gt.group_id as groupId, "
        + "gt.group_name as groupName, "
        + "gt.metalake_id as metalakeId, "
        + "gt.audit_info as auditInfo, "
        + "gt.current_version as currentVersion, "
        + "gt.last_version as lastVersion, "
        + "gt.deleted_at as deletedAt "
        + "FROM "
        + OWNER_TABLE_NAME
        + " ot LEFT JOIN "
        + GroupMetaMapper.GROUP_TABLE_NAME
        + " gt ON gt.group_id = ot.owner_id "
        + "WHERE "
        + "ot.metadata_object_type = #{metadataObjectType} "
        + "AND ot.owner_type = 'GROUP' "
        + "AND ot.metadata_object_id IN "
        + "<foreach collection='metadataObjectIds' item='itemId' open='(' separator=',' close=')'>"
        + "#{itemId}"
        + "</foreach> "
        + "AND ot.deleted_at = 0 AND gt.deleted_at = 0 "
        + "</script>";
  }

  public String insertOwnerRel(@Param("ownerRelPO") OwnerRelPO ownerRelPO) {
    return "INSERT INTO "
        + OWNER_TABLE_NAME
        + " (metalake_id, metadata_object_id, metadata_object_type, owner_id, owner_type,"
        + " audit_info, current_version, last_version, deleted_at, updated_at)"
        + " VALUES ("
        + " #{ownerRelPO.metalakeId},"
        + " #{ownerRelPO.metadataObjectId},"
        + " #{ownerRelPO.metadataObjectType},"
        + " #{ownerRelPO.ownerId},"
        + " #{ownerRelPO.ownerType},"
        + " #{ownerRelPO.auditInfo},"
        + " #{ownerRelPO.currentVersion},"
        + " #{ownerRelPO.lastVersion},"
        + " #{ownerRelPO.deletedAt},"
        + " #{ownerRelPO.updatedAt}"
        + ")";
  }

  public String batchInsertOwnerRels(@Param("ownerRelPOs") List<OwnerRelPO> ownerRelPOs) {
    return "<script>"
        + "INSERT INTO "
        + OWNER_TABLE_NAME
        + " (metalake_id, metadata_object_id, metadata_object_type, owner_id, owner_type,"
        + " audit_info, current_version, last_version, deleted_at, updated_at) VALUES "
        + "<foreach collection='ownerRelPOs' item='po' separator=','>"
        + "(#{po.metalakeId}, #{po.metadataObjectId}, #{po.metadataObjectType},"
        + " #{po.ownerId}, #{po.ownerType}, #{po.auditInfo},"
        + " #{po.currentVersion}, #{po.lastVersion}, #{po.deletedAt}, #{po.updatedAt})"
        + "</foreach>"
        + "</script>";
  }

  public String batchSoftDeleteOwnerRelByMetadataObjects(
      @Param("deletions") List<OwnerRelForDeletion> deletions) {
    String now = currentTimestampMillisExpression();
    return "<script>"
        + "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + now
        + ", updated_at = "
        + now
        + " WHERE deleted_at = 0 AND ("
        + "<foreach collection='deletions' item='t' separator=' OR '>"
        + "(metadata_object_id = #{t.metadataObjectId} AND metadata_object_type = #{t.metadataObjectType})"
        + "</foreach>"
        + ")"
        + "</script>";
  }

  public String softDeleteOwnerRelByMetadataObjectIdAndType(
      @Param("metadataObjectId") Long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    String now = currentTimestampMillisExpression();
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + now
        + ", updated_at = "
        + now
        + " WHERE metadata_object_id = #{metadataObjectId} AND metadata_object_type = #{metadataObjectType} AND deleted_at = 0";
  }

  public String softDeleteOwnerRelByOwnerIdAndType(
      @Param("ownerId") Long ownerId, @Param("ownerType") String ownerType) {
    String now = currentTimestampMillisExpression();
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + now
        + ", updated_at = "
        + now
        + " WHERE owner_id = #{ownerId} AND owner_type = #{ownerType} AND deleted_at = 0";
  }

  public String softDeleteOwnerRelByMetalakeId(@Param("metalakeId") Long metalakeId) {
    String now = currentTimestampMillisExpression();
    // MySQL needs this index to avoid locking owners in other metalakes. H2 ignores the comment.
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " /*! FORCE INDEX (idx_owner_meta_metalake) */ SET deleted_at = "
        + now
        + ", updated_at = "
        + now
        + " WHERE metalake_id = #{metalakeId} AND deleted_at = 0";
  }

  public String softDeleteOwnerRelByCatalogId(
      @Param("metalakeId") Long metalakeId, @Param("catalogId") Long catalogId) {
    String now = currentTimestampMillisExpression();
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " ot /*! FORCE INDEX (idx_owner_meta_metalake) */ SET ot.deleted_at = "
        + now
        + ", ot.updated_at = "
        + now
        + " WHERE ot.metalake_id = #{metalakeId} AND ot.deleted_at = 0 AND EXISTS ("
        + " SELECT ct.catalog_id FROM "
        + CatalogMetaMapper.TABLE_NAME
        + " ct WHERE ct.catalog_id = #{catalogId} AND"
        + " ct.catalog_id = ot.metadata_object_id AND ot.metadata_object_type = 'CATALOG'"
        + " UNION"
        + " SELECT st.catalog_id FROM "
        + SchemaMetaMapper.TABLE_NAME
        + " st WHERE st.catalog_id = #{catalogId} AND"
        + " st.schema_id = ot.metadata_object_id AND ot.metadata_object_type = 'SCHEMA'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            SchemaMetaMapper.TABLE_NAME, "schema_id", "st")
        + " UNION"
        + " SELECT tt.catalog_id FROM "
        + TopicMetaMapper.TABLE_NAME
        + " tt WHERE tt.catalog_id = #{catalogId} AND"
        + " tt.topic_id = ot.metadata_object_id AND ot.metadata_object_type = 'TOPIC'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(TopicMetaMapper.TABLE_NAME, "topic_id", "tt")
        + " UNION"
        + " SELECT tat.catalog_id FROM "
        + TableMetaMapper.TABLE_NAME
        + " tat WHERE tat.catalog_id = #{catalogId} AND"
        + " tat.table_id = ot.metadata_object_id AND ot.metadata_object_type = 'TABLE'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            TableMetaMapper.TABLE_NAME, "table_id", "tat")
        + " UNION"
        + " SELECT ft.catalog_id FROM "
        + FilesetMetaMapper.META_TABLE_NAME
        + " ft WHERE ft.catalog_id = #{catalogId} AND"
        + " ft.fileset_id = ot.metadata_object_id AND ot.metadata_object_type = 'FILESET'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            FilesetMetaMapper.META_TABLE_NAME, "fileset_id", "ft")
        + " UNION"
        + " SELECT mt.catalog_id FROM "
        + ModelMetaMapper.TABLE_NAME
        + " mt WHERE mt.catalog_id = #{catalogId} AND"
        + " mt.model_id = ot.metadata_object_id AND ot.metadata_object_type = 'MODEL'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(ModelMetaMapper.TABLE_NAME, "model_id", "mt")
        + " UNION"
        + " SELECT vt.catalog_id FROM "
        + ViewMetaMapper.TABLE_NAME
        + " vt WHERE vt.catalog_id = #{catalogId} AND"
        + " vt.view_id = ot.metadata_object_id AND ot.metadata_object_type = 'VIEW'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(ViewMetaMapper.TABLE_NAME, "view_id", "vt")
        + " UNION"
        + " SELECT fnt.catalog_id FROM "
        + FunctionMetaMapper.TABLE_NAME
        + " fnt WHERE fnt.catalog_id = #{catalogId} AND"
        + " fnt.function_id = ot.metadata_object_id AND ot.metadata_object_type = 'FUNCTION'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            FunctionMetaMapper.TABLE_NAME, "function_id", "fnt")
        + " UNION"
        + " SELECT cot.catalog_id FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " cot WHERE cot.catalog_id = #{catalogId} AND"
        + " cot.column_id = ot.metadata_object_id AND ot.metadata_object_type = 'COLUMN'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            TableColumnMapper.COLUMN_TABLE_NAME, "column_id", "cot")
        + " UNION"
        + " SELECT smt.catalog_id FROM "
        + SemanticModelMetaMapper.TABLE_NAME
        + " smt WHERE smt.catalog_id = #{catalogId} AND"
        + " smt.semantic_model_id = ot.metadata_object_id AND ot.metadata_object_type = 'SEMANTIC_MODEL'"
        + MetadataObjectSQL.excludeOtherActiveCatalogs(
            SemanticModelMetaMapper.TABLE_NAME, "semantic_model_id", "smt")
        + ")";
  }

  public String softDeleteOwnerRelOfJobsByTemplateId(@Param("jobTemplateId") Long jobTemplateId) {
    String now = currentTimestampMillisExpression();
    // No deleted_at filter on the job rows: the template delete soft-deletes its jobs earlier in
    // the same transaction, and filtering them out would make this a no-op.
    return "UPDATE "
        + OWNER_TABLE_NAME
        + " SET deleted_at = "
        + now
        + ", updated_at = "
        + now
        + " WHERE deleted_at = 0 AND metadata_object_type = 'JOB' AND metadata_object_id IN ("
        + " SELECT job_run_id FROM "
        + JobMetaMapper.TABLE_NAME
        + " WHERE job_template_id = #{jobTemplateId})";
  }

  public String softDeleteOwnerRelBySchemaIds(
      @Param("metalakeId") Long metalakeId, @Param("schemaIds") List<Long> schemaIds) {
    String now = currentTimestampMillisExpression();
    return "<script>"
        + "UPDATE "
        + OWNER_TABLE_NAME
        + " ot /*! FORCE INDEX (idx_owner_meta_metalake) */ SET ot.deleted_at = "
        + now
        + ", ot.updated_at = "
        + now
        + " WHERE ot.metalake_id = #{metalakeId} AND ot.deleted_at = 0 AND EXISTS ("
        + " SELECT st.schema_id FROM "
        + SchemaMetaMapper.TABLE_NAME
        + " st WHERE st.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND st.schema_id = ot.metadata_object_id AND ot.metadata_object_type = 'SCHEMA'"
        + " UNION"
        + " SELECT tt.schema_id FROM "
        + TopicMetaMapper.TABLE_NAME
        + " tt WHERE tt.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND tt.topic_id = ot.metadata_object_id AND ot.metadata_object_type = 'TOPIC'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(TopicMetaMapper.TABLE_NAME, "topic_id", "tt")
        + " UNION"
        + " SELECT tat.schema_id FROM "
        + TableMetaMapper.TABLE_NAME
        + " tat WHERE tat.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND tat.table_id = ot.metadata_object_id AND ot.metadata_object_type = 'TABLE'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(TableMetaMapper.TABLE_NAME, "table_id", "tat")
        + " UNION"
        + " SELECT ft.schema_id FROM "
        + FilesetMetaMapper.META_TABLE_NAME
        + " ft WHERE ft.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND ft.fileset_id = ot.metadata_object_id AND ot.metadata_object_type = 'FILESET'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(
            FilesetMetaMapper.META_TABLE_NAME, "fileset_id", "ft")
        + " UNION"
        + " SELECT mt.schema_id FROM "
        + ModelMetaMapper.TABLE_NAME
        + " mt WHERE mt.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND mt.model_id = ot.metadata_object_id AND ot.metadata_object_type = 'MODEL'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(ModelMetaMapper.TABLE_NAME, "model_id", "mt")
        + " UNION"
        + " SELECT vt.schema_id FROM "
        + ViewMetaMapper.TABLE_NAME
        + " vt WHERE vt.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND vt.view_id = ot.metadata_object_id AND ot.metadata_object_type = 'VIEW'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(ViewMetaMapper.TABLE_NAME, "view_id", "vt")
        + " UNION"
        + " SELECT fnt.schema_id FROM "
        + FunctionMetaMapper.TABLE_NAME
        + " fnt WHERE fnt.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach>"
        + " AND fnt.function_id = ot.metadata_object_id AND ot.metadata_object_type = 'FUNCTION'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(
            FunctionMetaMapper.TABLE_NAME, "function_id", "fnt")
        + " UNION"
        + " SELECT cot.schema_id FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " cot WHERE cot.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach> AND"
        + " cot.column_id = ot.metadata_object_id AND ot.metadata_object_type = 'COLUMN'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(
            TableColumnMapper.COLUMN_TABLE_NAME, "column_id", "cot")
        + " UNION"
        + " SELECT smt.schema_id FROM "
        + SemanticModelMetaMapper.TABLE_NAME
        + " smt WHERE smt.schema_id IN "
        + "<foreach collection='schemaIds' item='schemaId' open='(' close=')' separator=','>"
        + "#{schemaId}"
        + "</foreach> AND"
        + " smt.semantic_model_id = ot.metadata_object_id AND ot.metadata_object_type = 'SEMANTIC_MODEL'"
        + MetadataObjectSQL.excludeOtherActiveSchemas(
            SemanticModelMetaMapper.TABLE_NAME, "semantic_model_id", "smt")
        + ")"
        + "</script>";
  }

  public String deleteOwnerMetasByLegacyTimeline(
      @Param("legacyTimeline") Long legacyTimeline, @Param("limit") int limit) {
    // Keep this cutoff comfortably behind the present time. These deleted owner rows are also used
    // as short-lived cache-invalidation signals; a running server that is delayed by long GC,
    // network isolation, scheduler stalls, or clock skew must still have time to consume them.
    return "DELETE FROM "
        + OWNER_TABLE_NAME
        + " WHERE deleted_at > 0 AND deleted_at < #{legacyTimeline} LIMIT #{limit}";
  }

  public String selectOwnerByMetadataObjectIdAndType(
      @Param("metadataObjectId") long metadataObjectId,
      @Param("metadataObjectType") String metadataObjectType) {
    return "SELECT owner_id as ownerId, owner_type as ownerType FROM "
        + OWNER_TABLE_NAME
        + " WHERE metadata_object_id = #{metadataObjectId}"
        + " AND metadata_object_type = #{metadataObjectType}"
        + " AND deleted_at = 0"
        + " ORDER BY updated_at DESC, id DESC LIMIT 1";
  }

  /** Resolves the live term and its owner in the same statement, including after name reuse. */
  public String selectGlossaryTermOwner(
      @Param("metalake") String metalake, @Param("key") String key) {
    return "SELECT o.owner_id AS ownerId, o.owner_type AS ownerType FROM "
        + MetalakeMetaMapper.TABLE_NAME
        + " m JOIN "
        + GlossaryTermMetaMapper.TABLE_NAME
        + " t ON t.metalake_id = m.metalake_id AND t.deleted_at = 0 JOIN "
        + OWNER_TABLE_NAME
        + " o ON o.metadata_object_id = t.term_id AND o.metalake_id = m.metalake_id"
        + " WHERE m.metalake_name = #{metalake} AND m.deleted_at = 0 AND t.name_key = #{key}"
        + " AND o.metadata_object_type = 'GLOSSARY_TERM' AND o.deleted_at = 0"
        + " ORDER BY o.updated_at DESC, o.id DESC LIMIT 1";
  }

  public String selectChangedOwners(
      @Param("lastConsumedUpdatedAt") long lastConsumedUpdatedAt,
      @Param("lastConsumedUpdatedAtId") long lastConsumedUpdatedAtId) {
    // Owner changes are broadcast to every server instance because owner caches are local. Both
    // inserts and soft-deletes advance owner_meta.updated_at, so a single (updated_at, id) keyset
    // cursor catches every change; id is the tiebreaker when multiple rows share an updated_at
    // millisecond (batch soft-deletes do that).
    return "SELECT id,"
        + " metadata_object_id as metadataObjectId,"
        + " metadata_object_type as metadataObjectType,"
        + " updated_at as updatedAt"
        + " FROM "
        + OWNER_TABLE_NAME
        + " WHERE updated_at > #{lastConsumedUpdatedAt}"
        + " OR (updated_at = #{lastConsumedUpdatedAt} AND id > #{lastConsumedUpdatedAtId})"
        + " ORDER BY updated_at, id LIMIT 1000";
  }

  public String selectMaxChangedOwner() {
    // A newly started server has an empty local owner cache. It can start from the current tail
    // tuple and consume only owner changes that happen after startup.
    return "SELECT id,"
        + " metadata_object_id as metadataObjectId,"
        + " metadata_object_type as metadataObjectType,"
        + " updated_at as updatedAt"
        + " FROM "
        + OWNER_TABLE_NAME
        + " ORDER BY updated_at DESC, id DESC LIMIT 1";
  }
}
