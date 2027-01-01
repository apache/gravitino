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

import static org.apache.gravitino.storage.relational.mapper.OwnerMetaMapper.OWNER_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.SecurableObjectMapper.SECURABLE_OBJECT_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.StatisticMetaMapper.STATISTIC_META_TABLE_NAME;
import static org.apache.gravitino.storage.relational.mapper.TagMetadataObjectRelMapper.TAG_METADATA_OBJECT_RELATION_TABLE_NAME;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.storage.relational.JDBCBackend.JDBCBackendType;
import org.apache.gravitino.storage.relational.po.ColumnPO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.annotations.Param;

/** Provides SQL for collecting orphaned metadata-object relations. */
public class OrphanedMetadataObjectRelationSQLProvider {

  private static final Map<JDBCBackendType, OrphanUpdateProvider> ORPHAN_UPDATE_PROVIDERS =
      ImmutableMap.of(
          JDBCBackendType.MYSQL, new OrphanUpdateProvider(),
          JDBCBackendType.H2, new H2OrphanUpdateProvider(),
          JDBCBackendType.POSTGRESQL, new OrphanUpdateProvider());

  /** Checks target liveness for the next page of binding row IDs. */
  public static String articleBindingCandidates(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    // A scalar lookup keeps PostgreSQL from hashing the entire target table for each binding page.
    return "SELECT id, ("
        + liveArticleTarget(entityTable, entityIdColumn)
        + " LIMIT 1) IS NULL AS orphaned FROM kb_article_relation_meta WHERE deleted_at=0 AND target_type=#{metadataObjectType}"
        + " AND id > #{after} AND id <= #{last} ORDER BY id LIMIT #{limit}";
  }

  /** Retires only the original binding rows that still reference a retired target. */
  public static String retireOrphanedArticleBindings(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    return "<script>UPDATE kb_article_relation_meta SET deleted_at=#{deletedAt} WHERE id IN "
        + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach> AND "
        + "deleted_at=0 AND target_type=#{metadataObjectType} AND NOT EXISTS ("
        + liveArticleTarget(entityTable, entityIdColumn)
        + ")</script>";
  }

  /** Returns SQL that soft-deletes orphaned owner relations. */
  public static String softDeleteOrphanedOwnerRelations(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    return softDeleteOrphans(OWNER_TABLE_NAME, "metadata_object_type", entityTable, entityIdColumn);
  }

  /** Returns SQL that soft-deletes orphaned tag relations. */
  public static String softDeleteOrphanedTagRelations(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    return softDeleteOrphans(
        TAG_METADATA_OBJECT_RELATION_TABLE_NAME,
        "metadata_object_type",
        entityTable,
        entityIdColumn);
  }

  /** Returns SQL that soft-deletes orphaned statistics. */
  public static String softDeleteOrphanedStatistics(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    return softDeleteOrphans(
        STATISTIC_META_TABLE_NAME, "metadata_object_type", entityTable, entityIdColumn);
  }

  /** Returns SQL that soft-deletes orphaned securable objects. */
  public static String softDeleteOrphanedSecurableObjects(
      @Param("entityTable") String entityTable, @Param("entityIdColumn") String entityIdColumn) {
    return softDeleteOrphans(SECURABLE_OBJECT_TABLE_NAME, "type", entityTable, entityIdColumn);
  }

  private static String liveArticleTarget(String entityTable, String entityIdColumn) {
    checkEntityTable(entityTable, entityIdColumn);
    return "SELECT 1 FROM "
        + entityTable
        + " entity WHERE entity."
        + entityIdColumn
        + "=kb_article_relation_meta.target_id"
        + " AND entity.metalake_id=kb_article_relation_meta.metalake_id AND entity.deleted_at=0"
        + liveEntityCondition(entityTable);
  }

  private static String softDeleteOrphans(
      String relationTable, String typeColumn, String entityTable, String entityIdColumn) {
    checkEntityTable(entityTable, entityIdColumn);
    String orphanIds =
        "SELECT DISTINCT rel.metadata_object_id FROM "
            + relationTable
            + " rel WHERE rel.deleted_at = 0 AND rel."
            + typeColumn
            + " = #{metadataObjectType} AND NOT EXISTS (SELECT 1 FROM "
            + entityTable
            + " entity WHERE entity."
            + entityIdColumn
            + " = rel.metadata_object_id AND entity.deleted_at = 0"
            + liveEntityCondition(entityTable)
            + ")"
            + " LIMIT #{limit}";
    String databaseId =
        SqlSessionFactoryHelper.getInstance()
            .getSqlSessionFactory()
            .getConfiguration()
            .getDatabaseId();
    return ORPHAN_UPDATE_PROVIDERS
        .get(JDBCBackendType.fromString(databaseId))
        .softDeleteByOrphanIds(relationTable, typeColumn, orphanIds);
  }

  private static void checkEntityTable(String entityTable, String entityIdColumn) {
    Preconditions.checkArgument(
        entityTable.matches("[a-z_]+") && entityIdColumn.matches("[a-z_]+"),
        "Invalid entity table mapping: %s.%s",
        entityTable,
        entityIdColumn);
  }

  private static String liveEntityCondition(String entityTable) {
    if (!TableColumnMapper.COLUMN_TABLE_NAME.equals(entityTable)) {
      return "";
    }

    // A dropped column keeps its rows and only gets a newer DELETE row, so a column is live only
    // when a non-DELETE row is its latest row.
    return " AND entity.column_op_type != "
        + ColumnPO.ColumnOpType.DELETE.value()
        + " AND NOT EXISTS (SELECT 1 FROM "
        + TableColumnMapper.COLUMN_TABLE_NAME
        + " newer WHERE newer.table_id = entity.table_id"
        + " AND newer.column_id = entity.column_id AND newer.deleted_at = 0"
        + " AND newer.table_version > entity.table_version)";
  }

  /** Soft-deletes the relations of the object IDs selected by a subquery. */
  private static class OrphanUpdateProvider {
    String softDeleteByOrphanIds(String relationTable, String typeColumn, String orphanIds) {
      // The derived table lets MySQL select from the table that it updates.
      return "UPDATE "
          + relationTable
          + " SET deleted_at = #{deletedAt}"
          + " WHERE deleted_at = 0 AND "
          + typeColumn
          + " = #{metadataObjectType} AND metadata_object_id IN ("
          + "SELECT metadata_object_id FROM ("
          + orphanIds
          + ") orphan_ids)";
    }
  }

  private static class H2OrphanUpdateProvider extends OrphanUpdateProvider {
    @Override
    String softDeleteByOrphanIds(String relationTable, String typeColumn, String orphanIds) {
      // With OPTIMIZE_REUSE_RESULTS=0, H2 reruns an IN subquery for every row that reaches it, even
      // when the subquery also drives an index lookup. A MERGE source runs only once.
      return "MERGE INTO "
          + relationTable
          + " target USING ("
          + orphanIds
          + ") orphan_ids ON target.metadata_object_id = orphan_ids.metadata_object_id"
          + " WHEN MATCHED AND target.deleted_at = 0 AND target."
          + typeColumn
          + " = #{metadataObjectType} THEN UPDATE SET deleted_at = #{deletedAt}";
    }
  }
}
