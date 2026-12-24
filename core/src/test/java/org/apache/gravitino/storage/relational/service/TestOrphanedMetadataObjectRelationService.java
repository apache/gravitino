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
package org.apache.gravitino.storage.relational.service;

import com.google.common.collect.Lists;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.domain.Domain;
import org.apache.gravitino.kb.ArticleBody;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.ColumnEntity;
import org.apache.gravitino.meta.DomainEntity;
import org.apache.gravitino.meta.SchemaEntity;
import org.apache.gravitino.meta.TableEntity;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.gravitino.utils.NamespaceUtil;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

/** Tests orphaned metadata-object relation collection. */
public class TestOrphanedMetadataObjectRelationService extends TestJDBCBackend {
  private static final long ORPHAN_ID = 987654321L;

  @TestTemplate
  public void testSoftDeleteOrphanedRelationsAndKeepLiveRelations() throws Exception {
    String metalake = "metalake_for_orphan_relation_test";
    String catalog = "catalog_for_orphan_relation_test";
    String schema = "schema_for_orphan_relation_test";
    createAndInsertMakeLake(metalake);
    createAndInsertCatalog(metalake, catalog);
    createAndInsertSchema(metalake, catalog, schema);
    TableEntity liveTable =
        createAndInsertTableEntity(Namespace.of(metalake, catalog, schema), "live_table");

    insertRelations("TABLE", liveTable.id(), ORPHAN_ID);

    Assertions.assertEquals(
        4,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.TABLE, 10));
    Assertions.assertEquals(4, countActiveRelations(liveTable.id()));
    Assertions.assertEquals(0, countActiveRelations(ORPHAN_ID));
    Assertions.assertEquals(
        0,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.TABLE, 10));
  }

  @TestTemplate
  public void testSoftDeleteOrphanedRelationsInBatchesOfObjects() throws Exception {
    long secondOrphanId = ORPHAN_ID + 1;
    insertRelations("TABLE", ORPHAN_ID, secondOrphanId);
    insertRelations("TABLE", ORPHAN_ID + 2, ORPHAN_ID + 3);
    // One orphan object with a second relation, a relation retired earlier, and a relation of
    // another type that shares the orphan id.
    insertTagRelation(1L, ORPHAN_ID, "TABLE", 0L);
    insertTagRelation(2L, ORPHAN_ID, "TABLE", 5L);
    insertTagRelation(3L, ORPHAN_ID, "FILESET", 0L);

    OrphanedMetadataObjectRelationService service =
        OrphanedMetadataObjectRelationService.getInstance();
    // None of the TABLE objects exist, and every batch takes two objects per relation table.
    int batches = 0;
    int rows = 0;
    int batch = service.softDeleteOrphanedRelations(MetadataObject.Type.TABLE, 2);
    while (batch > 0) {
      batches++;
      rows += batch;
      batch = service.softDeleteOrphanedRelations(MetadataObject.Type.TABLE, 2);
    }

    // Four objects with one row in each of four tables, plus the second tag relation. The limit
    // counts distinct objects rather than rows, so two batches cover all of them.
    Assertions.assertEquals(17, rows);
    Assertions.assertEquals(2, batches);
    Assertions.assertEquals(1, countActiveRelations(ORPHAN_ID));
    Assertions.assertEquals(0, countActiveRelations(secondOrphanId));
    Assertions.assertEquals(1, countTagRelations(ORPHAN_ID, 5L));
  }

  @TestTemplate
  public void testSoftDeleteRelationsOfDroppedColumns() throws Exception {
    String metalake = "metalake_for_orphan_column_test";
    String catalog = "catalog_for_orphan_column_test";
    String schema = "schema_for_orphan_column_test";
    createAndInsertMakeLake(metalake);
    createAndInsertCatalog(metalake, catalog);
    createAndInsertSchema(metalake, catalog, schema);

    ColumnEntity liveColumn = column(RandomIdGenerator.INSTANCE.nextId(), "live", 0);
    ColumnEntity droppedColumn = column(RandomIdGenerator.INSTANCE.nextId(), "dropped", 1);
    TableEntity table =
        TableEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("table_with_columns")
            .withNamespace(Namespace.of(metalake, catalog, schema))
            .withColumns(Lists.newArrayList(liveColumn, droppedColumn))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TableMetaService.getInstance().insertTable(table, false);

    // Rename the live column, which keeps its id and leaves an older row with the old name, and
    // drop the other column, which leaves a newer DELETE row.
    TableEntity updated =
        TableEntity.builder()
            .withId(table.id())
            .withName(table.name())
            .withNamespace(table.namespace())
            .withColumns(Lists.newArrayList(column(liveColumn.id(), "live_renamed", 0)))
            .withAuditInfo(AUDIT_INFO)
            .build();
    TableMetaService.getInstance().updateTable(table.nameIdentifier(), old -> updated);

    // Relations left behind before drops cleaned them up.
    insertRelations("COLUMN", liveColumn.id(), droppedColumn.id());

    Assertions.assertEquals(
        4,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.COLUMN, 10));
    Assertions.assertEquals(4, countActiveRelations(liveColumn.id()));
    Assertions.assertEquals(0, countActiveRelations(droppedColumn.id()));
  }

  @TestTemplate
  public void testSoftDeleteOrphanedSemanticModelRelations() throws Exception {
    String metalake = "metalake_for_semantic_model_orphan_test";
    String catalog = "catalog_for_semantic_model_orphan_test";
    String schema = "schema_for_semantic_model_orphan_test";
    BaseMetalake metalakeEntity = createAndInsertMakeLake(metalake);
    CatalogEntity catalogEntity = createAndInsertCatalog(metalake, catalog);
    SchemaEntity schemaEntity = createAndInsertSchema(metalake, catalog, schema);

    // Insert the identity row directly to isolate relation cleanup from lifecycle operations.
    long liveSemanticModelId = 123456789L;
    insertSemanticModel(
        liveSemanticModelId,
        "live_semantic_model",
        metalakeEntity.id(),
        catalogEntity.id(),
        schemaEntity.id());

    insertRelations("SEMANTIC_MODEL", liveSemanticModelId, ORPHAN_ID);

    Assertions.assertEquals(
        4,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.SEMANTIC_MODEL, 10));
    Assertions.assertEquals(4, countActiveRelations(liveSemanticModelId));
    Assertions.assertEquals(0, countActiveRelations(ORPHAN_ID));
    Assertions.assertEquals(
        0,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.SEMANTIC_MODEL, 10));
  }

  private static ColumnEntity column(long id, String name, int position) {
    return ColumnEntity.builder()
        .withId(id)
        .withName(name)
        .withPosition(position)
        .withDataType(Types.IntegerType.get())
        .withNullable(true)
        .withAutoIncrement(false)
        .withAuditInfo(AUDIT_INFO)
        .build();
  }

  private void insertSemanticModel(
      long semanticModelId, String name, long metalakeId, long catalogId, long schemaId)
      throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "INSERT INTO semantic_model_meta (semantic_model_id, semantic_model_name, metalake_id,"
              + " catalog_id, schema_id, audit_info, current_version, last_version, deleted_at)"
              + " VALUES ("
              + semanticModelId
              + ", '"
              + name
              + "', "
              + metalakeId
              + ", "
              + catalogId
              + ", "
              + schemaId
              + ", '{}', 1, 1, 0)");
    }
  }

  @TestTemplate
  public void testSoftDeleteOrphanedDomainRelations() throws Exception {
    String metalake = "metalake_for_orphan_domain_relation_test";
    createAndInsertMakeLake(metalake);
    DomainEntity liveDomain =
        DomainEntity.builder()
            .withId(RandomIdGenerator.INSTANCE.nextId())
            .withName("live_domain")
            .withNamespace(NamespaceUtil.ofDomain(metalake))
            .withStatus(Domain.Status.DRAFT)
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(liveDomain, false);

    insertRelations("DOMAIN", liveDomain.id(), ORPHAN_ID);

    Assertions.assertEquals(
        4,
        OrphanedMetadataObjectRelationService.getInstance()
            .softDeleteOrphanedRelations(MetadataObject.Type.DOMAIN, 10));
    Assertions.assertEquals(4, countActiveRelations(liveDomain.id()));
    Assertions.assertEquals(0, countActiveRelations(ORPHAN_ID));
  }

  @TestTemplate
  void testArticleOrphanCleanupRetainsLiveOwner() throws Exception {
    createAndInsertMakeLake("articles");
    KnowledgeBaseArticleEntity article =
        KnowledgeBaseArticleEntity.builder()
            .withNamespace(Namespace.of("articles"))
            .withId(123L)
            .withName("guide")
            .withTitle("Guide")
            .withBodyUpdate(ArticleBody.of(ArticleBody.Format.MARKDOWN, "Guide"))
            .withAuditInfo(AUDIT_INFO)
            .build();
    backend.insert(article, false);
    MetadataObject.Type type = MetadataObject.Type.KNOWLEDGE_BASE_ARTICLE;
    insertRelations(type.name(), article.id(), ORPHAN_ID);
    Assertions.assertEquals(
        4,
        OrphanedMetadataObjectRelationService.getInstance().softDeleteOrphanedRelations(type, 10));
    Assertions.assertEquals(4, countActiveRelations(article.id()));
    Assertions.assertEquals(0, countActiveRelations(ORPHAN_ID));
  }

  private void insertRelations(String type, long liveId, long orphanId) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      for (long objectId : new long[] {liveId, orphanId}) {
        statement.executeUpdate(
            "INSERT INTO owner_meta (metalake_id, metadata_object_id, metadata_object_type,"
                + " owner_id, owner_type, audit_info, current_version, last_version, deleted_at,"
                + " updated_at) VALUES (1, "
                + objectId
                + ", '"
                + type
                + "', 1, 'USER', '{}', 0, 0, 0, 0)");
        statement.executeUpdate(
            "INSERT INTO tag_relation_meta (tag_id, metadata_object_id, metadata_object_type,"
                + " audit_info, current_version, last_version, deleted_at) VALUES ("
                + objectId
                + ", "
                + objectId
                + ", '"
                + type
                + "', '{}', 0, 0, 0)");
        statement.executeUpdate(
            "INSERT INTO statistic_meta (statistic_id, statistic_name, statistic_value,"
                + " metalake_id, metadata_object_id, metadata_object_type, audit_info,"
                + " current_version, last_version, deleted_at) VALUES ("
                + objectId
                + ", 'row_count_"
                + objectId
                + "', '{}', 1, "
                + objectId
                + ", '"
                + type
                + "', '{}', 0, 0, 0)");
        statement.executeUpdate(
            "INSERT INTO role_meta_securable_object (role_id, metadata_object_id, type,"
                + " privilege_names, privilege_conditions, current_version, last_version,"
                + " deleted_at) VALUES ("
                + objectId
                + ", "
                + objectId
                + ", '"
                + type
                + "', 'SELECT_TABLE', '', 0, 0, 0)");
      }
    }
  }

  private void insertTagRelation(long tagId, long objectId, String type, long deletedAt)
      throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(
          "INSERT INTO tag_relation_meta (tag_id, metadata_object_id, metadata_object_type,"
              + " audit_info, current_version, last_version, deleted_at) VALUES ("
              + tagId
              + ", "
              + objectId
              + ", '"
              + type
              + "', '{}', 0, 0, "
              + deletedAt
              + ")");
    }
  }

  private int countTagRelations(long objectId, long deletedAt) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT COUNT(*) FROM tag_relation_meta WHERE metadata_object_id = "
                    + objectId
                    + " AND deleted_at = "
                    + deletedAt)) {
      Assertions.assertTrue(resultSet.next());
      return resultSet.getInt(1);
    }
  }

  private int countActiveRelations(long objectId) throws SQLException {
    String query =
        "SELECT SUM(relation_count) FROM ("
            + "SELECT COUNT(*) relation_count FROM owner_meta WHERE metadata_object_id = "
            + objectId
            + " AND deleted_at = 0 UNION ALL "
            + "SELECT COUNT(*) FROM tag_relation_meta WHERE metadata_object_id = "
            + objectId
            + " AND deleted_at = 0 UNION ALL "
            + "SELECT COUNT(*) FROM statistic_meta WHERE metadata_object_id = "
            + objectId
            + " AND deleted_at = 0 UNION ALL "
            + "SELECT COUNT(*) FROM role_meta_securable_object WHERE metadata_object_id = "
            + objectId
            + " AND deleted_at = 0) relation_counts";
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(query)) {
      Assertions.assertTrue(resultSet.next());
      return resultSet.getInt(1);
    }
  }
}
