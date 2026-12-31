/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.storage.relational.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.po.GlossaryTermBindingPO;
import org.apache.gravitino.storage.relational.po.GlossaryTermPO;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.TestTemplate;

/**
 * Pins the rows matched by the statements that select their rows through a subquery. H2 uses its
 * own SQL for them, so every backend must agree on the result.
 *
 * <p>The cascade fixtures use metalake 1 (catalog 10 with schemas 100 and 101) and metalake 2
 * (catalog 20 with schema 200). Objects 1, 2 and 3 are in schema 100, where 2 is already dropped
 * and 3 has two dropped rows. Object 4 was dropped from schema 100 and is live in schema 200.
 * Object 5 is in schema 101 and object 6 is in schema 200.
 */
class TestSubqueryStatements extends TestJDBCBackend {
  /** Time of an earlier deletion, which a cascade must not overwrite. */
  private static final long EARLIER = 7L;

  private static final List<Long> SCHEMA_100 = Arrays.asList(100L);

  @TestTemplate
  void testTableVersionCascade() throws SQLException {
    insertObjects("table_meta", "table_id", "table_name", "");
    for (int id = 1; id <= 6; id++) {
      execute(
          "INSERT INTO table_version_info (table_id, version, deleted_at) VALUES "
              + rows(id + ",1,7", id + ",2,0", id + ",3,0"));
    }
    assertCascade(
        "table_version_info",
        "table_id",
        s -> s.getMapper(TableVersionMapper.class).softDeleteTableVersionsBySchemaIds(SCHEMA_100),
        ids(1, 1, 2, 2, 3, 3));
    assertCascade(
        "table_version_info",
        "table_id",
        s -> s.getMapper(TableVersionMapper.class).softDeleteTableVersionsByCatalogId(10L),
        ids(1, 1, 2, 2, 3, 3, 5, 5));
    assertCascade(
        "table_version_info",
        "table_id",
        s -> s.getMapper(TableVersionMapper.class).softDeleteTableVersionsByMetalakeId(1L),
        ids(1, 1, 2, 2, 3, 3, 5, 5));
  }

  @TestTemplate
  void testViewVersionCascade() throws SQLException {
    insertObjects("view_meta", "view_id", "view_name", "");
    for (int id = 1; id <= 6; id++) {
      execute(
          "INSERT INTO view_version_info (metalake_id, catalog_id, schema_id, view_id, version,"
              + " columns, representations, audit_info, deleted_at) VALUES "
              + rows(
                  "1,10,100," + id + ",1,'[]','[]','{}',7",
                  "1,10,100," + id + ",2,'[]','[]','{}',0"));
    }
    assertCascade(
        "view_version_info",
        "view_id",
        s -> s.getMapper(ViewVersionInfoMapper.class).softDeleteViewVersionsBySchemaIds(SCHEMA_100),
        ids(1, 2, 3));
    assertCascade(
        "view_version_info",
        "view_id",
        s -> s.getMapper(ViewVersionInfoMapper.class).softDeleteViewVersionsByCatalogId(10L),
        ids(1, 2, 3, 5));
    assertCascade(
        "view_version_info",
        "view_id",
        s -> s.getMapper(ViewVersionInfoMapper.class).softDeleteViewVersionsByMetalakeId(1L),
        ids(1, 2, 3, 5));
  }

  @TestTemplate
  void testModelVersionAliasCascade() throws SQLException {
    insertObjects("model_meta", "model_id", "model_name", "single");
    for (int id = 1; id <= 6; id++) {
      execute(
          "INSERT INTO model_version_alias_rel"
              + " (model_id, model_version, model_version_alias, deleted_at) VALUES "
              + rows(id + ",1,'old',7", id + ",1,'a',0", id + ",1,'b',0"));
    }
    // Only live models are matched.
    assertCascade(
        "model_version_alias_rel",
        "model_id",
        s ->
            s.getMapper(ModelVersionAliasRelMapper.class)
                .softDeleteModelVersionAliasRelsBySchemaIds(SCHEMA_100),
        ids(1, 1));
    assertCascade(
        "model_version_alias_rel",
        "model_id",
        s ->
            s.getMapper(ModelVersionAliasRelMapper.class)
                .softDeleteModelVersionAliasRelsByCatalogId(10L),
        ids(1, 1, 5, 5));
    assertCascade(
        "model_version_alias_rel",
        "model_id",
        s ->
            s.getMapper(ModelVersionAliasRelMapper.class)
                .softDeleteModelVersionAliasRelsByMetalakeId(1L),
        ids(1, 1, 5, 5));
  }

  @TestTemplate
  void testFunctionVersionCascade() throws SQLException {
    insertObjects("function_meta", "function_id", "function_name", "single");
    for (int id = 1; id <= 6; id++) {
      execute(
          "INSERT INTO function_version_info (metalake_id, catalog_id, schema_id, function_id,"
              + " version, definitions, audit_info, deleted_at) VALUES "
              + rows("1,10,100," + id + ",1,'[]','{}',7", "1,10,100," + id + ",2,'[]','{}',0"));
    }
    assertCascade(
        "function_version_info",
        "function_id",
        s ->
            s.getMapper(FunctionVersionMetaMapper.class)
                .softDeleteFunctionVersionMetasBySchemaIds(SCHEMA_100),
        ids(1, 2));
    assertCascade(
        "function_version_info",
        "function_id",
        s ->
            s.getMapper(FunctionVersionMetaMapper.class)
                .softDeleteFunctionVersionMetasByCatalogId(10L),
        ids(1, 2, 5));
    assertCascade(
        "function_version_info",
        "function_id",
        s ->
            s.getMapper(FunctionVersionMetaMapper.class)
                .softDeleteFunctionVersionMetasByMetalakeId(1L),
        ids(1, 2, 5));
  }

  @TestTemplate
  void testSemanticModelSourceCascade() throws SQLException {
    insertObjects("semantic_model_meta", "semantic_model_id", "semantic_model_name", "single");
    for (int id = 1; id <= 6; id++) {
      execute(
          "INSERT INTO semantic_model_source_rel (metalake_id, semantic_model_id, dataset_name,"
              + " source_type, source_id, from_version, deleted_at) VALUES "
              + rows("1," + id + ",'old','TABLE',1,1,7", "1," + id + ",'d','TABLE',1,1,0"));
    }
    assertCascade(
        "semantic_model_source_rel",
        "semantic_model_id",
        s -> s.getMapper(SemanticModelSourceMapper.class).softDeleteBySchemaIds(SCHEMA_100),
        ids(1, 2));
    assertCascade(
        "semantic_model_source_rel",
        "semantic_model_id",
        s -> s.getMapper(SemanticModelSourceMapper.class).softDeleteByCatalogId(10L),
        ids(1, 2, 5));
  }

  @TestTemplate
  void testMemberRoleCascade() throws SQLException {
    for (String member : Arrays.asList("user", "group")) {
      execute(
          String.format(
              "INSERT INTO %1$s_meta (%1$s_id, %1$s_name, metalake_id, audit_info, deleted_at)"
                  + " VALUES %2$s",
              member, rows("1,'a',1,'{}',0", "2,'b',1,'{}',7", "6,'c',2,'{}',0")));
      execute(
          String.format(
              "INSERT INTO %1$s_role_rel (%1$s_id, role_id, audit_info, deleted_at) VALUES %2$s",
              member, rows("1,1,'{}',7", "1,2,'{}',0", "1,3,'{}',0", "2,1,'{}',0", "6,1,'{}',0")));
    }
    assertCascade(
        "user_role_rel",
        "user_id",
        s -> s.getMapper(UserRoleRelMapper.class).softDeleteUserRoleRelByMetalakeId(1L),
        ids(1, 1));
    assertCascade(
        "group_role_rel",
        "group_id",
        s -> s.getMapper(GroupRoleRelMapper.class).softDeleteGroupRoleRelByMetalakeId(1L),
        ids(1, 1));
  }

  @TestTemplate
  void testJobOwnerCascade() throws SQLException {
    execute(
        "INSERT INTO job_run_meta (job_run_id, job_template_id, metalake_id, job_execution_id,"
            + " job_run_status, audit_info, deleted_at) VALUES "
            + rows(
                "1,1,1,'a','SUCCEEDED','{}',0",
                "2,1,1,'b','SUCCEEDED','{}',7",
                "6,2,1,'c','SUCCEEDED','{}',0"));
    execute(
        "INSERT INTO owner_meta (metalake_id, owner_id, owner_type, metadata_object_id,"
            + " metadata_object_type, audit_info, deleted_at) VALUES "
            + rows(
                "1,1,'USER',1,'JOB','{}',0",
                "1,2,'USER',1,'JOB','{}',7",
                "1,1,'USER',2,'JOB','{}',0",
                "1,1,'USER',1,'TABLE','{}',0",
                "1,1,'USER',6,'JOB','{}',0"));
    assertCascade(
        "owner_meta",
        "metadata_object_id",
        s -> s.getMapper(OwnerMetaMapper.class).softDeleteOwnerRelOfJobsByTemplateId(1L),
        ids(1, 2));

    apply(s -> s.getMapper(OwnerMetaMapper.class).softDeleteOwnerRelOfJobsByTemplateId(1L));
    assertEquals(
        ids(1, 2),
        column(
            "SELECT metadata_object_id FROM owner_meta"
                + " WHERE deleted_at > 7 AND updated_at = deleted_at ORDER BY 1"));
  }

  @TestTemplate
  void testGlossaryRevisionDeletionByMetalake() throws SQLException {
    execute(
        "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision) VALUES "
            + rows("1,1,2", "2,1,1", "6,2,1"));
    execute(
        "INSERT INTO glossary_term_revision_info"
            + " (term_id, revision_id, base_meta_version, lifecycle, snapshot) VALUES "
            + rows(
                "1,1,1,'DRAFT','{}'",
                "1,2,1,'DRAFT','{}'",
                "2,1,1,'DRAFT','{}'",
                "6,1,1,'DRAFT','{}'"));
    apply(s -> s.getMapper(GlossaryTermRevisionMapper.class).deleteRevisionsByMetalakeId(1L));
    assertEquals(ids(6), column("SELECT term_id FROM glossary_term_revision_info"));
  }

  @TestTemplate
  void testGlossaryBindingsByCatalogAndSchema() throws SQLException {
    insertBindingTargets();
    List<String> expected =
        Arrays.asList(
            "COLUMN:41",
            "FILESET:61",
            "METRIC:101",
            "MODEL:81",
            "SCHEMA:100",
            "SEMANTIC_MODEL:91",
            "TABLE:31",
            "TOPIC:71",
            "VIEW:51",
            "VIEW_COLUMN:51");
    try (SqlSession session = openSession()) {
      GlossaryTermBindingMapper mapper = session.getMapper(GlossaryTermBindingMapper.class);
      assertEquals(expected, targets(mapper.listBySchemas(1L, SCHEMA_100)));
      List<String> withCatalog = new ArrayList<>(expected);
      withCatalog.add("CATALOG:10");
      assertEquals(
          withCatalog.stream().sorted().collect(Collectors.toList()),
          targets(mapper.listByCatalog(1L, 10L)));
    }
  }

  @TestTemplate
  void testOntologyRetireAndPurgeBatches() throws SQLException {
    for (String kind : Arrays.asList("ontology", "ontology_mapping")) {
      boolean mapping = kind.endsWith("mapping");
      String id = mapping ? "mapping_id" : "ontology_id";
      // Identity 1 is live at version 5, identity 2 is dropped.
      execute(
          String.format(
              "INSERT INTO %s_meta (%s, %s_name, metalake_id, audit_info, current_version,"
                  + " deleted_at%s) VALUES %s",
              kind,
              id,
              mapping ? "mapping" : "ontology",
              mapping ? ", catalog_id, schema_id, semantic_model_id, ontology_id" : "",
              mapping
                  ? rows("1,'a',1,'{}',5,0,10,100,1,1", "2,'b',1,'{}',5,7,10,100,2,1")
                  : rows("1,'a',1,'{}',5,0", "2,'b',1,'{}',5,7")));
      for (int identity = 1; identity <= 2; identity++) {
        for (int version = 1; version <= 5; version++) {
          execute(
              String.format(
                  "INSERT INTO %s_version_info (metalake_id, %s, version, definition, audit_info%s)"
                      + " VALUES (1,%d,%d,'{}','{}'%s)",
                  kind,
                  id,
                  mapping ? ", catalog_id, schema_id" : "",
                  identity,
                  version,
                  mapping ? ",10,100" : ""));
        }
      }
    }

    try (SqlSession session = openSession()) {
      OntologyMapper mapper = session.getMapper(OntologyMapper.class);
      // Versions 1 to 3 of the live identity are old enough; the batch takes the first two.
      assertEquals(2, mapper.retireOntologyVersions(2, 2, 100L));
      assertEquals(2, mapper.retireMappingVersions(2, 2, 100L));
      assertEquals(1, mapper.retireOntologyVersions(2, 2, 200L));
      assertEquals(1, mapper.retireMappingVersions(2, 2, 200L));
      assertEquals(0, mapper.retireOntologyVersions(2, 2, 300L));
      assertEquals(0, mapper.retireMappingVersions(2, 2, 300L));
      // Only rows retired before the cutoff are removed, one batch at a time.
      assertEquals(1, mapper.purgeOntologyVersions(200L, 1));
      assertEquals(1, mapper.purgeMappingVersions(200L, 1));
      assertEquals(1, mapper.purgeOntologyVersions(200L, 10));
      assertEquals(1, mapper.purgeMappingVersions(200L, 10));
      session.commit();
    }
    for (String table : Arrays.asList("ontology_version_info", "ontology_mapping_version_info")) {
      String id = table.contains("mapping") ? "mapping_id" : "ontology_id";
      assertEquals(
          ids(3, 4, 5),
          column("SELECT version FROM " + table + " WHERE " + id + " = 1 ORDER BY 1"));
      // Version 3 is the one retired last; versions 4 and 5 are still within the retention count.
      assertEquals(
          ids(200, 0, 0),
          column("SELECT deleted_at FROM " + table + " WHERE " + id + " = 1 ORDER BY version"));
    }
  }

  @TestTemplate
  void testGlossaryLookupBySynonym() throws SQLException {
    execute(
        "INSERT INTO glossary_term_meta (term_id, metalake_id, name, name_key, status, links,"
            + " properties, audit_info) VALUES "
            + rows(
                "1,1,'a','a','DRAFT','[]','{}','{}'",
                "2,1,'b','b','DRAFT','[]','{}','{}'",
                "3,1,'c','c','DRAFT','[]','{}','{}'",
                "4,1,'d','d','DRAFT','[]','{}','{}'",
                "5,2,'e','e','DRAFT','[]','{}','{}'"));
    execute(
        "INSERT INTO glossary_term_synonym"
            + " (metalake_id, term_id, synonym, synonym_key, deleted_at) VALUES "
            + rows(
                "1,1,'w','w',0",
                "1,1,'v','v',0",
                "1,3,'w','w',7",
                "1,4,'z','z',0",
                "2,5,'w','w',0"));
    try (SqlSession session = openSession()) {
      // Term 2 matches by name and term 1 by two synonyms; dropped synonyms do not count.
      assertEquals(
          ids(1, 2),
          session
              .getMapper(GlossaryTermMetaMapper.class)
              .listLookupCandidates(1L, null, null, null, Arrays.asList("b", "w", "v"), null, null)
              .stream()
              .map(GlossaryTermPO::getTermId)
              .collect(Collectors.toList()));
    }
  }

  /**
   * For each object type: {@code x1} is live in schema 100, {@code x2} is dropped from it and
   * {@code x3} is in schema 200 of catalog 20. Every one of them has a binding.
   */
  private void insertBindingTargets() throws SQLException {
    execute(
        "INSERT INTO schema_meta (schema_id, schema_name, metalake_id, catalog_id, audit_info,"
            + " deleted_at) VALUES "
            + rows("100,'a',1,10,'{}',0", "102,'b',1,10,'{}',7", "200,'c',1,20,'{}',0"));
    List<String> bindings =
        new ArrayList<>(
            Arrays.asList(
                "1,1,'CATALOG',10,'',0",
                "1,1,'CATALOG',20,'',0",
                "1,1,'SCHEMA',100,'',0",
                "1,1,'SCHEMA',102,'',0",
                "1,1,'SCHEMA',200,'',0",
                // Bindings whose ID belongs to an object of a different type.
                "1,1,'TOPIC',31,'',0",
                "1,1,'TABLE',10,'',0",
                "1,1,'TABLE',100,'',0",
                "1,1,'TABLE',41,'',0",
                "1,1,'TABLE',51,'',0",
                "1,1,'TABLE',61,'',0",
                "1,1,'TABLE',71,'',0",
                "1,1,'TABLE',81,'',0",
                "1,1,'TABLE',91,'',0",
                "1,1,'TABLE',101,'',0",
                // A retired binding and one of another metalake.
                "1,2,'TABLE',31,'',7",
                "2,3,'TABLE',31,'',0"));
    for (int i = 1; i <= 3; i++) {
      String place = i == 3 ? "1,20,200" : "1,10,100";
      long deletedAt = i == 2 ? EARLIER : 0;
      insertObject("table_meta", "table_id, table_name", 30 + i, place, deletedAt);
      insertObject("view_meta", "view_id, view_name", 50 + i, place, deletedAt);
      insertObject("fileset_meta", "type, fileset_id, fileset_name", 60 + i, place, deletedAt);
      insertObject("topic_meta", "topic_id, topic_name", 70 + i, place, deletedAt);
      insertObject("model_meta", "model_id, model_name", 80 + i, place, deletedAt);
      insertObject(
          "semantic_model_meta",
          "semantic_model_id, semantic_model_name",
          90 + i,
          place,
          deletedAt);
      execute(
          "INSERT INTO semantic_model_metric_meta (metric_id, metalake_id, catalog_id, schema_id,"
              + " semantic_model_id, metric_name, deleted_at) VALUES "
              + rows((100 + i) + "," + place + "," + (90 + i) + ",'m'," + deletedAt));
      // A column has one row per table version, which must not repeat its binding.
      for (int version = 1; version <= 2; version++) {
        execute(
            "INSERT INTO table_column_version_info (metalake_id, catalog_id, schema_id, table_id,"
                + " table_version, column_id, column_name, column_position, column_type,"
                + " column_op_type, audit_info, deleted_at) VALUES "
                + rows(
                    String.format(
                        "%s,%d,%d,%d,'c',0,'int',1,'{}',%d",
                        place, 30 + i, version, 40 + i, deletedAt)));
      }
      bindings.add("1,1,'TABLE'," + (30 + i) + ",'',0");
      bindings.add("1,1,'COLUMN'," + (40 + i) + ",'',0");
      bindings.add("1,1,'VIEW'," + (50 + i) + ",'',0");
      bindings.add("1,1,'VIEW_COLUMN'," + (50 + i) + ",'c',0");
      bindings.add("1,1,'FILESET'," + (60 + i) + ",'',0");
      bindings.add("1,1,'TOPIC'," + (70 + i) + ",'',0");
      bindings.add("1,1,'MODEL'," + (80 + i) + ",'',0");
      bindings.add("1,1,'SEMANTIC_MODEL'," + (90 + i) + ",'',0");
      bindings.add("1,1,'METRIC'," + (100 + i) + ",'',0");
    }
    execute(
        "INSERT INTO glossary_term_binding"
            + " (metalake_id, term_id, target_type, target_id, view_column_name, deleted_at) VALUES "
            + rows(bindings.toArray(new String[0])));
  }

  private void insertObject(String table, String columns, long id, String place, long deletedAt)
      throws SQLException {
    String type = columns.startsWith("type,") ? "'MANAGED'," : "";
    execute(
        String.format(
            "INSERT INTO %s (%s, metalake_id, catalog_id, schema_id, audit_info, deleted_at)"
                + " VALUES (%s%d,'o%d',%s,'{}',%d)",
            table, columns, type, id, id, place, deletedAt));
  }

  /**
   * Inserts objects 1 to 6 described on the class. Tables that hold one row per ID, given as {@code
   * single}, get no extra dropped rows and no object 4.
   */
  private void insertObjects(String table, String idColumn, String nameColumn, String single)
      throws SQLException {
    String extra = table.equals("function_meta") ? "function_type," : "";
    String extraValue = table.equals("function_meta") ? "'SCALAR'," : "";
    List<String> objects =
        new ArrayList<>(
            Arrays.asList(
                "1,'a',1,10,100,0", "2,'b',1,10,100,7", "5,'e',1,10,101,0", "6,'f',2,20,200,0"));
    if (single.isEmpty()) {
      objects.addAll(
          Arrays.asList(
              "3,'c',1,10,100,6", "3,'c',1,10,100,7", "4,'d',1,10,100,7", "4,'d',2,20,200,0"));
    }
    for (String object : objects) {
      int last = object.lastIndexOf(',');
      execute(
          String.format(
              "INSERT INTO %s (%s, %s, metalake_id, catalog_id, schema_id, %saudit_info,"
                  + " deleted_at) VALUES (%s,%s'{}',%s)",
              table,
              idColumn,
              nameColumn,
              extra,
              object.substring(0, last),
              extraValue,
              object.substring(last + 1)));
    }
  }

  /**
   * Runs the cascade in a rolled back transaction. The rows it retires must carry the expected IDs,
   * and earlier deletions must keep their time.
   */
  private void assertCascade(
      String table, String idColumn, Consumer<SqlSession> cascade, List<Long> expected)
      throws SQLException {
    String retired =
        "SELECT " + idColumn + " FROM " + table + " WHERE deleted_at > " + EARLIER + " ORDER BY 1";
    String earlier = "SELECT " + idColumn + " FROM " + table + " WHERE deleted_at = 7 ORDER BY 1";
    try (SqlSession session =
        SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(false)) {
      List<Long> before = column(session, earlier);
      cascade.accept(session);
      assertEquals(expected, column(session, retired));
      assertEquals(before, column(session, earlier));
      session.rollback(true);
    }
  }

  private void apply(Consumer<SqlSession> statement) {
    try (SqlSession session = openSession()) {
      statement.accept(session);
      session.commit();
    }
  }

  private void execute(String sql) throws SQLException {
    try (SqlSession session = openSession();
        Statement statement = session.getConnection().createStatement()) {
      statement.execute(sql);
      session.commit(true);
    }
  }

  private List<Long> column(String sql) throws SQLException {
    try (SqlSession session = openSession()) {
      return column(session, sql);
    }
  }

  private static List<Long> column(SqlSession session, String sql) throws SQLException {
    List<Long> values = new ArrayList<>();
    try (Statement statement = session.getConnection().createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      while (rs.next()) {
        values.add(rs.getLong(1));
      }
    }
    return values;
  }

  private static List<String> targets(List<GlossaryTermBindingPO> bindings) {
    return bindings.stream()
        .map(binding -> binding.getTargetType() + ":" + binding.getTargetId())
        .sorted()
        .collect(Collectors.toList());
  }

  private static String rows(String... rows) {
    return "(" + String.join("),(", rows) + ")";
  }

  private static List<Long> ids(long... ids) {
    return Arrays.stream(ids).boxed().collect(Collectors.toList());
  }

  private static SqlSession openSession() {
    return SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(false);
  }
}
