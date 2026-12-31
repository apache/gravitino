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
package org.apache.gravitino.storage;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.kb.ArticleBody;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity;
import org.apache.gravitino.kb.KnowledgeBaseArticleEntity.Binding;
import org.apache.gravitino.storage.relational.DatabaseFixture;
import org.apache.gravitino.storage.relational.ResetStrategy;
import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService;
import org.apache.gravitino.storage.relational.service.KnowledgeBaseArticleMetaService.NameConflictException;
import org.apache.gravitino.storage.relational.session.SqlSessionFactoryHelper;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.opentest4j.AssertionFailedError;

@DatabaseFixture(resetStrategy = ResetStrategy.FRESH_DATABASE)
public class TestSQLScripts extends TestJDBCBackend {

  @TestTemplate
  void testGlossaryRelationSchemasAndUpgrade() throws Exception {
    Path scripts = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase(Locale.ROOT) + ".sql";
    File upgrade = scripts.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    for (String initialVersion : List.of("1.3.0", "2.0.0")) {
      dropAllTables();
      executeScript(scripts.resolve("schema-" + initialVersion + suffix).toFile());
      if (initialVersion.equals("1.3.0")) {
        executeScript(upgrade);
        executeScript(upgrade);
      }
      try (SqlSession session =
              SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
          Connection connection = session.getConnection();
          Statement statement = connection.createStatement()) {
        assertGeneralColumn(connection);
        String table =
            connection.getMetaData().storesUpperCaseIdentifiers()
                ? "DOMAIN_MEMBER_REL"
                : "domain_member_rel";
        List<String> indexes =
            readSchemaIndexes(Set.of(table)).stream()
                .map(index -> index.toLowerCase(Locale.ROOT))
                .toList();
        Assertions.assertTrue(
            indexes.contains("domain_member_rel:idx_domain_member_deleted:1:deleted_at:true"),
            indexes.toString());
        Assertions.assertTrue(
            indexes.contains("domain_member_rel:idx_domain_member_deleted:2:id:true"),
            indexes.toString());

        statement.executeUpdate("INSERT INTO glossary_hierarchy_lock (metalake_id) VALUES (100)");
        Assertions.assertThrows(
            SQLException.class,
            () ->
                statement.executeUpdate(
                    "INSERT INTO glossary_hierarchy_lock (metalake_id) VALUES (100)"));
        String edge =
            "INSERT INTO glossary_term_rel (metalake_id,from_term_id,to_term_id,rel_type,deleted_at) VALUES (100,101,102,'BROADER',0)";
        statement.executeUpdate(edge);
        Assertions.assertThrows(SQLException.class, () -> statement.executeUpdate(edge));
        statement.executeUpdate("UPDATE glossary_term_rel SET deleted_at=123 WHERE deleted_at=0");
        statement.executeUpdate(edge);
        try (ResultSet rows = statement.executeQuery("SELECT COUNT(*) FROM glossary_term_rel")) {
          Assertions.assertTrue(rows.next());
          Assertions.assertEquals(2, rows.getInt(1));
        }
        String member =
            "INSERT INTO domain_member_rel (metalake_id,member_type,member_id,domain_id,audit_info) VALUES (100,'GLOSSARY_TERM',101,201,'{}')";
        statement.executeUpdate(member);
        Assertions.assertThrows(SQLException.class, () -> statement.executeUpdate(member));
        statement.executeUpdate(
            "UPDATE domain_member_rel SET deleted_at=123 WHERE metalake_id=100 AND deleted_at=0");
        statement.executeUpdate(member);
        Assertions.assertThrows(
            SQLException.class,
            () ->
                statement.executeUpdate(
                    "INSERT INTO domain_member_rel (metalake_id,member_type,member_id,domain_id,audit_info,deleted_at) VALUES (100,'GLOSSARY_TERM',101,201,'{}',123)"));
        try (ResultSet rows =
            statement.executeQuery(
                "SELECT COUNT(*) FROM domain_member_rel WHERE metalake_id=100")) {
          Assertions.assertTrue(rows.next());
          Assertions.assertEquals(2, rows.getInt(1));
        }
        assertBindingComments(statement);
        String binding =
            "INSERT INTO glossary_term_binding (metalake_id,term_id,target_type,target_id,deleted_at) VALUES (100,101,'TABLE',301,0)";
        statement.executeUpdate(binding);
        Assertions.assertThrows(SQLException.class, () -> statement.executeUpdate(binding));
        statement.executeUpdate(
            "UPDATE glossary_term_binding SET deleted_at=123 WHERE deleted_at=0");
        statement.executeUpdate(binding);
        try (ResultSet rows =
            statement.executeQuery("SELECT COUNT(*) FROM glossary_term_binding")) {
          Assertions.assertTrue(rows.next());
          Assertions.assertEquals(2, rows.getInt(1));
        }
      }
    }
  }

  @TestTemplate
  void testGeneralBackfillPreservesExistingMembershipsOnRetry() throws Exception {
    Path scripts = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase(Locale.ROOT) + ".sql";
    File upgrade = scripts.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scripts.resolve("schema-2.0.0" + suffix).toFile());
    executeStatements(
        List.of(
            "ALTER TABLE domain_meta DROP COLUMN is_general",
            "INSERT INTO metalake_meta (metalake_id,metalake_name,audit_info,schema_version) VALUES (17,'lake','{}','{}')",
            "INSERT INTO domain_meta (domain_id,domain_name,metalake_id,domain_status,properties,audit_info) VALUES (20,'Sales',17,'PUBLISHED','{}','{}')",
            "INSERT INTO glossary_term_meta (term_id,metalake_id,name,name_key,status,links,properties,audit_info) VALUES (1,17,'Shared','shared','APPROVED','[]','{}','{}'), (2,17,'Revenue','revenue','APPROVED','[]','{}','{}')",
            "INSERT INTO kb_article_meta (article_id,metalake_id,article_name,title,body_format,body_content,status,synonyms,properties,audit_info) VALUES (1,17,'guide','Guide','MARKDOWN','Body','DRAFT','[]','{}','{}')",
            "INSERT INTO domain_member_rel (metalake_id,domain_id,member_id,member_type,audit_info) VALUES (17,20,2,'GLOSSARY_TERM','{}')"),
        "seed definitions from before General existed");
    executeScript(upgrade);
    // Earlier development schemas can already contain the marker without its column comment.
    String clearComment =
        "mysql".equals(backendType)
            ? "ALTER TABLE domain_meta MODIFY COLUMN is_general BOOLEAN NOT NULL DEFAULT FALSE"
            : "COMMENT ON COLUMN domain_meta.is_general IS NULL";
    executeStatements(List.of(clearComment), "remove the General marker comment");
    executeScript(upgrade);
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        Statement query = session.getConnection().createStatement();
        ResultSet rows =
            query.executeQuery(
                "SELECT d.domain_name,r.member_type,r.member_id FROM domain_member_rel r JOIN domain_meta d ON d.domain_id = r.domain_id WHERE r.deleted_at = 0 ORDER BY r.member_type,r.member_id")) {
      assertGeneralColumn(session.getConnection());
      List<String> memberships = new ArrayList<>();
      while (rows.next())
        memberships.add(rows.getString(1) + "/" + rows.getString(2) + "/" + rows.getLong(3));
      Assertions.assertEquals(
          List.of(
              "General/GLOSSARY_TERM/1",
              "Sales/GLOSSARY_TERM/2",
              "General/KNOWLEDGE_BASE_ARTICLE/1"),
          memberships);
    }
  }

  @TestTemplate
  void testReimportedIdentifiersWithFreshAndUpgradedSchemas() throws SQLException, IOException {
    Path scripts = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase(Locale.ROOT) + ".sql";
    File upgrade = scripts.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    List<String> inserts = externalEntityInsertStatements();
    for (String initialVersion : List.of("1.3.0", "2.0.0")) {
      dropAllTables();
      executeScript(scripts.resolve("schema-" + initialVersion + suffix).toFile());
      executeStatements(inserts, "initial registrations");
      if (initialVersion.equals("1.3.0")) {
        executeScript(upgrade);
      }
      for (int generation = 1; generation <= 2; generation++) {
        for (String entity : List.of("schema", "table", "topic", "view")) {
          executeStatements(
              List.of(
                  "UPDATE "
                      + entity
                      + "_meta SET deleted_at = "
                      + generation
                      + " WHERE deleted_at = 0"),
              "retire registration");
        }
        executeStatements(inserts, "reimport the same external IDs");
        try (SqlSession session =
                SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
            Connection connection = session.getConnection();
            Statement statement = connection.createStatement()) {
          for (String insert : inserts) {
            String conflictingPath =
                insert
                    .replace("'schema'", "'other_schema'")
                    .replace("'table'", "'other_table'")
                    .replace("'topic'", "'other_topic'")
                    .replace("'view'", "'other_view'")
                    .replace(", 2,", ", 3,");
            Assertions.assertThrows(
                SQLException.class,
                () -> statement.executeUpdate(conflictingPath),
                "A duplicate active identity must still fail");
          }
        }
        if (initialVersion.equals("1.3.0")) {
          executeScript(upgrade);
        }
        for (String entity : List.of("schema", "table", "topic", "view")) {
          String table = entity + "_meta";
          assertExternalIdentityPrimaryKey(table, entity + "_id");
          try (SqlSession session =
                  SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
              Connection connection = session.getConnection();
              Statement statement = connection.createStatement();
              ResultSet result =
                  statement.executeQuery(
                      "SELECT COUNT(*), SUM(CASE WHEN deleted_at = 0 THEN 1 ELSE 0 END) FROM "
                          + table)) {
            Assertions.assertTrue(result.next());
            Assertions.assertEquals(
                generation + 1, result.getInt(1), "History must remain after a migration retry");
            Assertions.assertEquals(1, result.getInt(2), "Only one registration can be active");
          }
        }
      }
    }
  }

  @TestTemplate
  void testUpgradeEarlierTwoZeroIdentifierKeys() throws SQLException, IOException {
    Path scripts = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase(Locale.ROOT) + ".sql";
    File upgrade = scripts.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scripts.resolve("schema-2.0.0" + suffix).toFile());
    for (String entity : List.of("schema", "table", "topic", "view")) {
      String table = entity + "_meta";
      String dropPrimaryKey =
          backendType.equalsIgnoreCase("postgresql")
              ? " DROP CONSTRAINT " + table + "_pkey"
              : " DROP PRIMARY KEY";
      executeStatements(
          List.of(
              "ALTER TABLE " + table + dropPrimaryKey,
              "ALTER TABLE " + table + " ADD PRIMARY KEY (" + entity + "_id)"),
          "simulate the earlier 2.0 identifier-only primary keys");
    }
    executeStatements(externalEntityInsertStatements(), "live 2.0 registrations");
    seedExternalGovernance(1);
    for (int attempt = 0; attempt < 2; attempt++) {
      executeScript(upgrade);
      assertExternalGovernanceCount(4);
      for (String entity : List.of("schema", "table", "topic", "view")) {
        assertExternalIdentityPrimaryKey(entity + "_meta", entity + "_id");
      }
    }
  }

  @TestTemplate
  void testUpgradeClearsRetiredGovernanceAndPreservesReimportedGovernance()
      throws SQLException, IOException {
    Path scripts = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase(Locale.ROOT) + ".sql";
    File upgrade = scripts.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scripts.resolve("schema-1.3.0" + suffix).toFile());
    executeStatements(externalEntityInsertStatements(), "legacy registrations");
    seedExternalGovernance(1);
    for (String entity : List.of("schema", "table", "topic", "view")) {
      executeStatements(
          List.of("UPDATE " + entity + "_meta SET deleted_at = 42"), "retire legacy registrations");
    }
    executeScript(upgrade);
    assertExternalGovernanceCount(0);

    executeStatements(externalEntityInsertStatements(), "reimport external IDs");
    seedExternalGovernance(2);
    executeScript(upgrade);
    assertExternalGovernanceCount(4);
  }

  @TestTemplate
  public void testSQLScripts() throws SQLException, IOException {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    Assertions.assertNotNull(gravitinoHome, "GRAVITINO_HOME environment variable is not set");
    Path scriptDir = Path.of(gravitinoHome, "scripts", backendType.toLowerCase());

    File[] scriptFiles = scriptDir.toFile().listFiles();
    Assertions.assertNotNull(scriptFiles, "No script files found in " + scriptDir);
    // Sort files to ensure the correct execution order (schema -> upgrade)
    Arrays.sort(scriptFiles, Comparator.comparing(File::getName));

    // A map to store connections for different schema versions
    Pattern schemaPattern =
        Pattern.compile("schema-([\\d.]+)-" + backendType.toLowerCase() + "\\.sql");
    Pattern upgradePattern =
        Pattern.compile("upgrade-([\\d.]+)-to-([\\d.]+)-" + backendType.toLowerCase() + "\\.sql");
    Pattern metricsPattern =
        Pattern.compile(
            "(?:iceberg|optimizer)-metrics-schema-([\\d.]+)-"
                + backendType.toLowerCase()
                + "\\.sql");
    Pattern icebergJdbcPattern =
        Pattern.compile("iceberg-jdbc-schema-" + backendType.toLowerCase() + "\\.sql");

    Map<String, List<File>> versionScrips = new HashMap<>();
    List<File> icebergJdbcScripts = new ArrayList<>();
    for (File scriptFile : scriptFiles) {
      Matcher schemaMatcher = schemaPattern.matcher(scriptFile.getName());
      Matcher upgradeMatcher = upgradePattern.matcher(scriptFile.getName());
      Matcher metricsMatcher = metricsPattern.matcher(scriptFile.getName());
      Matcher icebergJdbcMatcher = icebergJdbcPattern.matcher(scriptFile.getName());

      if (schemaMatcher.matches()) {
        String version = schemaMatcher.group(1);
        versionScrips.computeIfAbsent(version, k -> new ArrayList<>()).add(scriptFile);

      } else if (upgradeMatcher.matches()) {
        String fromVersion = upgradeMatcher.group(1);
        Assertions.assertTrue(
            versionScrips.containsKey(fromVersion), "No schema script found for " + fromVersion);

      } else if (metricsMatcher.matches()) {
        String version = metricsMatcher.group(1);
        versionScrips.computeIfAbsent(version, k -> new ArrayList<>()).add(scriptFile);

      } else if (icebergJdbcMatcher.matches()) {
        icebergJdbcScripts.add(scriptFile);

      } else {
        Assertions.fail("Unrecognized script file name: " + scriptFile.getName());
      }
    }

    for (Map.Entry<String, List<File>> versionScripts : versionScrips.entrySet()) {
      dropAllTables();
      for (File scriptFile : versionScripts.getValue()) {
        executeScript(scriptFile);
      }
      if ("2.0.0".equals(versionScripts.getKey())) {
        assertGlossarySchema();
        assertGlossaryLiveUniqueness();
        assertCleanupIndexes("schema " + versionScripts.getKey());
        assertLiveRowIndexes("schema " + versionScripts.getKey());
        assertOntologyMappingUniqueness("schema " + versionScripts.getKey());
        assertNameColumnWidths("schema " + versionScripts.getKey());
        assertIdempotencySchema("schema " + versionScripts.getKey());
      }
    }

    Assertions.assertFalse(
        icebergJdbcScripts.isEmpty(),
        "No standalone Iceberg JDBC schema script found for " + backendType);
    for (File scriptFile : icebergJdbcScripts) {
      dropAllTables();
      executeScript(scriptFile);
    }
  }

  @TestTemplate
  public void testUpgradeSQLScripts() throws SQLException, IOException {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    Assertions.assertNotNull(gravitinoHome, "GRAVITINO_HOME environment variable is not set");
    Path scriptDir = Path.of(gravitinoHome, "scripts", backendType.toLowerCase());
    File[] scriptFiles = scriptDir.toFile().listFiles();
    Assertions.assertNotNull(scriptFiles, "No script files found in " + scriptDir);
    Arrays.sort(scriptFiles, Comparator.comparing(File::getName));

    Pattern upgradePattern =
        Pattern.compile("upgrade-([\\d.]+)-to-([\\d.]+)-" + backendType.toLowerCase() + "\\.sql");
    for (File upgradeScript : scriptFiles) {
      Matcher upgradeMatcher = upgradePattern.matcher(upgradeScript.getName());
      if (!upgradeMatcher.matches()) {
        continue;
      }

      String fromVersion = upgradeMatcher.group(1);
      File sourceSchema =
          scriptDir
              .resolve("schema-" + fromVersion + "-" + backendType.toLowerCase() + ".sql")
              .toFile();
      Assertions.assertTrue(
          sourceSchema.isFile(), "No source schema found for " + upgradeScript.getName());
      dropAllTables();
      executeScript(sourceSchema);
      executeScript(upgradeScript);
      if ("2.0.0".equals(upgradeMatcher.group(2))) {
        assertGlossarySchema();
        assertGlossaryLiveUniqueness();
        assertCleanupIndexes(upgradeScript.getName());
        assertLiveRowIndexes(upgradeScript.getName());
        assertOntologyMappingUniqueness(upgradeScript.getName());
        assertNameColumnWidths(upgradeScript.getName());
        assertIdempotencySchema(upgradeScript.getName());
        assertUpgradedArticleStorage();
      }
    }
  }

  /**
   * Verifies the PostgreSQL 1.1.0-to-1.2.0 upgrade script can be re-run as a whole after a
   * completed upgrade: every statement is guarded by IF NOT EXISTS or is naturally idempotent
   * (COMMENT ON). The scope is limited to this script; other upgrade scripts are not claimed to be
   * retryable. The created indexes must exist with the expected columns and uniqueness.
   */
  @TestTemplate
  public void testUpgradeToOneTwoIsIdempotent() throws SQLException, IOException {
    if (!"postgresql".equals(backendType)) {
      return;
    }
    Path scriptDir = upgradeScriptDirectory();
    File upgrade = scriptDir.resolve("upgrade-1.1.0-to-1.2.0-postgresql.sql").toFile();
    dropAllTables();
    executeScript(scriptDir.resolve("schema-1.1.0-postgresql.sql").toFile());
    executeScript(upgrade);
    // A retry after a completed upgrade must succeed; no statement may fail again.
    executeScript(upgrade);

    // Index entries are formatted as "table:index name:ordinal position:column:non-unique".
    List<String> indexes = readSchemaIndexes(Set.of("function_meta", "function_version_info"));
    List<String> expectedIndexes =
        List.of(
            "function_meta:idx_function_meta_catalog_id:1:catalog_id:true",
            "function_meta:idx_function_meta_metalake_id:1:metalake_id:true",
            "function_version_info:idx_function_version_catalog_id:1:catalog_id:true",
            "function_version_info:idx_function_version_metalake_id:1:metalake_id:true",
            "function_version_info:idx_function_version_schema_id:1:schema_id:true");
    for (String expectedIndex : expectedIndexes) {
      Assertions.assertTrue(
          indexes.contains(expectedIndex),
          "Expected index entry missing after the re-run: " + expectedIndex);
    }
  }

  /**
   * Verifies every MySQL upgrade script from 0.5.0 onward can be re-run as a whole after a
   * completed upgrade: guarded DDL (ADD COLUMN, DROP INDEX, CREATE INDEX, ...) must skip instead of
   * failing. The retried upgrade must keep the columns and indexes of the first upgrade, and match
   * a fresh install of the target schema apart from the legacy tables and columns that upgrades
   * intentionally retain.
   */
  @TestTemplate
  public void testMySqlUpgradeScriptsRetryable() throws SQLException, IOException {
    if (!"mysql".equals(backendType)) {
      return;
    }

    Path scriptDir = upgradeScriptDirectory();
    File[] scriptFiles = scriptDir.toFile().listFiles();
    Assertions.assertNotNull(scriptFiles, "No script files found in " + scriptDir);
    Arrays.sort(scriptFiles, Comparator.comparing(File::getName));

    Pattern upgradePattern = Pattern.compile("upgrade-([\\d.]+)-to-([\\d.]+)-mysql\\.sql");
    List<File> upgrades = new ArrayList<>();
    String fromVersion = null;
    for (File scriptFile : scriptFiles) {
      Matcher upgradeMatcher = upgradePattern.matcher(scriptFile.getName());
      if (!upgradeMatcher.matches()) {
        continue;
      }
      if (fromVersion == null) {
        fromVersion = upgradeMatcher.group(1);
      }
      upgrades.add(scriptFile);
    }
    Assertions.assertFalse(upgrades.isEmpty(), "No MySQL upgrade scripts found in " + scriptDir);

    // Upgrade step by step from the oldest schema, then re-run every upgrade script.
    dropAllTables();
    executeScript(scriptDir.resolve("schema-" + fromVersion + "-mysql.sql").toFile());
    for (File upgrade : upgrades) {
      executeScript(upgrade);
    }
    Map<String, Set<String>> upgradedColumns = readSchemaColumns();
    List<String> upgradedIndexes = readSchemaIndexes(upgradedColumns.keySet());
    for (File upgrade : upgrades) {
      executeScript(upgrade);
    }
    Matcher lastMatcher = upgradePattern.matcher(upgrades.get(upgrades.size() - 1).getName());
    Assertions.assertTrue(lastMatcher.matches());
    String latestVersion = lastMatcher.group(2);
    Map<String, Set<String>> retriedColumns = readSchemaColumns();
    List<String> retriedIndexes = readSchemaIndexes(retriedColumns.keySet());
    Assertions.assertEquals(
        upgradedColumns, retriedColumns, "Retried upgrades must not change upgraded columns");
    Assertions.assertEquals(
        upgradedIndexes, retriedIndexes, "Retried upgrades must not change upgraded indexes");

    // Compare with a fresh install of the latest schema. Tables missing from it were
    // intentionally retained by the upgrades (e.g. the legacy policy_relation_meta table), so
    // they are excluded from the comparison. So are the role_meta columns that the 0.6.0 upgrade
    // only marked as deprecated and never dropped.
    dropAllTables();
    executeScript(scriptDir.resolve("schema-" + latestVersion + "-mysql.sql").toFile());
    Map<String, Set<String>> freshColumns = readSchemaColumns();
    Map<String, Set<String>> retainedColumns =
        Map.of(
            "role_meta",
            Set.of(
                "securable_object_full_name",
                "securable_object_type",
                "privileges",
                "privilege_conditions"));
    Map<String, Set<String>> retriedComparableColumns = new TreeMap<>();
    retriedColumns.forEach(
        (table, columns) -> {
          if (freshColumns.containsKey(table)) {
            Set<String> comparableColumns = new TreeSet<>(columns);
            comparableColumns.removeAll(retainedColumns.getOrDefault(table, Set.of()));
            retriedComparableColumns.put(table, comparableColumns);
          }
        });
    Assertions.assertEquals(
        freshColumns,
        retriedComparableColumns,
        "Retried upgrades must match fresh " + latestVersion + " columns");
    // The 0.6.0 upgrade created tag_meta's unique key as uk_mn_tn_del, while every fresh schema
    // names the same key uk_mi_tn_del.
    Assertions.assertEquals(
        readSchemaIndexes(freshColumns.keySet()),
        retriedIndexes.stream()
            .filter(index -> freshColumns.containsKey(index.split(":")[0]))
            .map(index -> index.replaceFirst("^tag_meta:uk_mn_tn_del:", "tag_meta:uk_mi_tn_del:"))
            .sorted()
            .toList(),
        "Retried upgrades must match fresh " + latestVersion + " indexes");
  }

  /**
   * The owner unique key allows one live row per (owner, object). Rows left by concurrent
   * assignments are merged during the upgrade: the newest live row (largest id) stays, while older
   * ones are soft-deleted.
   */
  @TestTemplate
  public void testUpgradeToTwoZeroMergesDuplicateLiveOwners() throws SQLException, IOException {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    Assertions.assertNotNull(gravitinoHome, "GRAVITINO_HOME environment variable is not set");
    Path scriptDir = Path.of(gravitinoHome, "scripts", backendType.toLowerCase());
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    dropAllTables();
    executeScript(scriptDir.resolve("schema-1.3.0" + suffix).toFile());

    String insert =
        "INSERT INTO owner_meta (id, metalake_id, owner_id, owner_type, metadata_object_id,"
            + " metadata_object_type, audit_info, current_version, last_version, deleted_at,"
            + " updated_at) VALUES (%d, 1, %d, 'USER', %d, 'CATALOG', '{}', 1, 1, %d, 0)";
    List<String> rows =
        List.of(
            // Three owners of object 10 leave two rows to retire in the same statement.
            String.format(insert, 1, 100, 10, 0),
            String.format(insert, 2, 200, 10, 0),
            String.format(insert, 3, 300, 10, 0),
            // Historical rows may already share a deletion timestamp.
            String.format(insert, 4, 100, 20, 0),
            String.format(insert, 5, 200, 20, 5),
            String.format(insert, 6, 300, 20, 5),
            // Object 10 as a SCHEMA is a different object.
            String.format(insert, 7, 400, 10, 0).replace("'CATALOG'", "'SCHEMA'"));
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      for (String row : rows) {
        statement.execute(row);
      }
    }

    executeScript(scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile());

    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet live =
            statement.executeQuery("SELECT id FROM owner_meta WHERE deleted_at = 0 ORDER BY id")) {
      List<Long> liveIds = new ArrayList<>();
      while (live.next()) {
        liveIds.add(live.getLong(1));
      }
      Assertions.assertEquals(List.of(3L, 4L, 7L), liveIds);
    }
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet retired =
            statement.executeQuery("SELECT deleted_at, updated_at FROM owner_meta WHERE id = 1")) {
      Assertions.assertTrue(retired.next());
      Assertions.assertTrue(retired.getLong(1) > 0, "older duplicate must be soft-deleted");
      Assertions.assertEquals(retired.getLong(1), retired.getLong(2));
    }
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      // Historical rows can share a deletion timestamp after the upgrade.
      statement.execute(String.format(insert, 8, 500, 20, 5));
      // The existing key still rejects a second live row for the same owner and object.
      Assertions.assertThrows(
          SQLException.class, () -> statement.execute(String.format(insert, 9, 100, 20, 0)));
    }
  }

  /** Verifies the OCC backfill preserves existing history versions on live and deleted rows. */
  @TestTemplate
  public void testUpgradeToTwoZeroBackfillsOccVersions() throws SQLException, IOException {
    String gravitinoHome = System.getenv("GRAVITINO_HOME");
    Assertions.assertNotNull(gravitinoHome, "GRAVITINO_HOME environment variable is not set");
    Path scriptDir = Path.of(gravitinoHome, "scripts", backendType.toLowerCase());
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    dropAllTables();
    executeScript(scriptDir.resolve("schema-1.3.0" + suffix).toFile());

    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(
          "INSERT INTO fileset_meta (fileset_id, fileset_name, metalake_id, catalog_id, schema_id,"
              + " type, audit_info, current_version, last_version, deleted_at) VALUES"
              + " (1, 'live', 1, 1, 1, 'MANAGED', '{}', 7, 9, 0),"
              + " (2, 'deleted', 1, 1, 1, 'MANAGED', '{}', 5, 5, 100)");
      statement.execute(
          "INSERT INTO policy_meta (policy_id, policy_name, policy_type, metalake_id, audit_info,"
              + " current_version, last_version, deleted_at) VALUES"
              + " (1, 'live', 'custom', 1, '{}', 7, 9, 0),"
              + " (2, 'deleted', 'custom', 1, '{}', 5, 5, 100)");
    }

    executeScript(scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile());

    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      for (String table : List.of("fileset_meta", "policy_meta")) {
        try (ResultSet rows =
            statement.executeQuery(
                "SELECT current_version, last_version, occ_version, deleted_at FROM "
                    + table
                    + " ORDER BY deleted_at")) {
          Assertions.assertTrue(rows.next());
          Assertions.assertEquals(7, rows.getLong("current_version"));
          Assertions.assertEquals(9, rows.getLong("last_version"));
          Assertions.assertEquals(1, rows.getLong("occ_version"));
          Assertions.assertEquals(0, rows.getLong("deleted_at"));
          Assertions.assertTrue(rows.next());
          Assertions.assertEquals(5, rows.getLong("current_version"));
          Assertions.assertEquals(5, rows.getLong("last_version"));
          Assertions.assertEquals(1, rows.getLong("occ_version"));
          Assertions.assertEquals(100, rows.getLong("deleted_at"));
          Assertions.assertFalse(rows.next());
        }
      }
    }
  }

  /**
   * Verifies the 2.0 migration expands column names and preserves data on retry.
   *
   * @throws SQLException if the migrated database cannot be queried
   * @throws IOException if the scripts cannot be read
   */
  @TestTemplate
  public void testUpgradeToTwoZeroSupportsLongColumnNames() throws SQLException, IOException {
    Path scriptDir = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    File upgrade = scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scriptDir.resolve("schema-1.3.0" + suffix).toFile());
    String insert =
        "INSERT INTO table_column_version_info "
            + "(metalake_id, catalog_id, schema_id, table_id, table_version, column_id, column_name, "
            + "column_position, column_type, column_op_type, audit_info) "
            + "VALUES (1, 2, 3, 4, 1, %d, '%s', 0, 'string', 0, '{}')";
    String oldName = "c".repeat(128);
    executeStatements(List.of(String.format(insert, 1, oldName)), "existing 1.3 column");
    executeScript(upgrade);
    String longName = "c".repeat(300);
    executeStatements(List.of(String.format(insert, 2, longName)), "new long column");
    executeScript(upgrade);
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement();
        ResultSet rows =
            statement.executeQuery(
                "SELECT column_name FROM table_column_version_info ORDER BY column_id")) {
      Assertions.assertTrue(rows.next());
      Assertions.assertEquals(oldName, rows.getString(1));
      Assertions.assertTrue(rows.next());
      Assertions.assertEquals(longName, rows.getString(1));
      Assertions.assertFalse(rows.next());
    }
  }

  /**
   * Verifies existing 2.0 maintenance history keeps a policy type snapshot after the policy is
   * deleted, including when the type is backfilled from a soft-deleted {@code policy_meta} row.
   */
  @TestTemplate
  public void testUpgradeToTwoZeroBackfillsMaintenancePolicyType()
      throws SQLException, IOException {
    Path scriptDir = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    File upgrade = scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scriptDir.resolve("schema-2.0.0" + suffix).toFile());
    executeStatements(
        List.of(
            dropMaintenanceActionPolicyTypeIndexSql(),
            "ALTER TABLE table_maintenance_action DROP COLUMN policy_type",
            "ALTER TABLE table_snapshot_metrics DROP COLUMN policy_type",
            "INSERT INTO policy_meta (policy_id, policy_name, policy_type, metalake_id, audit_info,"
                + " current_version, last_version, occ_version, deleted_at) VALUES"
                + " (10, 'compaction', 'system_iceberg_compaction', 1, '{}', 1, 1, 1, 42),"
                + " (11, 'expire', 'system_iceberg_snapshot_expiration', 1, '{}', 1, 1, 1, 0)",
            "INSERT INTO table_maintenance_action (table_id, policy_id, created_at, finished_at)"
                + " VALUES (1, 10, 1, 0), (1, 11, 2, 3), (1, 99, 4, 5)",
            "INSERT INTO table_snapshot_metrics (table_id, policy_id, snapshot_id, metrics_value,"
                + " created_at) VALUES (1, 10, 99, '{\"mse\":1}', 1),"
                + " (1, 11, 100, '{\"snapshot_count\":2}', 2), (1, 99, 101, '{}', 3)"),
        "simulate earlier 2.0 maintenance tables");
    executeScript(upgrade);
    executeScript(upgrade);
    assertMaintenancePolicyType(10L, "system_iceberg_compaction");
    assertMaintenancePolicyType(11L, "system_iceberg_snapshot_expiration");
    assertMaintenancePolicyType(99L, "");
    Map<String, Set<String>> upgradedColumns = readSchemaColumns();
    Assertions.assertTrue(
        hasColumn(upgradedColumns, "table_maintenance_action", "policy_type"),
        "table_maintenance_action.policy_type");
    Assertions.assertTrue(
        hasColumn(upgradedColumns, "table_snapshot_metrics", "policy_type"),
        "table_snapshot_metrics.policy_type");
  }

  /** Verifies an earlier 2.0 maintenance action table gets the result columns, also on a retry. */
  @TestTemplate
  public void testUpgradeToTwoZeroAddsMaintenanceActionResult() throws SQLException, IOException {
    Path scriptDir = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    File upgrade = scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scriptDir.resolve("schema-2.0.0" + suffix).toFile());
    executeStatements(
        List.of(
            "ALTER TABLE table_maintenance_action DROP COLUMN status",
            "ALTER TABLE table_maintenance_action DROP COLUMN error"),
        "simulate earlier 2.0 maintenance action table");
    executeScript(upgrade);
    executeScript(upgrade);
    Map<String, Set<String>> upgradedColumns = readSchemaColumns();
    Assertions.assertTrue(hasColumn(upgradedColumns, "table_maintenance_action", "status"));
    Assertions.assertTrue(hasColumn(upgradedColumns, "table_maintenance_action", "error"));
  }

  private static boolean hasColumn(Map<String, Set<String>> columns, String table, String column) {
    return columns.entrySet().stream()
        .filter(entry -> entry.getKey().equalsIgnoreCase(table))
        .flatMap(entry -> entry.getValue().stream())
        .anyMatch(name -> name.equalsIgnoreCase(column));
  }

  private String dropMaintenanceActionPolicyTypeIndexSql() {
    if ("mysql".equalsIgnoreCase(backendType)) {
      return "ALTER TABLE table_maintenance_action DROP INDEX uk_tma_table_type_finished";
    }
    return "DROP INDEX IF EXISTS uk_tma_table_type_finished";
  }

  private void assertMaintenancePolicyType(long policyId, String expected) throws SQLException {
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        PreparedStatement action =
            connection.prepareStatement(
                "SELECT policy_type FROM table_maintenance_action WHERE policy_id = ?");
        PreparedStatement metrics =
            connection.prepareStatement(
                "SELECT policy_type FROM table_snapshot_metrics WHERE policy_id = ?")) {
      action.setLong(1, policyId);
      metrics.setLong(1, policyId);
      try (ResultSet actionRows = action.executeQuery();
          ResultSet metricRows = metrics.executeQuery()) {
        Assertions.assertTrue(actionRows.next(), "missing action row for policy " + policyId);
        Assertions.assertEquals(expected, actionRows.getString(1));
        Assertions.assertFalse(actionRows.next());
        Assertions.assertTrue(metricRows.next(), "missing metrics row for policy " + policyId);
        Assertions.assertEquals(expected, metricRows.getString(1));
        Assertions.assertFalse(metricRows.next());
      }
    }
  }

  /** Verifies a completed upgrade can be repeated without resetting migrated data. */
  @TestTemplate
  public void testUpgradeToTwoZeroIsIdempotent() throws SQLException, IOException {
    Path scriptDir = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    File upgrade = scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    dropAllTables();
    executeScript(scriptDir.resolve("schema-1.3.0" + suffix).toFile());
    seedUpgradeData();
    executeScript(upgrade);
    executeStatements(
        List.of(
            "UPDATE idp_user_meta SET enabled = FALSE, audit_info = 'preserved audit'",
            "UPDATE idp_group_meta SET group_comment = 'preserved comment'",
            "UPDATE tag_meta SET allowed_values = '[\"blue\"]'",
            "UPDATE tag_relation_meta SET tag_value = 'blue'",
            "UPDATE fileset_meta SET occ_version = 42",
            "UPDATE policy_meta SET occ_version = 43"),
        "customized migrated data");
    Map<String, Set<String>> expectedColumns = readSchemaColumns();
    List<String> expectedIndexes = readSchemaIndexes(expectedColumns.keySet());
    Map<String, List<List<String>>> expectedData = readUpgradeData();
    Assertions.assertEquals(
        List.of(
            "owner_meta:idx_owner_meta_metalake:1:metalake_id:true",
            "owner_meta:idx_owner_meta_metalake:2:deleted_at:true"),
        expectedIndexes.stream()
            .map(index -> index.toLowerCase(Locale.ROOT))
            .filter(index -> index.startsWith("owner_meta:idx_owner_meta_metalake:"))
            .toList());
    if ("mysql".equals(backendType)) {
      // An earlier 2.0 SNAPSHOT used the same index name for metalake_id alone.
      executeStatements(
          List.of(
              "ALTER TABLE owner_meta DROP INDEX idx_owner_meta_metalake,"
                  + " ADD INDEX idx_owner_meta_metalake (metalake_id)"),
          "earlier SNAPSHOT owner index");
    }
    executeScript(upgrade);
    executeScript(upgrade);
    Assertions.assertEquals(expectedColumns, readSchemaColumns());
    Assertions.assertEquals(expectedIndexes, readSchemaIndexes(expectedColumns.keySet()));
    Assertions.assertEquals(expectedData, readUpgradeData(), "Retry must preserve migrated values");
    if ("mysql".equals(backendType)) {
      // Neither rename source nor target exists: this is damage, not an already-applied DDL.
      executeStatements(
          List.of("ALTER TABLE schema_meta DROP INDEX schema_meta_idx_mid"),
          "missing target index");
      AssertionFailedError failure =
          Assertions.assertThrows(AssertionFailedError.class, () -> executeScript(upgrade));
      Assertions.assertInstanceOf(SQLException.class, failure.getCause());
      Assertions.assertTrue(
          failure.getCause().getMessage().contains("'idx_mid'"), failure.getMessage());
    }
    if ("h2".equals(backendType)) {
      executeStatements(
          List.of("ALTER INDEX idx_tid_value RENAME TO wrong_idx_tid_value"),
          "rename explicitly named H2 index");
      try {
        Assertions.assertNotEquals(
            expectedIndexes,
            readSchemaIndexes(expectedColumns.keySet()),
            "An explicitly named H2 index must retain its name in schema comparisons");
      } finally {
        executeStatements(
            List.of("ALTER INDEX wrong_idx_tid_value RENAME TO idx_tid_value"),
            "restore explicitly named H2 index");
      }
    }
    assertSchemaMatchesFreshInstall(expectedColumns, expectedIndexes);
  }

  /** Verifies retries after structural DDL and data updates, including prepared DDL execution. */
  @TestTemplate
  public void testUpgradeToTwoZeroRetriesPartialExecution() throws SQLException, IOException {
    Path scriptDir = upgradeScriptDirectory();
    String suffix = "-" + backendType.toLowerCase() + ".sql";
    File schema = scriptDir.resolve("schema-1.3.0" + suffix).toFile();
    File upgrade = scriptDir.resolve("upgrade-1.3.0-to-2.0.0" + suffix).toFile();
    List<String> statements = extractStatements(upgrade.toPath());
    dropAllTables();
    executeScript(schema);
    seedUpgradeData();
    executeScript(upgrade);
    Map<String, Set<String>> expectedColumns = readSchemaColumns();
    List<String> expectedIndexes = readSchemaIndexes(expectedColumns.keySet());
    Map<String, List<List<String>>> expectedData = readUpgradeData();
    assertSchemaMatchesFreshInstall(expectedColumns, expectedIndexes);

    String lastIndexRename =
        statements.stream()
            .filter(sql -> sql.contains("RENAME INDEX"))
            .reduce((first, last) -> last)
            .orElse("");
    boolean testedIndexRename = false;
    for (int completed = 1; completed <= statements.size(); completed++) {
      String last = statements.get(completed - 1).toUpperCase();
      if (!(last.startsWith("ALTER TABLE")
          || last.startsWith("CREATE ")
          || last.startsWith("UPDATE ")
          || last.startsWith("EXECUTE "))) {
        continue;
      }
      // MySQL renames share one guard shape; sample the first and last rename.
      if (last.startsWith("EXECUTE ")
          && completed >= 3
          && statements.get(completed - 3).contains("RENAME INDEX")) {
        if (testedIndexRename && !statements.get(completed - 3).equals(lastIndexRename)) {
          continue;
        }
        testedIndexRename = true;
      }
      dropAllTables();
      executeScript(schema);
      seedUpgradeData();
      // Close the connection after the prefix, as if the migration process stopped here.
      String checkpoint = "Interrupted after statement " + completed + ": " + last;
      executeStatements(statements.subList(0, completed), checkpoint);
      executeScript(upgrade);
      Assertions.assertEquals(expectedColumns, readSchemaColumns(), checkpoint);
      Assertions.assertEquals(
          expectedIndexes, readSchemaIndexes(expectedColumns.keySet()), checkpoint);
      Assertions.assertEquals(expectedData, readUpgradeData(), checkpoint);
      if ("mysql".equals(backendType)) {
        try (SqlSession session =
                SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
            Connection connection = session.getConnection();
            ResultSet keys =
                connection
                    .getMetaData()
                    .getPrimaryKeys(connection.getCatalog(), null, "table_version_info")) {
          List<String> columns = new ArrayList<>();
          while (keys.next()) {
            columns.add(keys.getString("COLUMN_NAME"));
          }
          Assertions.assertEquals(
              Set.of("table_id", "version", "deleted_at"), Set.copyOf(columns), checkpoint);
        }
      }
    }
  }

  /** Verifies unexpected MySQL primary keys are rejected rather than silently accepted. */
  @TestTemplate
  public void testUpgradeToTwoZeroRejectsUnexpectedPrimaryKey() throws SQLException, IOException {
    if (!"mysql".equals(backendType)) {
      return;
    }
    Path scriptDir = upgradeScriptDirectory();
    for (String key :
        List.of("table_id", "version, table_id, deleted_at", "table_id, version, deleted_at")) {
      dropAllTables();
      executeScript(scriptDir.resolve("schema-1.3.0-mysql.sql").toFile());
      seedUpgradeData();
      // The target key is incomplete while the old unique index remains.
      executeStatements(
          List.of("ALTER TABLE table_version_info ADD PRIMARY KEY (" + key + ")"),
          "unexpected primary key");
      boolean keepLegacyIndex = !key.startsWith("version");
      if (!keepLegacyIndex) {
        // Check column order independently of the legacy-index guard.
        executeStatements(
            List.of("ALTER TABLE table_version_info DROP INDEX uk_table_id_version_deleted_at"),
            "remove legacy index");
      }
      AssertionFailedError failure =
          Assertions.assertThrows(
              AssertionFailedError.class,
              () -> executeScript(scriptDir.resolve("upgrade-1.3.0-to-2.0.0-mysql.sql").toFile()));
      Assertions.assertInstanceOf(SQLException.class, failure.getCause());
      String expectedError = keepLegacyIndex ? "primary key" : "uk_table_id_version_deleted_at";
      Assertions.assertTrue(
          failure.getCause().getMessage().toLowerCase().contains(expectedError),
          failure.getMessage());
      Assertions.assertEquals(
          keepLegacyIndex,
          readSchemaIndexes(Set.of("table_version_info")).stream()
              .anyMatch(index -> index.contains("uk_table_id_version_deleted_at")),
          "Failed conversion must preserve the existing indexes");
    }
  }

  private void assertBindingComments(Statement statement) throws SQLException {
    String tableComment;
    String columnComments;
    switch (backendType.toLowerCase(Locale.ROOT)) {
      case "mysql" -> {
        tableComment =
            "SELECT table_comment FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='glossary_term_binding'";
        columnComments =
            "SELECT column_name, column_comment FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='glossary_term_binding'";
      }
      case "postgresql" -> {
        tableComment = "SELECT obj_description('glossary_term_binding'::regclass, 'pg_class')";
        columnComments =
            "SELECT attname, col_description(attrelid, attnum) FROM pg_attribute WHERE attrelid='glossary_term_binding'::regclass AND attnum>0 AND NOT attisdropped";
      }
      case "h2" -> {
        tableComment =
            "SELECT remarks FROM information_schema.tables WHERE table_schema=CURRENT_SCHEMA AND LOWER(table_name)='glossary_term_binding'";
        columnComments =
            "SELECT column_name, remarks FROM information_schema.columns WHERE table_schema=CURRENT_SCHEMA AND LOWER(table_name)='glossary_term_binding'";
      }
      default -> throw new AssertionError("Unknown backend " + backendType);
    }
    try (ResultSet rows = statement.executeQuery(tableComment)) {
      Assertions.assertTrue(rows.next());
      Assertions.assertTrue(
          StringUtils.isNotBlank(rows.getString(1)), "Missing glossary_term_binding table comment");
    }
    Set<String> columns = new TreeSet<>();
    try (ResultSet rows = statement.executeQuery(columnComments)) {
      while (rows.next()) {
        String name = rows.getString(1).toLowerCase(Locale.ROOT);
        Assertions.assertTrue(
            StringUtils.isNotBlank(rows.getString(2)), "Missing column comment for " + name);
        columns.add(name);
      }
    }
    Assertions.assertEquals(
        Set.of(
            "metalake_id", "term_id", "target_type", "target_id", "view_column_name", "deleted_at"),
        columns);
  }

  private void seedExternalGovernance(int generation) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      Map<Long, String> objects = Map.of(11L, "SCHEMA", 12L, "TABLE", 13L, "TOPIC", 14L, "VIEW");
      for (Map.Entry<Long, String> object : objects.entrySet()) {
        long id = object.getKey();
        String type = object.getValue();
        statement.executeUpdate(
            String.format(
                "INSERT INTO owner_meta (metalake_id, owner_id, owner_type, metadata_object_id, metadata_object_type, audit_info) VALUES (1, 101, 'USER', %d, '%s', '{}')",
                id, type));
        statement.executeUpdate(
            String.format(
                "INSERT INTO role_meta_securable_object (role_id, metadata_object_id, type, privilege_names, privilege_conditions) VALUES (101, %d, '%s', '[]', '[]')",
                id, type));
        statement.executeUpdate(
            String.format(
                "INSERT INTO tag_relation_meta (tag_id, metadata_object_id, metadata_object_type, audit_info) VALUES (102, %d, '%s', '{}')",
                id, type));
        statement.executeUpdate(
            String.format(
                "INSERT INTO statistic_meta (statistic_id, statistic_name, metalake_id, statistic_value, metadata_object_id, metadata_object_type, audit_info) VALUES (%d, 'row_count', 1, '{}', %d, '%s', '{}')",
                id + generation * 1000L, id, type));
      }
    }
  }

  private void assertExternalGovernanceCount(int expected) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      for (String table :
          List.of(
              "owner_meta", "role_meta_securable_object", "tag_relation_meta", "statistic_meta")) {
        try (ResultSet result =
            statement.executeQuery(
                "SELECT COUNT(*) FROM "
                    + table
                    + " WHERE deleted_at = 0 AND metadata_object_id IN (11, 12, 13, 14)")) {
          Assertions.assertTrue(result.next());
          Assertions.assertEquals(expected, result.getInt(1), table);
        }
      }
    }
  }

  private List<String> externalEntityInsertStatements() {
    return List.of(
        "INSERT INTO schema_meta (schema_id, schema_name, metalake_id, catalog_id, audit_info) VALUES (11, 'schema', 1, 2, '{}')",
        "INSERT INTO table_meta (table_id, table_name, metalake_id, catalog_id, schema_id, audit_info) VALUES (12, 'table', 1, 2, 11, '{}')",
        "INSERT INTO topic_meta (topic_id, topic_name, metalake_id, catalog_id, schema_id, audit_info) VALUES (13, 'topic', 1, 2, 11, '{}')",
        "INSERT INTO view_meta (view_id, view_name, metalake_id, catalog_id, schema_id, audit_info) VALUES (14, 'view', 1, 2, 11, '{}')");
  }

  private void assertExternalIdentityPrimaryKey(String table, String idColumn) throws SQLException {
    String actualTable =
        readSchemaColumns().keySet().stream()
            .filter(name -> name.equalsIgnoreCase(table))
            .findFirst()
            .orElseThrow();
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        ResultSet keys =
            connection
                .getMetaData()
                .getPrimaryKeys(connection.getCatalog(), connection.getSchema(), actualTable)) {
      Map<Short, String> columns = new TreeMap<>();
      while (keys.next()) {
        columns.put(
            keys.getShort("KEY_SEQ"), keys.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));
      }
      Assertions.assertEquals(
          List.of(idColumn, "deleted_at"), new ArrayList<>(columns.values()), table);
    }
  }

  /**
   * Verifies the fileset storage location name and model version URI name columns are 256
   * characters wide on every backend, both on a fresh install and after the 2.0.0 upgrade.
   */
  private void assertNameColumnWidths(String source) throws SQLException {
    Map<String, String> columns =
        Map.of(
            "fileset_version_info", "storage_location_name",
            "model_version_info", "model_version_uri_name");
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      for (Map.Entry<String, String> entry : columns.entrySet()) {
        String table = entry.getKey();
        String tableName =
            metaData.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        String columnName =
            metaData.storesUpperCaseIdentifiers()
                ? entry.getValue().toUpperCase(Locale.ROOT)
                : entry.getValue();
        try (ResultSet result =
            metaData.getColumns(connection.getCatalog(), null, tableName, columnName)) {
          Assertions.assertTrue(result.next(), "Column not found: " + table);
          Assertions.assertEquals(
              256,
              result.getInt("COLUMN_SIZE"),
              entry.getValue() + " of " + table + " must be 256 wide after " + source);
        }
      }
    }
  }

  private void assertIdempotencySchema(String source) throws SQLException {
    Map<String, Set<String>> columns = readSchemaColumns();
    String table =
        columns.keySet().stream()
            .filter(name -> name.equalsIgnoreCase("iceberg_idempotency_meta"))
            .findFirst()
            .orElseThrow(
                () -> new AssertionFailedError("Missing idempotency table after " + source));
    Assertions.assertEquals(
        Set.of(
            "idempotency_key",
            "http_method",
            "request_uri",
            "http_status",
            "response_summary",
            "audit_info",
            "created_at",
            "expires_at"),
        Set.copyOf(columns.get(table).stream().map(name -> name.toLowerCase(Locale.ROOT)).toList()),
        "Idempotency columns after " + source);
    Assertions.assertTrue(
        readSchemaIndexes(Set.of(table)).stream()
            .anyMatch(
                index -> index.equalsIgnoreCase(table + ":idx_iim_expires:1:expires_at:true")),
        "Missing idempotency expiry index after " + source);
  }

  private void assertCleanupIndexes(String source) throws SQLException {
    Map<String, String> leadingColumns =
        Map.of(
            "user_role_rel", "role_id",
            "group_role_rel", "role_id",
            "semantic_model_source_rel", "deleted_at");
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      for (Map.Entry<String, String> entry : leadingColumns.entrySet()) {
        String table = entry.getKey();
        String column = entry.getValue();
        String tableName =
            metaData.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        boolean indexed = false;
        try (ResultSet indexes =
            metaData.getIndexInfo(connection.getCatalog(), null, tableName, false, false)) {
          while (indexes.next()) {
            if (indexes.getShort("ORDINAL_POSITION") == 1
                && column.equalsIgnoreCase(indexes.getString("COLUMN_NAME"))) {
              indexed = true;
              break;
            }
          }
        }
        Assertions.assertTrue(
            indexed, "No index leading with " + column + " on " + table + " after " + source);
      }
    }
  }

  private void assertLiveRowIndexes(String source) throws SQLException {
    boolean partialIndex = "postgresql".equals(backendType);
    Map<String, List<String>> lookupColumns =
        Map.of(
            "user_meta", List.of("metalake_id"),
            "role_meta", List.of("metalake_id"),
            "tag_meta", List.of("metalake_id"),
            "policy_meta", List.of("metalake_id"),
            "role_meta_securable_object", List.of("metadata_object_id", "type"),
            "tag_relation_meta", List.of("metadata_object_id", "metadata_object_type"),
            "user_role_rel", List.of("role_id"),
            "policy_tag_relation_meta", List.of("tag_id"));
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection()) {
      DatabaseMetaData metaData = connection.getMetaData();
      for (Map.Entry<String, List<String>> entry : lookupColumns.entrySet()) {
        String table = entry.getKey();
        String index = "idx_" + table + "_live";
        String tableName =
            metaData.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        List<String> expectedKeys = new ArrayList<>(entry.getValue());
        if (!partialIndex) {
          expectedKeys.add("deleted_at");
        }
        List<String> keys = new ArrayList<>();
        try (ResultSet rows =
            metaData.getIndexInfo(
                connection.getCatalog(), connection.getSchema(), tableName, false, false)) {
          while (rows.next()) {
            if (index.equalsIgnoreCase(rows.getString("INDEX_NAME"))) {
              if (partialIndex) {
                Assertions.assertEquals(
                    "(deleted_at = 0)",
                    rows.getString("FILTER_CONDITION"),
                    index + " after " + source);
              }
              keys.add(rows.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));
            }
          }
        }
        Assertions.assertEquals(expectedKeys, keys, index + " after " + source);
      }
    }
  }

  private void assertOntologyMappingUniqueness(String source) throws SQLException {
    String table = "ontology_mapping_meta";
    String databaseTable = "h2".equals(backendType) ? table.toUpperCase(Locale.ROOT) : table;
    List<String> indexes =
        readSchemaIndexes(Set.of(databaseTable)).stream()
            .map(index -> index.toLowerCase(Locale.ROOT))
            .toList();
    String key = table + ":uk_onmm_smid_oid_del:";
    Assertions.assertTrue(
        indexes.containsAll(
            List.of(
                key + "1:semantic_model_id:false",
                key + "2:ontology_id:false",
                key + "3:deleted_at:false")),
        "Missing unique model and ontology mapping key after " + source);
  }

  private void assertSchemaMatchesFreshInstall(
      Map<String, Set<String>> upgradedColumns, List<String> upgradedIndexes)
      throws SQLException, IOException {
    Map<String, Set<String>> expectedColumns = new TreeMap<>(upgradedColumns);
    // The migration intentionally retains this legacy table; fresh 2.0 installs omit it.
    expectedColumns.keySet().removeIf(table -> table.equalsIgnoreCase("policy_relation_meta"));
    List<String> expectedIndexes =
        upgradedIndexes.stream()
            .filter(index -> !index.toLowerCase().startsWith("policy_relation_meta:"))
            .toList();
    dropAllTables();
    executeScript(
        upgradeScriptDirectory().resolve("schema-2.0.0-" + backendType + ".sql").toFile());
    Map<String, Set<String>> freshColumns = readSchemaColumns();
    Assertions.assertEquals(freshColumns, expectedColumns, "Upgrade must match fresh 2.0 columns");
    Assertions.assertEquals(
        readSchemaIndexes(freshColumns.keySet()),
        expectedIndexes,
        "Upgrade must match fresh 2.0 indexes");
  }

  private Path upgradeScriptDirectory() {
    String home = System.getenv("GRAVITINO_HOME");
    Assertions.assertNotNull(home, "GRAVITINO_HOME environment variable is not set");
    return Path.of(home, "scripts", backendType.toLowerCase());
  }

  private void seedUpgradeData() throws SQLException {
    executeStatements(
        List.of(
            "INSERT INTO idp_user_meta (user_id, user_name, password_hash, "
                + "current_version, last_version) VALUES (1, 'user', 'hash', 7, 9)",
            "INSERT INTO idp_group_meta (group_id, group_name) VALUES (1, 'group')",
            "INSERT INTO tag_meta (tag_id, tag_name, metalake_id, audit_info) VALUES (1, "
                + "'tag', 1, '{}')",
            "INSERT INTO tag_relation_meta (id, tag_id, metadata_object_id, "
                + "metadata_object_type, audit_info) VALUES (1, 1, 1, 'TABLE', '{}')",
            "INSERT INTO fileset_meta (fileset_id, fileset_name, metalake_id, catalog_id, "
                + "schema_id, type, audit_info, current_version, last_version) VALUES (1, "
                + "'fileset', 1, 1, 1, 'MANAGED', '{}', 7, 9)",
            "INSERT INTO policy_meta (policy_id, policy_name, policy_type, metalake_id, "
                + "audit_info, current_version, last_version) VALUES (1, 'policy', 'custom', 1, "
                + "'{}', 7, 9)",
            "INSERT INTO table_version_info (table_id, version, deleted_at) VALUES (1, 7, 0)"),
        "source schema data");
  }

  private Map<String, List<List<String>>> readUpgradeData() throws SQLException {
    Map<String, List<List<String>>> data = new TreeMap<>();
    Map<String, String> selections =
        Map.of(
            "idp_user_meta",
                "user_id, user_name, password_hash, current_version, last_version, enabled, audit_info",
            "idp_group_meta", "group_id, group_name, group_comment, audit_info",
            "tag_meta", "tag_id, tag_name, allowed_values",
            "tag_relation_meta", "id, tag_id, metadata_object_id, tag_value",
            "fileset_meta", "fileset_id, current_version, last_version, occ_version",
            "policy_meta", "policy_id, current_version, last_version, occ_version",
            "table_version_info", "table_id, version, deleted_at");
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      for (Map.Entry<String, String> entry : selections.entrySet()) {
        List<List<String>> rows = new ArrayList<>();
        try (ResultSet result =
            statement.executeQuery(
                "SELECT " + entry.getValue() + " FROM " + entry.getKey() + " ORDER BY 1")) {
          while (result.next()) {
            List<String> row = new ArrayList<>();
            for (int column = 1; column <= result.getMetaData().getColumnCount(); column++) {
              row.add(result.getString(column));
            }
            rows.add(row);
          }
        }
        data.put(entry.getKey(), rows);
      }
    }
    return data;
  }

  private Map<String, Set<String>> readSchemaColumns() throws SQLException {
    Map<String, Set<String>> columns = new TreeMap<>();
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        ResultSet result =
            connection
                .getMetaData()
                .getColumns(connection.getCatalog(), connection.getSchema(), "%", "%")) {
      while (result.next()) {
        columns
            .computeIfAbsent(result.getString("TABLE_NAME"), key -> new TreeSet<>())
            .add(result.getString("COLUMN_NAME"));
      }
    }
    Assertions.assertFalse(columns.isEmpty(), "Schema metadata must contain columns");
    return columns;
  }

  private List<String> readSchemaIndexes(Set<String> tables) throws SQLException {
    List<String> indexes = new ArrayList<>();
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection()) {
      Set<String> generatedIndexes = new TreeSet<>();
      if ("h2".equals(backendType)) {
        try (PreparedStatement statement =
            connection.prepareStatement(
                "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES "
                    + "WHERE TABLE_SCHEMA = ? AND IS_GENERATED = TRUE")) {
          statement.setString(1, connection.getSchema());
          try (ResultSet result = statement.executeQuery()) {
            while (result.next()) {
              generatedIndexes.add(result.getString("INDEX_NAME"));
            }
          }
        }
      }
      for (String table : tables) {
        try (ResultSet result =
            connection
                .getMetaData()
                .getIndexInfo(
                    connection.getCatalog(), connection.getSchema(), table, false, false)) {
          while (result.next()) {
            if (result.getShort("ORDINAL_POSITION") == 0) {
              continue;
            }
            // H2 appends counters to generated constraint indexes. Keep the constraint name so
            // a named unique index and its fresh-install constraint compare equally; explicit
            // index names are never normalized.
            String name = result.getString("INDEX_NAME");
            if (generatedIndexes.contains(name)) {
              name =
                  name.replaceFirst("_INDEX_[0-9A-F]+$", "")
                      .replaceFirst("^PRIMARY_KEY_[0-9A-F]+$", "");
            }
            indexes.add(
                table
                    + ":"
                    + name
                    + ":"
                    + result.getShort("ORDINAL_POSITION")
                    + ":"
                    + result.getString("COLUMN_NAME")
                    + ":"
                    + result.getBoolean("NON_UNIQUE"));
          }
        }
      }
    }
    indexes.sort(Comparator.naturalOrder());
    return indexes;
  }

  private void executeStatements(List<String> statements, String context) throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        Assertions.assertDoesNotThrow(() -> statement.execute(sql), context + ", sql: " + sql);
      }
    }
  }

  private void executeScript(File scriptFile) throws IOException, SQLException {
    List<String> ddls = extractStatements(scriptFile.toPath());
    try (SqlSession sqlSession =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = sqlSession.getConnection();
        Statement statement = connection.createStatement()) {
      for (String ddl : ddls) {
        Assertions.assertDoesNotThrow(
            () -> statement.execute(ddl),
            "Failed to execute DDL in file " + scriptFile.getName() + " ddl: " + ddl);
      }
    }
  }

  private List<String> extractStatements(Path sqlFile) throws IOException {
    String executableSql =
        Files.readAllLines(sqlFile).stream()
            .map(String::trim)
            .filter(line -> !line.isEmpty())
            .filter(line -> !line.startsWith("--"))
            .reduce((left, right) -> left + "\n" + right)
            .orElse("");

    return Arrays.stream(executableSql.split(";"))
        .map(String::trim)
        .filter(s -> !s.isEmpty())
        .toList();
  }

  private void dropAllTables() throws SQLException {
    try (SqlSession sqlSession =
        SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true)) {
      try (Connection connection = sqlSession.getConnection()) {
        if ("postgresql".equals(backendType)) {
          dropAllTablesForPostgreSQL(connection);
        } else {
          dropAllTablesForMySQLCompatible(connection);
        }
      }
    }
  }

  private void dropAllTablesForMySQLCompatible(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      String query = "SHOW TABLES";
      List<String> tableList = new ArrayList<>();
      try (ResultSet rs = statement.executeQuery(query)) {
        while (rs.next()) {
          tableList.add(rs.getString(1));
        }
      }
      for (String table : tableList) {
        statement.execute("DROP TABLE " + table);
      }
    }
  }

  private void dropAllTablesForPostgreSQL(Connection connection) throws SQLException {
    String query =
        "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()";
    List<String> tableList = new ArrayList<>();
    try (ResultSet rs = connection.createStatement().executeQuery(query)) {
      while (rs.next()) {
        tableList.add(rs.getString(1));
      }
    }

    if (tableList.isEmpty()) {
      return;
    }

    for (String table : tableList) {
      connection.createStatement().execute("DROP TABLE " + table);
    }
  }

  private void assertUpgradedArticleStorage() throws IOException {
    createAndInsertMakeLake("article_lake");
    var store = KnowledgeBaseArticleMetaService.getInstance();
    var article =
        KnowledgeBaseArticleEntity.builder()
            .withNamespace(Namespace.of("article_lake"))
            .withId(31L)
            .withName("guide")
            .withTitle("Guide")
            .withBodyUpdate(ArticleBody.of(ArticleBody.Format.MARKDOWN, "# Guide"))
            .withBindings(Set.of(new Binding("TABLE", 123L)))
            .withAuditInfo(AUDIT_INFO)
            .build();
    store.insert(article, false);
    var stored = store.get(article.nameIdentifier());
    Assertions.assertEquals(article.id(), stored.id());
    Assertions.assertEquals(article.bindings(), stored.bindings());
    Assertions.assertEquals(
        article.bodyUpdate(), store.getContent(article.nameIdentifier()).body());
    Assertions.assertThrows(
        NameConflictException.class,
        () -> store.insert(article.toBuilder().withId(32L).build(), false));
  }

  private void assertGlossaryLiveUniqueness() throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession(true);
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      String insert =
          "INSERT INTO glossary_term_meta (term_id, metalake_id, name, name_key, "
              + "status, links, source_ref, properties, audit_info) VALUES (%d, 100, '%s', '%s', "
              + "'DRAFT', '[]', '%s', '{}', '{}')";
      for (int generation = 1; generation <= 3; generation++) {
        String name = generation == 3 ? "other" : "churn";
        statement.executeUpdate(String.format(insert, generation, name, name, "source"));
        Assertions.assertThrows(
            SQLException.class,
            () -> statement.executeUpdate(String.format(insert, 10, name, name, "different")));
        Assertions.assertThrows(
            SQLException.class,
            () -> statement.executeUpdate(String.format(insert, 11, "unused", "unused", "source")));
        statement.executeUpdate(
            "UPDATE glossary_term_meta SET deleted_at=123456 WHERE deleted_at=0");
      }
      try (ResultSet rows =
          statement.executeQuery(
              "SELECT COUNT(*) FROM glossary_term_meta WHERE deleted_at=123456")) {
        Assertions.assertTrue(rows.next());
        Assertions.assertEquals(3, rows.getInt(1));
      }
      // Multiple published/rejected rows with NULL reserved_name may coexist in the same metalake,
      // while two unpublished candidates cannot reserve the same normalized name.
      statement.executeUpdate(
          "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision, reserved_name) VALUES (101, 100, 1, NULL)");
      statement.executeUpdate(
          "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision, reserved_name) VALUES (102, 100, 1, NULL)");
      statement.executeUpdate(
          "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision, reserved_name) VALUES (103, 100, 1, 'pending')");
      Assertions.assertThrows(
          SQLException.class,
          () ->
              statement.executeUpdate(
                  "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision, reserved_name) VALUES (104, 100, 1, 'pending')"));
      statement.executeUpdate(
          "INSERT INTO glossary_term_revision_head (term_id, metalake_id, last_revision, reserved_name) VALUES (105, 101, 1, 'pending')");
      statement.executeUpdate(
          "DELETE FROM glossary_term_revision_head WHERE term_id BETWEEN 101 AND 105");
    }
  }

  private void assertGlossarySchema() throws SQLException {
    try (SqlSession session =
            SqlSessionFactoryHelper.getInstance().getSqlSessionFactory().openSession();
        Connection connection = session.getConnection();
        Statement statement = connection.createStatement()) {
      assertTableAndColumnComments(connection, "glossary_term_revision_head");
      assertTableAndColumnComments(connection, "glossary_term_revision_info");
      try (ResultSet rows =
          statement.executeQuery(
              "SELECT term_id, metalake_id, name, name_key, definition, status, links, source_ref, properties, audit_info, current_version, deleted_at FROM glossary_term_meta WHERE 1=0")) {
        Assertions.assertEquals(12, rows.getMetaData().getColumnCount());
      }
      try (ResultSet rows =
          statement.executeQuery(
              "SELECT term_id, metalake_id, synonym, synonym_key, deleted_at FROM glossary_term_synonym WHERE 1=0")) {
        Assertions.assertEquals(5, rows.getMetaData().getColumnCount());
      }
      try (ResultSet rows =
          statement.executeQuery(
              "SELECT term_id, revision_id, base_meta_version, lifecycle, snapshot FROM glossary_term_revision_info WHERE 1=0")) {
        Assertions.assertEquals(5, rows.getMetaData().getColumnCount());
      }
      try (ResultSet rows =
          statement.executeQuery(
              "SELECT term_id, metalake_id, published_revision, candidate_revision, last_revision, reserved_name FROM glossary_term_revision_head WHERE 1=0")) {
        Assertions.assertEquals(6, rows.getMetaData().getColumnCount());
      }
    }
  }

  private void assertGeneralColumn(Connection connection) throws SQLException {
    DatabaseMetaData metadata = connection.getMetaData();
    boolean upper = metadata.storesUpperCaseIdentifiers();
    try (ResultSet columns =
        metadata.getColumns(
            connection.getCatalog(),
            null,
            upper ? "DOMAIN_META" : "domain_meta",
            upper ? "IS_GENERAL" : "is_general")) {
      Assertions.assertTrue(columns.next(), "Missing domain_meta.is_general");
      Assertions.assertEquals(DatabaseMetaData.columnNoNulls, columns.getInt("NULLABLE"));
      Assertions.assertEquals(
          "whether this is the built-in General domain of the metalake",
          columns.getString("REMARKS"));
    }
  }

  private void assertTableAndColumnComments(Connection connection, String table)
      throws SQLException {
    DatabaseMetaData metadata = connection.getMetaData();
    String name = metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
    try (ResultSet tables = metadata.getTables(connection.getCatalog(), null, name, null)) {
      Assertions.assertTrue(tables.next(), table);
      Assertions.assertFalse(isMissingComment(tables), table + " needs a table comment");
    }
    try (ResultSet columns = metadata.getColumns(connection.getCatalog(), null, name, "%")) {
      while (columns.next()) {
        Assertions.assertFalse(
            isMissingComment(columns),
            table + "." + columns.getString("COLUMN_NAME") + " needs a column comment");
      }
    }
  }

  private boolean isMissingComment(ResultSet metadata) throws SQLException {
    String comment = metadata.getString("REMARKS");
    return comment == null || comment.isBlank();
  }
}
