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
package org.apache.gravitino.storage.relational.database;

import java.lang.reflect.Method;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestH2Database {

  /** Resolves an existing file without creating or upgrading a database. */
  @Test
  public void testOfflineConnectionUrl() {
    Config config = new Config(false) {};
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL, "jdbc:h2");
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH, "/tmp/migration-db");
    Assertions.assertEquals(
        "jdbc:h2:file:/tmp/migration-db;DB_CLOSE_DELAY=-1;MODE=MYSQL;AUTO_SERVER=TRUE"
            + ";OPTIMIZE_REUSE_RESULTS=0",
        H2Database.getConnectionUrl(config));
    config.set(
        Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL, "jdbc:h2:file:/tmp/explicit-db;MODE=MYSQL");
    Assertions.assertTrue(
        H2Database.getConnectionUrl(config).startsWith("jdbc:h2:file:/tmp/explicit-db;"));
    Assertions.assertTrue(
        H2Database.getConnectionUrl(config).endsWith(";OPTIMIZE_REUSE_RESULTS=0"));
    config.set(
        Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL,
        "jdbc:h2:file:/tmp/explicit-db;optimize_reuse_results=1");
    Assertions.assertFalse(
        H2Database.getConnectionUrl(config).contains("OPTIMIZE_REUSE_RESULTS=0"));
  }

  /**
   * A query that runs while another connection is committing must not keep returning the old row
   * afterwards.
   */
  @Test
  public void testReadsAfterConcurrentCommitAreNotStale(@TempDir Path directory) throws Exception {
    Config config = new Config(false) {};
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL, "jdbc:h2");
    config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH, directory.resolve("db").toString());
    String url = H2Database.getConnectionUrl(config);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Connection reader = DriverManager.getConnection(url, "gravitino", "gravitino");
        Connection writer = DriverManager.getConnection(url, "gravitino", "gravitino");
        Statement setup = writer.createStatement()) {
      try {
        setup.execute("CREATE TABLE stale_read (id INT PRIMARY KEY, version INT)");
        setup.execute("INSERT INTO stale_read VALUES (1, 0)");
        writer.setAutoCommit(false);
        AtomicInteger committed = new AtomicInteger();
        Future<?> writes =
            executor.submit(
                () -> {
                  try (PreparedStatement update =
                      writer.prepareStatement("UPDATE stale_read SET version = ? WHERE id = 1")) {
                    for (int version = 1; version <= 500; version++) {
                      update.setInt(1, version);
                      update.executeUpdate();
                      writer.commit();
                      committed.set(version);
                    }
                  }
                  return null;
                });
        try (PreparedStatement read =
            reader.prepareStatement("SELECT version FROM stale_read WHERE id = 1")) {
          while (!writes.isDone()) {
            int expected = committed.get();
            Assertions.assertTrue(readInt(read) >= expected, "Read older than the last commit");
          }
          writes.get();
          Assertions.assertEquals(committed.get(), readInt(read));
        }
      } finally {
        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);
        // DB_CLOSE_DELAY keeps the database open after the connections close.
        setup.execute("SHUTDOWN");
      }
    }
  }

  private static int readInt(PreparedStatement statement) throws SQLException {
    try (ResultSet rows = statement.executeQuery()) {
      Assertions.assertTrue(rows.next());
      return rows.getInt(1);
    }
  }

  @Test
  public void testGetStoragePathWithRelativePathWhenGravitinoHomeMissing() throws Exception {
    String javaBin = System.getProperty("java.home") + "/bin/java";
    String classPath = System.getProperty("java.class.path");
    String className =
        "org.apache.gravitino.storage.relational.database.H2DatabaseStoragePathProbe";

    ProcessBuilder pb = new ProcessBuilder(javaBin, "-cp", classPath, className);
    pb.environment().remove("GRAVITINO_HOME");
    Process process = pb.start();
    int exitCode = process.waitFor();

    Assertions.assertEquals(
        1,
        exitCode,
        "Expected relative storage path resolution to fail when GRAVITINO_HOME is unset");
  }
}

class H2DatabaseStoragePathProbe {
  public static void main(String[] args) {
    try {
      Config config = new Config(false) {};
      config.set(Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH, "relative-db-path");

      Method getStoragePath = H2Database.class.getDeclaredMethod("getStoragePath", Config.class);
      getStoragePath.setAccessible(true);
      getStoragePath.invoke(null, config);
      System.exit(0);
    } catch (Exception e) {
      if (e.getCause() instanceof IllegalArgumentException
          && e.getCause().getMessage().contains("GRAVITINO_HOME")) {
        System.exit(1);
      }
      System.exit(2);
    }
  }
}
