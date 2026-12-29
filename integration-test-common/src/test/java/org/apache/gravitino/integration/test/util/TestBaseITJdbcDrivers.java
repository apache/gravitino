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
package org.apache.gravitino.integration.test.util;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

class TestBaseITJdbcDrivers {
  @Test
  @EnabledIfSystemProperty(named = "gravitino.test.jdbcDriverDir", matches = ".+")
  void testGradleStagesOnlyDeployDrivers(@TempDir Path home) throws IOException {
    BaseIT.setupJdbcDrivers(ITUtils.getJdbcDriverDir(), home);
    String[] jars = home.resolve("libs").toFile().list();
    Assertions.assertNotNull(jars);
    Assertions.assertEquals(4, jars.length);
    for (String prefix :
        Arrays.asList("mysql-connector-java-", "postgresql-", "clickhouse-jdbc-", "sqlite-jdbc-")) {
      Assertions.assertTrue(Arrays.stream(jars).anyMatch(name -> name.startsWith(prefix)));
    }
    Assertions.assertTrue(Arrays.stream(jars).anyMatch(name -> name.endsWith("-all.jar")));
  }

  @Test
  void testInstallAndCleanDrivers(@TempDir Path home) throws IOException {
    Path staged = Files.createDirectory(home.resolve("staged"));
    Path mysql = Files.write(staged.resolve("mysql-connector-java-8.0.26.jar"), new byte[] {1, 2});
    Path clickhouse = Files.write(staged.resolve("clickhouse-jdbc-0.7.1-all.jar"), new byte[] {2});
    Path libs = Files.createDirectory(home.resolve("libs"));
    Path iceberg = home.resolve("catalogs/lakehouse-iceberg/libs");
    Path old = Files.createFile(libs.resolve("mysql-connector-java-8.0.25.jar"));
    Path unrelated = Files.createFile(libs.resolve("other.jar"));

    BaseIT.setupJdbcDrivers(staged, home);
    Files.write(iceberg.resolve(mysql.getFileName()), new byte[] {1});
    Files.write(libs.resolve(clickhouse.getFileName()), new byte[] {0});
    BaseIT.setupJdbcDrivers(staged, home);

    Assertions.assertFalse(Files.exists(old));
    Assertions.assertTrue(Files.exists(unrelated));
    for (Path destination : Arrays.asList(libs, iceberg)) {
      for (Path driver : Arrays.asList(mysql, clickhouse)) {
        Assertions.assertArrayEquals(
            Files.readAllBytes(driver),
            Files.readAllBytes(destination.resolve(driver.getFileName())));
      }
    }
  }

  @Test
  void testInstallOnlySqliteForIcebergRest(@TempDir Path home) throws IOException {
    Path libs = home.resolve("libs");
    Path staged = Files.createDirectory(home.resolve("staged"));
    Path mysql = Files.createFile(staged.resolve("mysql-connector-java-8.0.26.jar"));
    Assertions.assertThrows(
        IOException.class, () -> ITUtils.installJdbcDrivers(staged, libs, "sqlite-jdbc-"));
    Path sqlite = Files.createFile(staged.resolve("sqlite-jdbc-3.42.0.0.jar"));
    ITUtils.installJdbcDrivers(staged, libs, "sqlite-jdbc-");
    Assertions.assertTrue(Files.exists(libs.resolve(sqlite.getFileName())));
    Assertions.assertFalse(Files.exists(libs.resolve(mysql.getFileName())));
  }

  @Test
  void testMissingOrEmptyStagingDirectory(@TempDir Path home) throws IOException {
    Path staged = home.resolve("staged");
    Assertions.assertThrows(IOException.class, () -> BaseIT.setupJdbcDrivers(staged, home));
    Files.createDirectory(staged);
    Assertions.assertThrows(IOException.class, () -> BaseIT.setupJdbcDrivers(staged, home));
  }
}
