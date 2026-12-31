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

import static org.apache.gravitino.dto.util.DTOConverters.toDTO;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.gravitino.dto.rel.ColumnDTO;
import org.apache.gravitino.dto.rel.expressions.LiteralDTO;
import org.apache.gravitino.dto.rel.partitions.IdentityPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.ListPartitionDTO;
import org.apache.gravitino.dto.rel.partitions.PartitionDTO;
import org.apache.gravitino.dto.rel.partitions.RangePartitionDTO;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.partitions.Partition;
import org.junit.jupiter.api.Assertions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ITUtils {

  private static final int PORT_CHECK_TIMEOUT_MS = 500;
  private static final Logger LOG = LoggerFactory.getLogger(ITUtils.class);
  private static final String CI_ENV = "CI";
  private static final String GITHUB_ACTIONS_ENV = "GITHUB_ACTIONS";

  public static final String TEST_MODE = "testMode";
  public static final String EMBEDDED_TEST_MODE = "embedded";
  public static final String DEPLOY_TEST_MODE = "deploy";

  /** Returns the directory populated by Gradle for deploy integration tests. */
  public static Path getJdbcDriverDir() {
    String dir = System.getProperty("gravitino.test.jdbcDriverDir");
    if (dir == null) {
      throw new IllegalStateException(
          "Run deploy integration tests with Gradle to stage JDBC drivers");
    }
    return Paths.get(dir);
  }

  /**
   * Copies staged JDBC drivers matching the file name prefix and returns their file names. An empty
   * prefix selects all drivers.
   *
   * @throws IOException if no matching driver is staged or a copy fails
   */
  public static List<String> installJdbcDrivers(Path driverDir, Path destination, String prefix)
      throws IOException {
    String[] drivers =
        driverDir.toFile().list((dir, name) -> name.startsWith(prefix) && name.endsWith(".jar"));
    if (drivers == null || drivers.length == 0) {
      throw new IOException("No JDBC drivers matching " + prefix + "*.jar in " + driverDir);
    }
    Files.createDirectories(destination);
    for (String name : drivers) {
      Path source = driverDir.resolve(name);
      Path target = destination.resolve(name);
      // A previous run may have stopped mid-copy, leaving a partial JAR.
      if (!Files.exists(target) || Files.mismatch(source, target) != -1) {
        Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
      }
    }
    return Arrays.asList(drivers);
  }

  public static String joinPath(String... dirs) {
    return String.join(File.separator, dirs);
  }

  public static String[] splitPath(String path) {
    return path.split(File.separator);
  }

  /**
   * Loads a properties template, applies overrides, and writes the effective configuration.
   *
   * @param configTempFileName The template properties file.
   * @param configFileName The destination properties file.
   * @param configMap The configuration overrides.
   * @throws IOException If reading or writing the configuration fails.
   */
  public static void rewriteConfigFile(
      String configTempFileName, String configFileName, Map<String, String> configMap)
      throws IOException {
    Properties props = new Properties();
    try (InputStream inputStream = Files.newInputStream(Paths.get(configTempFileName))) {
      props.load(inputStream);
    }
    props.putAll(configMap);
    overwriteConfigFile(configFileName, props);
  }

  /**
   * Writes effective string properties, including inherited defaults, in the format read by {@link
   * Properties#load(InputStream)}.
   *
   * @param configFileName The destination properties file.
   * @param props The properties to write.
   * @throws IOException If writing the configuration fails.
   */
  public static void overwriteConfigFile(String configFileName, Properties props)
      throws IOException {
    Properties propertiesToWrite = new Properties();
    for (String key : props.stringPropertyNames()) {
      propertiesToWrite.setProperty(key, props.getProperty(key));
    }
    try (OutputStream outputStream = Files.newOutputStream(Paths.get(configFileName))) {
      // Pair the writer with Properties.load(InputStream) used by server startup. Escaping also
      // preserves Unicode paths and literal backslashes through subsequent configuration rewrites.
      propertiesToWrite.store(outputStream, null);
    }
  }

  public static void assertionsTableInfo(
      String tableName,
      String tableComment,
      List<Column> columns,
      Map<String, String> properties,
      Index[] indexes,
      Transform[] partitioning,
      Table table) {
    Assertions.assertEquals(tableName, table.name());
    Assertions.assertEquals(tableComment, table.comment());
    Assertions.assertEquals(columns.size(), table.columns().length);
    for (int i = 0; i < columns.size(); i++) {
      assertColumn(columns.get(i), table.columns()[i]);
    }
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      Assertions.assertEquals(entry.getValue(), table.properties().get(entry.getKey()));
    }
    if (ArrayUtils.isNotEmpty(indexes)) {
      Assertions.assertEquals(indexes.length, table.index().length);

      Map<String, Index> indexByName =
          Arrays.stream(indexes).collect(Collectors.toMap(Index::name, index -> index));

      for (int i = 0; i < table.index().length; i++) {
        Assertions.assertTrue(indexByName.containsKey(table.index()[i].name()));
        Assertions.assertEquals(
            indexByName.get(table.index()[i].name()).type(), table.index()[i].type());
        for (int j = 0; j < table.index()[i].fieldNames().length; j++) {
          for (int k = 0; k < table.index()[i].fieldNames()[j].length; k++) {
            Assertions.assertEquals(
                indexByName.get(table.index()[i].name()).fieldNames()[j][k],
                table.index()[i].fieldNames()[j][k]);
          }
        }
      }
    }
    Assertions.assertTrue(Arrays.deepEquals(table.partitioning(), partitioning));
  }

  public static void assertColumn(Column expected, Column actual) {
    if (!(actual instanceof ColumnDTO)) {
      actual = toDTO(actual);
    }
    if (!(expected instanceof ColumnDTO)) {
      expected = toDTO(expected);
    }

    Assertions.assertEquals(expected.name(), actual.name());
    Assertions.assertEquals(expected.dataType(), actual.dataType());
    Assertions.assertEquals(expected.nullable(), actual.nullable());
    Assertions.assertEquals(expected.comment(), actual.comment());
    Assertions.assertEquals(expected.autoIncrement(), actual.autoIncrement());
    if (expected.defaultValue().equals(Column.DEFAULT_VALUE_NOT_SET) && expected.nullable()) {
      Assertions.assertEquals(LiteralDTO.NULL, actual.defaultValue());
    } else {
      Assertions.assertEquals(expected.defaultValue(), actual.defaultValue());
    }
  }

  public static void assertPartition(Partition expected, Partition actual) {
    if (!(expected instanceof PartitionDTO)) {
      expected = toDTO(expected);
    }
    if (!(actual instanceof PartitionDTO)) {
      actual = toDTO(actual);
    }

    Assertions.assertEquals(expected.name(), actual.name());
    Assertions.assertEquals(((PartitionDTO) expected).type(), ((PartitionDTO) actual).type());
    if (expected instanceof RangePartitionDTO) {
      Assertions.assertEquals(
          ((RangePartitionDTO) expected).upper(), ((RangePartitionDTO) actual).upper());
      Assertions.assertEquals(
          ((RangePartitionDTO) expected).lower(), ((RangePartitionDTO) actual).lower());
    } else if (expected instanceof ListPartitionDTO) {
      Assertions.assertTrue(
          Arrays.deepEquals(
              ((ListPartitionDTO) expected).lists(), ((ListPartitionDTO) actual).lists()));
    } else if (expected instanceof IdentityPartitionDTO) {
      Assertions.assertTrue(
          Arrays.deepEquals(
              ((IdentityPartitionDTO) expected).fieldNames(),
              ((IdentityPartitionDTO) actual).fieldNames()));
      Assertions.assertTrue(
          Arrays.equals(
              ((IdentityPartitionDTO) expected).values(),
              ((IdentityPartitionDTO) actual).values()));
    }
  }

  public static boolean isEmbedded() {
    String mode =
        System.getProperty(TEST_MODE) == null
            ? EMBEDDED_TEST_MODE
            : System.getProperty(ITUtils.TEST_MODE);

    return Objects.equals(mode, ITUtils.EMBEDDED_TEST_MODE);
  }

  public static String icebergVersion() {
    return System.getProperty("ICEBERG_VERSION");
  }

  public static String getBundleJarSourceFile(String bundleName) {
    String jarName = ITUtils.getBundleJarName(bundleName);
    String gcsJars = ITUtils.joinPath(ITUtils.getBundleJarDirectory(bundleName), jarName);
    return "file://" + gcsJars;
  }

  public static String getBundleJarName(String bundleName) {
    return String.format("gravitino-%s-%s.jar", bundleName, System.getenv("PROJECT_VERSION"));
  }

  public static String getBundleJarDirectory(String bundleName) {
    return ITUtils.joinPath(
        System.getenv("GRAVITINO_ROOT_DIR"), "bundles", bundleName, "build", "libs");
  }

  public static void cleanDisk() {
    if (!isCiEnvironment(System.getenv())) {
      LOG.info("Skip disk cleanup because current environment is not CI.");
      return;
    }

    Object output =
        CommandExecutor.executeCommandLocalHost(
            "df -h", false, ProcessData.TypesOfData.STREAMS_MERGED, Map.of());
    LOG.info("Before clean: Command df -h output:\n{}", output);
    output =
        CommandExecutor.executeCommandLocalHost(
            "free -m", false, ProcessData.TypesOfData.STREAMS_MERGED, Map.of());
    LOG.info("Before clean: Command free -m output:\n{}", output);

    // Execute docker container prune -f to clean only stopped containers in CI.
    ProcessBuilder processBuilder =
        new ProcessBuilder("/bin/bash", "-c", "docker container prune -f");
    try {
      Process process = processBuilder.start();
      int exitCode = process.waitFor();
      if (exitCode != 0) {
        throw new RuntimeException("Failed to execute free memory exit code: " + exitCode);
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to execute free memory command", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Interrupted while waiting for util_free_space.sh to finish", e);
    }

    output =
        CommandExecutor.executeCommandLocalHost(
            "df -h", false, ProcessData.TypesOfData.STREAMS_MERGED, Map.of());
    LOG.info("After clean: Command df -h output:\n{}", output);
    output =
        CommandExecutor.executeCommandLocalHost(
            "free -m", false, ProcessData.TypesOfData.STREAMS_MERGED, Map.of());
    LOG.info("After clean: Command free -m output:\n{}", output);
  }

  static boolean isCiEnvironment(Map<String, String> env) {
    return "true".equalsIgnoreCase(env.get(CI_ENV))
        || "true".equalsIgnoreCase(env.get(GITHUB_ACTIONS_ENV));
  }

  private ITUtils() {}

  /**
   * Refuses to start a server on a port something else already holds.
   *
   * <p>The readiness probe that follows a deploy mode launch only asks whether an HTTP server
   * answers on the port, not whether it is the one just launched. A Gravitino left behind by an
   * interrupted run therefore satisfies it, and the suite proceeds against a stranger with
   * unrelated configuration, failing later in ways that point away from the cause. Checking here
   * turns that into an immediate, accurate error.
   *
   * @param host The host the server is configured to bind.
   * @param port The port the server is configured to bind.
   * @throws IllegalStateException If something already listens on the port.
   */
  public static void checkServerPortIsFree(String host, int port) {
    try (Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress(host, port), PORT_CHECK_TIMEOUT_MS);
    } catch (IOException e) {
      // Nothing answered, which is what we want.
      return;
    }

    throw new IllegalStateException(
        String.format(
            "Something already listens on %s:%d, so the server under test cannot bind it and the "
                + "readiness probe would accept the existing process as if it were ours. Stop it "
                + "first, for instance with `lsof -nP -iTCP:%d -sTCP:LISTEN`.",
            host, port, port));
  }
}
