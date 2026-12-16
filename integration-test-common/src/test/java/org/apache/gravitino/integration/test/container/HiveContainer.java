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
package org.apache.gravitino.integration.test.container;

import static java.lang.String.format;
import static org.testcontainers.shaded.org.awaitility.Awaitility.await;
import static org.testcontainers.utility.MountableFile.forClasspathResource;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import java.io.File;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.rnorth.ducttape.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.Network;

public class HiveContainer extends BaseContainer {
  public static final Logger LOG = LoggerFactory.getLogger(HiveContainer.class);

  public static final String DEFAULT_IMAGE = System.getenv("GRAVITINO_CI_HIVE_DOCKER_IMAGE");
  public static final String KERBEROS_IMAGE =
      System.getenv("GRAVITINO_CI_KERBEROS_HIVE_DOCKER_IMAGE");

  public static final String HOST_NAME = "gravitino-ci-hive";
  public static final String HADOOP_USER_NAME = "HADOOP_USER_NAME";
  // Specify the Hive version to start the Hive container, currently support `hive2`(default) and
  // `hive3`
  public static final String HIVE_RUNTIME_VERSION = "HIVE_RUNTIME_VERSION";
  public static final String HIVE2 = "hive2"; // The Hive container default version
  public static final String HIVE3 = "hive3";
  public static final String ENABLE_SQL_BASE_AUTHORIZATION = "ENABLE_SQL_BASE_AUTHORIZATION";
  /** Enables HMS schema resolution and metadata alters for the SerDe schema test fixtures. */
  public static final String ENABLE_SERDE_SCHEMA_TESTS = "ENABLE_SERDE_SCHEMA_TESTS";

  /** Container setting that starts Hive without HiveServer2. */
  static final String SKIP_HIVESERVER2 = "SKIP_HIVESERVER2";

  // Written in the container after its full status check passed.
  private static final String STATUS_CHECKED_MARKER = "/tmp/.gravitino-status-checked";

  // Delay before the first status check, shorter than the poll interval it used to wait.
  private static final int FIRST_STATUS_CHECK_DELAY_SECONDS = 3;

  private static final int MYSQL_PORT = 3306;
  public static final int HDFS_DEFAULTFS_PORT = 9000;
  public static final int HIVE_METASTORE_PORT = 9083;
  public static final int HIVE_SERVICE_PORT = 10000;

  private static final String HIVE_LOG_PATH = "/tmp/root/";
  private static final String HDFS_LOG_PATH = "/usr/local/hadoop/logs/";

  public static Builder builder() {
    return new Builder();
  }

  protected HiveContainer(
      String image,
      String hostName,
      Set<Integer> ports,
      Map<String, String> extraHosts,
      Map<String, String> filesToMount,
      Map<String, String> envVars,
      Optional<Network> network) {
    super(image, hostName, ports, extraHosts, filesToMount, envVars, network);
  }

  public String getHostName() {
    return hostName;
  }

  @Override
  protected void setupContainer() {
    super.setupContainer();
    Map<String, String> env = container.getEnvMap();
    if ("true".equals(env.get(ENABLE_SERDE_SCHEMA_TESTS))
        || "true".equals(env.get(SKIP_HIVESERVER2))) {
      container.withCopyFileToContainer(
          forClasspathResource("hive/start-hive.sh"), "/tmp/start-hive.sh");
      container.withCreateContainerCmdModifier(
          command -> command.withEntrypoint("/bin/bash", "/tmp/start-hive.sh"));
    }
    withLogConsumer(new PrintingContainerLog(format("%-14s| ", "HiveContainer-" + hostName)));
  }

  @Override
  public void start() {
    super.start();
    // Only a container configured for reuse can come from an earlier test task.
    boolean reusable = container.isShouldBeReused();
    if (reusable && statusChecked()) {
      // Testcontainers reused a container whose full check already passed in an earlier test
      // task, so only check that the metastore still accepts connections.
      LOG.info("Skip the full status check of the reused Hive container {}", hostName);
      waitForMetastorePort();
      return;
    }
    Preconditions.check("Hive container startup failed!", checkContainerStatus(15));
    if (reusable) {
      markStatusChecked();
    }
  }

  @Override
  public void close() {
    copyHiveLog();
    super.close();
  }

  void copyHiveLog() {
    try {
      String destPath = System.getenv("IT_PROJECT_DIR");
      LOG.info("Copy Hive log file to {}", destPath);

      String hiveLogJarPath = "/hive.tar";
      String HdfsLogJarPath = "/hdfs.tar";

      // Pack the jar files
      container.execInContainer("tar", "cf", hiveLogJarPath, HIVE_LOG_PATH);
      container.execInContainer("tar", "cf", HdfsLogJarPath, HDFS_LOG_PATH);

      // Include the host name, so a task with both the Hive and the Kerberos Hive container keeps
      // the logs of both.
      container.copyFileFromContainer(
          hiveLogJarPath, destPath + File.separator + "hive-" + hostName + ".tar");
      container.copyFileFromContainer(
          HdfsLogJarPath, destPath + File.separator + "hdfs-" + hostName + ".tar");
    } catch (Exception e) {
      LOG.warn("Can't copy Hive log for:", e);
    }
  }

  private void outputHiveStatus() {
    Container.ExecResult execResult = executeInContainer("hdfs", "dfsadmin", "-report");
    LOG.info("HDFS report, stdout: {}, stderr: {}", execResult.getStdout(), execResult.getStderr());

    execResult = executeInContainer("hive", "-e", "\"select 1;\"");
    LOG.info("Hive report, stdout: {}, stderr: {}", execResult.getStdout(), execResult.getStderr());
  }

  @Override
  protected boolean checkContainerStatus(int retryLimit) {
    // A failed check also runs `hdfs dfsadmin` and a Hive CLI for diagnostics, which compete with
    // the services still starting, so give them a moment before the first check.
    await()
        .atMost(150, TimeUnit.SECONDS)
        .pollDelay(FIRST_STATUS_CHECK_DELAY_SECONDS, TimeUnit.SECONDS)
        .pollInterval(150 / retryLimit, TimeUnit.SECONDS)
        .until(
            () -> {
              try {
                String[] commandAndArgs = new String[] {"bash", "/tmp/check-status.sh"};
                Container.ExecResult execResult = executeInContainer(commandAndArgs);
                if (execResult.getExitCode() != 0) {
                  String message =
                      format(
                          "Command [%s] exited with %s",
                          String.join(" ", commandAndArgs), execResult.getExitCode());
                  LOG.error("{}", message);
                  LOG.error("stderr: {}", execResult.getStderr());
                  LOG.error("stdout: {}", execResult.getStdout());

                  outputHiveStatus();
                } else {
                  LOG.info("Hive container startup success!");
                  return true;
                }
              } catch (RuntimeException e) {
                LOG.error(e.getMessage(), e);
              }
              return false;
            });

    final String showDatabaseSQL = "show databases";
    // Starting both the regular Hive cluster and the Kerberos-enabled Hive cluster at the same time
    // takes a long time.
    await()
        .atMost(120, TimeUnit.SECONDS)
        .pollDelay(0, TimeUnit.SECONDS)
        .pollInterval(120 / retryLimit, TimeUnit.SECONDS)
        .until(
            () -> {
              try {
                Container.ExecResult result = executeInContainer("hive", "-e", showDatabaseSQL);
                if (result.getStdout().contains("default")) {
                  return true;
                }
              } catch (Exception e) {
                LOG.error("Failed to execute sql: {}", showDatabaseSQL, e);
              }
              return false;
            });
    final String createTableSQL =
        "CREATE TABLE IF NOT EXISTS default.employee ( eid int, name String, "
            + "salary String, destination String) ";
    await()
        .atMost(120, TimeUnit.SECONDS)
        .pollDelay(0, TimeUnit.SECONDS)
        .pollInterval(120 / retryLimit, TimeUnit.SECONDS)
        .until(
            () -> {
              try {
                Container.ExecResult result = executeInContainer("hive", "-e", createTableSQL);
                if (result.getExitCode() == 0) {
                  return true;
                }

                LOG.warn(
                    "Failed to execute sql: {}, Std-out: {}, Std-error:{}",
                    createTableSQL,
                    result.getStdout(),
                    result.getStderr());
              } catch (Exception e) {
                LOG.error("Failed to execute sql: {}", createTableSQL, e);
              }
              return false;
            });

    waitForMetastorePort();
    return true;
  }

  /**
   * Returns whether a Hive container is started without HiveServer2. Ranger and SQL standard
   * authorization containers keep it, because their plugins live in HiveServer2.
   *
   * @param jvmEnv the environment of the test JVM
   * @param containerEnv the environment variables of the container
   * @return true if HiveServer2 is skipped
   */
  @VisibleForTesting
  static boolean skipsHiveServer2(Map<String, String> jvmEnv, Map<String, String> containerEnv) {
    return SharedContainers.skipHiveServer2(jvmEnv)
        && !containerEnv.containsKey(ENABLE_SQL_BASE_AUTHORIZATION)
        && containerEnv.keySet().stream().noneMatch(key -> key.contains("RANGER"));
  }

  // Whether the full status check already passed in this container. The marker is written after
  // the check, so a container whose check failed or was interrupted is checked again.
  private boolean statusChecked() {
    try {
      return executeInContainer("test", "-f", STATUS_CHECKED_MARKER).getExitCode() == 0;
    } catch (RuntimeException e) {
      LOG.warn("Can't check the status marker of {}, running the full check", hostName, e);
      return false;
    }
  }

  // A failed write only means that the next test task runs the full check again.
  private void markStatusChecked() {
    try {
      Container.ExecResult result = executeInContainer("touch", STATUS_CHECKED_MARKER);
      if (result.getExitCode() != 0) {
        LOG.warn(
            "Can't write the status marker of {}, exit code {}: {}",
            hostName,
            result.getExitCode(),
            result.getStderr());
      }
    } catch (RuntimeException e) {
      LOG.warn("Can't write the status marker of {}", hostName, e);
    }
  }

  private void waitForMetastorePort() {
    String containerIp = getContainerIpAddress();
    await()
        .atMost(10, TimeUnit.SECONDS)
        .until(
            () -> {
              try (Socket socket = new Socket()) {
                socket.connect(
                    new InetSocketAddress(containerIp, HiveContainer.HIVE_METASTORE_PORT), 3000);
                return true;
              } catch (Exception e) {
                LOG.warn(
                    "Can't connect to Hive Metastore:[{}:{}]",
                    containerIp,
                    HiveContainer.HIVE_METASTORE_PORT,
                    e);
              }
              return false;
            });
  }

  public static class Builder extends BaseContainer.Builder<Builder, HiveContainer> {
    private Builder() {
      this.image = DEFAULT_IMAGE;
      this.hostName = HOST_NAME;
      this.exposePorts =
          ImmutableSet.of(MYSQL_PORT, HDFS_DEFAULTFS_PORT, HIVE_METASTORE_PORT, HIVE_SERVICE_PORT);
    }

    private String generateImageName() {
      String hiveDockerImageName = image;
      if (kerberosEnabled) {
        hiveDockerImageName = KERBEROS_IMAGE;
      }
      return hiveDockerImageName;
    }

    @Override
    public HiveContainer build() {
      Set<Integer> ports = exposePorts;
      Map<String, String> env = envVars;
      if (skipsHiveServer2(System.getenv(), envVars)) {
        ports = Sets.difference(exposePorts, ImmutableSet.of(HIVE_SERVICE_PORT)).immutableCopy();
        env =
            ImmutableMap.<String, String>builder()
                .putAll(envVars)
                .put(SKIP_HIVESERVER2, "true")
                .build();
      }
      return new HiveContainer(
          generateImageName(), hostName, ports, extraHosts, filesToMount, env, network);
    }
  }
}
