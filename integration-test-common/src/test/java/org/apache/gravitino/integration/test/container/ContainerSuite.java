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

import static org.apache.gravitino.integration.test.container.RangerContainer.DOCKER_ENV_RANGER_SERVER_URL;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.command.RemoveNetworkCmd;
import com.github.dockerjava.api.model.Info;
import com.github.dockerjava.api.model.Network.Ipam.Config;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import org.apache.gravitino.integration.test.container.DatabaseContainer.Durability;
import org.apache.gravitino.integration.test.util.CloseableGroup;
import org.apache.gravitino.integration.test.util.CommandExecutor;
import org.apache.gravitino.integration.test.util.ITUtils;
import org.apache.gravitino.integration.test.util.ProcessData;
import org.apache.gravitino.integration.test.util.TestDatabaseName;
import org.apache.gravitino.integration.test.util.TestFailureRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.Network;

public class ContainerSuite implements Closeable {
  public static final Logger LOG = LoggerFactory.getLogger(ContainerSuite.class);
  private static volatile ContainerSuite instance = null;
  private static volatile boolean initialized = false;

  // The subnet must match the configuration in
  // `dev/docker/tools/mac-docker-connector.conf`
  public static final String CONTAINER_NETWORK_SUBNET = "10.20.30.0/28";
  private static final String CONTAINER_NETWORK_GATEWAY = "10.20.30.1";
  private static final String CONTAINER_NETWORK_IPRANGE = "10.20.30.0/28";
  private static final String NETWORK_NAME = "gravitino-ci-network";
  private static final int CLICKHOUSE_CLUSTER_SIZE = 3;
  private static final String CLICKHOUSE_CLUSTER_HOST_PREFIX = "gravitino-ci-clickhouse-cluster-";
  private static final String CLICKHOUSE_TEST_IMAGE_ENV = "GRAVITINO_CLICKHOUSE_TEST_IMAGE";
  // The settings of the Hive container shared between test tasks. Classes that ask for the default
  // Hive container get these settings when containers are shared, so in CI they run against an HMS
  // that also accepts incompatible column type changes, unlike a local run.
  private static final Map<String, String> SHARED_HIVE_ENV =
      ImmutableMap.of(
          HiveContainer.HIVE_RUNTIME_VERSION,
          HiveContainer.HIVE2,
          HiveContainer.ENABLE_SERDE_SCHEMA_TESTS,
          "true");

  private static Network network = null;
  private static volatile HiveContainer hiveContainer;

  // Enable the Ranger plugin in the Hive container
  private static volatile HiveContainer hiveRangerContainer;
  private static volatile TrinoContainer trinoContainer;
  private static volatile TrinoITContainers trinoITContainers;
  private static volatile RangerContainer rangerContainer;
  private static volatile KafkaContainer kafkaContainer;
  private static volatile DorisContainer dorisContainer;
  private static volatile HiveContainer kerberosHiveContainer;
  // Whether kerberosHiveContainer is kept running for the next test task instead of closed.
  private static volatile boolean kerberosHiveContainerShared;
  private static volatile HiveContainer sqlBaseHiveContainer;
  private static volatile StarRocksContainer starRocksContainer;
  private static volatile MySQLContainer mySQLContainer;
  private static volatile MySQLContainer mySQLVersion5Container;
  private static volatile Map<PGImageName, PostgreSQLContainer> pgContainerMap =
      new EnumMap<>(PGImageName.class);
  private static volatile Map<DorisImageName, DorisContainer> dorisContainerMap =
      new EnumMap<>(DorisImageName.class);
  private static volatile OceanBaseContainer oceanBaseContainer;
  private static volatile ClickHouseContainer clickHouseContainer;
  private static volatile ClickHouseContainer clickHouseClusterContainer;
  private static volatile List<ClickHouseContainer> clickHouseClusterContainers = List.of();
  private static volatile ZooKeeperContainer zooKeeperContainer;

  private static volatile GravitinoLocalStackContainer gravitinoLocalStackContainer;

  private static volatile RustFSContainer rustFSContainer;

  /**
   * We can share the same Hive container as Hive container with S3 contains the following
   * differences: 1. Configuration of S3 and corresponding environment variables 2. The Hive
   * container with S3 is Hive3 container and the Hive container is Hive2 container. There is
   * something wrong with the hive2 container to access the S3.
   */
  private static volatile HiveContainer hiveContainerWithS3;

  // The environment variables the running `hiveContainer` was started with.
  private static volatile Map<String, String> hiveContainerEnv = ImmutableMap.of();
  // Whether hiveContainer is kept running for the next test task instead of closed.
  private static volatile boolean hiveContainerShared;

  // The environment variables the running `hiveContainerWithS3` was started with.
  private static volatile Map<String, String> hiveContainerWithS3Env = ImmutableMap.of();

  // The environment variables the running `kerberosHiveContainer` was started with.
  private static volatile Map<String, String> kerberosHiveContainerEnv = ImmutableMap.of();

  protected static final CloseableGroup closer = CloseableGroup.create();

  private static void initIfNecessary() {
    if (!initialized) {
      synchronized (ContainerSuite.class) {
        if (!initialized) {
          try {
            // Check if docker is available and you should never close the global DockerClient!
            DockerClient dockerClient = DockerClientFactory.instance().client();
            Info info = dockerClient.infoCmd().exec();
            LOG.info("Docker info: {}", info);

            if ("true".equalsIgnoreCase(System.getenv("NEED_CREATE_DOCKER_NETWORK"))) {
              network = createDockerNetwork();
            }
            initialized = true;
          } catch (Exception e) {
            throw new RuntimeException("Failed to initialize ContainerSuite", e);
          }
        }
      }
    }
  }

  public static ContainerSuite getInstance() {
    if (instance == null) {
      synchronized (ContainerSuite.class) {
        if (instance == null) {
          instance = new ContainerSuite();
        }
      }
    }
    return instance;
  }

  public Network getNetwork() {
    return network;
  }

  /**
   * Starts the shared Hive container, or reuses the running one when it is still running with the
   * same settings. Omitted settings count as their defaults, for example Hive 2 when no Hive
   * version is given. A running container with other settings, for example another Hive version, is
   * stopped and replaced, so test classes do not have to close the whole suite to switch versions.
   *
   * @param env the environment variables the Hive container needs
   */
  public void startHiveContainer(Map<String, String> env) {
    // Sharing depends on the network, so create it first.
    initIfNecessary();
    boolean shared =
        usesSharedHiveContainer(SharedContainers.enabled(System.getenv(), network), env);
    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
    builder.putAll(shared ? SHARED_HIVE_ENV : env);
    builder.put("HADOOP_USER_NAME", "anonymous");
    Map<String, String> envVars = builder.build();

    ITUtils.cleanDisk();
    synchronized (ContainerSuite.class) {
      if (hiveContainer != null
          && !canReuseHiveContainer(
              hiveContainer.getContainer().isRunning(), hiveContainerEnv, envVars)) {
        LOG.info(
            "Replacing the Hive container started with {} by one with {}",
            hiveContainerEnv,
            envVars);
        stopHiveContainer();
      }

      if (hiveContainer == null) {
        initIfNecessary();
        // The Hive container with S3 uses the same host name.
        stopHiveContainerWithS3();
        HiveContainer.Builder hiveBuilder =
            HiveContainer.builder()
                .withHostName("gravitino-ci-hive")
                .withEnvVars(envVars)
                .withNetwork(network);
        HiveContainer container =
            startMaybeShared(hiveBuilder.build(), shared, SharedContainers.HIVE_SLOT);
        hiveContainer = container;
        hiveContainerEnv = envVars;
        hiveContainerShared = shared;
      }
    }
  }

  /**
   * Starts the Hive container with S3 support, or reuses the running one if it is still running
   * with the same settings, omitted settings counting as their defaults. Otherwise the running
   * container is replaced, so a test class never inherits another class's storage settings.
   *
   * @param env the environment variables the Hive container needs
   */
  public void startHiveContainerWithS3(Map<String, String> env) {
    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
    builder.putAll(env);
    builder.put("HADOOP_USER_NAME", "anonymous");
    Map<String, String> envVars = builder.build();

    ITUtils.cleanDisk();
    synchronized (ContainerSuite.class) {
      if (hiveContainerWithS3 != null
          && !canReuseHiveContainer(
              hiveContainerWithS3.getContainer().isRunning(), hiveContainerWithS3Env, envVars)) {
        LOG.info("Replacing the Hive container with S3 for a class with other settings");
        stopHiveContainerWithS3();
      }

      if (hiveContainerWithS3 == null) {
        initIfNecessary();
        // The plain Hive container uses the same host name.
        stopHiveContainer();
        HiveContainer.Builder hiveBuilder =
            HiveContainer.builder()
                .withHostName("gravitino-ci-hive")
                .withEnvVars(envVars)
                .withNetwork(network);
        HiveContainer container = closer.register(hiveBuilder.build());
        container.start();
        hiveContainerWithS3 = container;
        hiveContainerWithS3Env = envVars;
      }
    }
  }

  public void startHiveContainer() {
    startHiveContainer(ImmutableMap.of());
  }

  /**
   * To start and enable Ranger plugin in Hive container, <br>
   * you can specify environment variables: <br>
   * 1. HIVE_RUNTIME_VERSION: Hive version, currently only support `hive3`, We can support `hive2`
   * in the future <br>
   * 2. DOCKER_ENV_RANGER_SERVER_URL: Ranger server URL <br>
   * 3. DOCKER_ENV_RANGER_HIVE_REPOSITORY_NAME: Ranger Hive repository name <br>
   * 4. DOCKER_ENV_RANGER_HDFS_REPOSITORY_NAME: Ranger HDFS repository name <br>
   */
  public void startHiveRangerContainer(Map<String, String> envVars) {
    // If you want to enable Hive Ranger plugin, you need both set the `RANGER_SERVER_URL` and
    // `RANGER_HIVE_REPOSITORY_NAME` environment variables.
    // If you want to enable HDFS Ranger plugin, you need both set the `RANGER_SERVER_URL` and
    // `RANGER_HDFS_REPOSITORY_NAME` environment variables.
    if (envVars == null
        || (!Objects.equals(envVars.get(HiveContainer.HIVE_RUNTIME_VERSION), HiveContainer.HIVE3))
        || (!envVars.containsKey(DOCKER_ENV_RANGER_SERVER_URL)
            || (!envVars.containsKey(RangerContainer.DOCKER_ENV_RANGER_HIVE_REPOSITORY_NAME)
                && !envVars.containsKey(RangerContainer.DOCKER_ENV_RANGER_HDFS_REPOSITORY_NAME)))) {
      throw new IllegalArgumentException("Error environment variables for Hive Ranger container");
    }

    ITUtils.cleanDisk();
    if (hiveRangerContainer == null) {
      synchronized (ContainerSuite.class) {
        if (hiveRangerContainer == null) {
          // Start Hive container
          HiveContainer.Builder hiveBuilder =
              HiveContainer.builder()
                  .withHostName("gravitino-ci-hive-ranger")
                  .withEnvVars(envVars)
                  .withNetwork(network);
          HiveContainer container = closer.register(hiveBuilder.build());
          container.start();
          hiveRangerContainer = container;
        }
      }
    }
  }

  /**
   * Starts the Kerberos Hive container, or reuses the running one when it is still running with the
   * same settings, omitted settings counting as their defaults. A running container with other
   * settings, for example another Hive version, is stopped and replaced, so test classes do not
   * have to close the whole suite to switch versions.
   *
   * @param envVars the environment variables the Kerberos Hive container needs
   */
  public void startKerberosHiveContainer(Map<String, String> envVars) {
    Map<String, String> env = ImmutableMap.copyOf(envVars);
    ITUtils.cleanDisk();
    synchronized (ContainerSuite.class) {
      if (kerberosHiveContainer != null
          && !canReuseHiveContainer(
              kerberosHiveContainer.getContainer().isRunning(), kerberosHiveContainerEnv, env)) {
        LOG.info(
            "Replacing the Kerberos Hive container started with {} by one with {}",
            kerberosHiveContainerEnv,
            env);
        stopKerberosHiveContainer();
      }

      if (kerberosHiveContainer == null) {
        initIfNecessary();
        HiveContainer.Builder hiveBuilder =
            HiveContainer.builder()
                .withHostName("gravitino-ci-kerberos-hive")
                .withKerberosEnabled(true)
                .withEnvVars(env)
                .withNetwork(network);
        // Only the default settings are shared: every module that shares the container must ask
        // for the same one.
        boolean shared = env.isEmpty() && SharedContainers.enabled(System.getenv(), network);
        HiveContainer container =
            startMaybeShared(hiveBuilder.build(), shared, SharedContainers.KERBEROS_HIVE_SLOT);
        kerberosHiveContainer = container;
        kerberosHiveContainerEnv = env;
        kerberosHiveContainerShared = shared;
      }
    }
  }

  public void startKerberosHiveContainer() {
    startKerberosHiveContainer(ImmutableMap.of());
  }

  public void startSQLBaseAuthHiveContainer(Map<String, String> envVars) {
    // If you want to enable SQL based authorization, you need both set the
    // `ENABLE_SQL_BASE_AUTHORIZATION` environment.
    if (envVars == null
        || (!Objects.equals(envVars.get(HiveContainer.HIVE_RUNTIME_VERSION), HiveContainer.HIVE3))
        || (!envVars.containsKey(HiveContainer.ENABLE_SQL_BASE_AUTHORIZATION))) {
      throw new IllegalArgumentException(
          "Error environment variables for Hive SQL base authorization container");
    }

    if (sqlBaseHiveContainer == null) {
      synchronized (ContainerSuite.class) {
        if (sqlBaseHiveContainer == null) {
          initIfNecessary();
          // Start Hive container
          HiveContainer.Builder hiveBuilder =
              HiveContainer.builder()
                  .withHostName("gravitino-ci-hive")
                  .withNetwork(network)
                  .withEnvVars(envVars);
          HiveContainer container = closer.register(hiveBuilder.build());
          container.start();
          sqlBaseHiveContainer = container;
        }
      }
    }
  }

  /**
   * Files copied into the Gravitino plugin directory of the Trino container: the connector lib
   * directory, plus every jar in the directory named by {@code
   * GRAVITINO_TRINO_CONNECTOR_EXTRA_LIBS}, which lets a build add plugin jars that are not part of
   * the connector itself.
   */
  private static Map<String, String> trinoPluginFilesToMount(String trinoConnectorLibDir) {
    ImmutableMap.Builder<String, String> files = ImmutableMap.builder();
    files.put(TrinoContainer.TRINO_CONTAINER_PLUGIN_GRAVITINO_DIR, trinoConnectorLibDir);
    String extraLibDir = System.getenv("GRAVITINO_TRINO_CONNECTOR_EXTRA_LIBS");
    if (extraLibDir != null && !extraLibDir.isEmpty()) {
      File[] jars = new File(extraLibDir).listFiles((dir, name) -> name.endsWith(".jar"));
      for (File jar : jars == null ? new File[0] : jars) {
        files.put(
            TrinoContainer.TRINO_CONTAINER_PLUGIN_GRAVITINO_DIR + "/" + jar.getName(),
            jar.getAbsolutePath());
      }
    }
    return files.build();
  }

  public void startTrinoContainer(
      String trinoConfDir,
      String trinoConnectorLibDir,
      int gravitinoServerPort,
      String metalakeName) {
    ITUtils.cleanDisk();
    if (trinoContainer == null) {
      synchronized (ContainerSuite.class) {
        if (trinoContainer == null) {
          initIfNecessary();
          // Start Trino container
          String hiveContainerIp = hiveContainer.getContainerIpAddress();
          TrinoContainer.Builder trinoBuilder =
              TrinoContainer.builder()
                  .withEnvVars(
                      ImmutableMap.<String, String>builder()
                          .put("HADOOP_USER_NAME", "anonymous")
                          .put("GRAVITINO_HOST_IP", "host.docker.internal")
                          .put("GRAVITINO_HOST_PORT", String.valueOf(gravitinoServerPort))
                          .put("GRAVITINO_METALAKE_NAME", metalakeName)
                          .build())
                  .withNetwork(getNetwork())
                  .withExtraHosts(
                      ImmutableMap.<String, String>builder()
                          .put("host.docker.internal", "host-gateway")
                          .put(HiveContainer.HOST_NAME, hiveContainerIp)
                          .build())
                  .withFilesToMount(trinoPluginFilesToMount(trinoConnectorLibDir))
                  .withExposePorts(ImmutableSet.of(TrinoContainer.TRINO_PORT))
                  .withTrinoConfDir(trinoConfDir)
                  .withMetalakeName(metalakeName)
                  .withHiveContainerIP(hiveContainerIp);

          TrinoContainer container = closer.register(trinoBuilder.build());
          container.start();
          trinoContainer = container;
        }
      }
    }
  }

  public void startDorisContainer() {
    startDorisContainer(DorisImageName.VERSION_1_2);
  }

  public void startDorisContainer(DorisImageName imageName) {
    ITUtils.cleanDisk();
    if (!dorisContainerMap.containsKey(imageName)) {
      synchronized (ContainerSuite.class) {
        if (!dorisContainerMap.containsKey(imageName)) {
          initIfNecessary();
          DorisContainer.Builder dorisBuilder =
              DorisContainer.builder()
                  .withHostName(
                      "gravitino-ci-doris-" + imageName.name().toLowerCase().replace("_", ""))
                  .withImage(imageName.toString())
                  .withNetwork(network);
          DorisContainer container = closer.register(dorisBuilder.build());
          container.start();
          dorisContainerMap.put(imageName, container);
          // Keep backward-compatible reference for getDorisContainer()
          if (imageName == DorisImageName.VERSION_1_2) {
            dorisContainer = container;
          }
        }
      }
    }
  }

  public void startMySQLContainer(TestDatabaseName testDatabaseName) {
    if (mySQLContainer == null) {
      synchronized (ContainerSuite.class) {
        if (mySQLContainer == null) {
          ITUtils.cleanDisk();
          initIfNecessary();
          // Start MySQL container
          MySQLContainer.Builder mysqlBuilder =
              MySQLContainer.builder()
                  .withHostName("gravitino-ci-mysql")
                  .withDurability(Durability.fromSystemProperty())
                  .withExposePorts(ImmutableSet.of(MySQLContainer.MYSQL_PORT))
                  .withNetwork(network);

          MySQLContainer container = closer.register(mysqlBuilder.build());
          container.start();
          mySQLContainer = container;
        }
      }
    }
    synchronized (MySQLContainer.class) {
      mySQLContainer.createDatabase(testDatabaseName);
    }
  }

  public void startMySQLVersion5Container(TestDatabaseName testDatabaseName) {
    ITUtils.cleanDisk();
    if (mySQLVersion5Container == null) {
      synchronized (ContainerSuite.class) {
        if (mySQLVersion5Container == null) {
          initIfNecessary();
          // Start MySQL container
          MySQLContainer.Builder mysqlBuilder =
              MySQLContainer.builder()
                  .withImage("mysql:5.7")
                  .withHostName("gravitino-ci-mysql-v5")
                  .withDurability(Durability.fromSystemProperty())
                  .withExposePorts(ImmutableSet.of(MySQLContainer.MYSQL_PORT))
                  .withNetwork(network);

          MySQLContainer container = closer.register(mysqlBuilder.build());
          container.start();
          mySQLVersion5Container = container;
        }
      }
    }
    synchronized (MySQLContainer.class) {
      mySQLVersion5Container.createDatabase(testDatabaseName);
    }
  }

  public void startPostgreSQLContainer(TestDatabaseName testDatabaseName, PGImageName pgImageName) {
    if (!pgContainerMap.containsKey(pgImageName)) {
      synchronized (ContainerSuite.class) {
        if (!pgContainerMap.containsKey(pgImageName)) {
          ITUtils.cleanDisk();
          initIfNecessary();
          // Start PostgreSQL container
          PostgreSQLContainer.Builder pgBuilder =
              PostgreSQLContainer.builder()
                  .withImage(pgImageName.toString())
                  .withHostName(PostgreSQLContainer.HOST_NAME)
                  .withDurability(Durability.fromSystemProperty())
                  .withExposePorts(ImmutableSet.of(PostgreSQLContainer.PG_PORT))
                  .withNetwork(network);

          PostgreSQLContainer container = closer.register(pgBuilder.build());
          container.start();
          pgContainerMap.put(pgImageName, container);
        }
      }
    }
    synchronized (PostgreSQLContainer.class) {
      pgContainerMap.get(pgImageName).createDatabase(testDatabaseName);
    }
  }

  public void startPostgreSQLContainer(TestDatabaseName testDatabaseName) {
    // Apply default image
    startPostgreSQLContainer(testDatabaseName, PGImageName.VERSION_13);
  }

  public void startOceanBaseContainer() {
    ITUtils.cleanDisk();
    // create dir /tmp/obdata by CommandExecutor
    Object o =
        CommandExecutor.executeCommandLocalHost(
            "mkdir -p /tmp/obdata", false, ProcessData.TypesOfData.STREAMS_MERGED);
    LOG.info("Command mkdir -p /tmp/obdata output:\n{}", o);

    if (oceanBaseContainer == null) {
      synchronized (ContainerSuite.class) {
        if (oceanBaseContainer == null) {
          // Start OceanBase container
          OceanBaseContainer.Builder oceanBaseBuilder =
              OceanBaseContainer.builder()
                  .withHostName("gravitino-ci-oceanbase")
                  .withEnvVars(
                      ImmutableMap.of(
                          "MODE",
                          "MINI",
                          "OB_SYS_PASSWORD",
                          OceanBaseContainer.PASSWORD,
                          "OB_TENANT_PASSWORD",
                          OceanBaseContainer.PASSWORD,
                          "OB_DATAFILE_SIZE",
                          "1G",
                          "OB_LOG_DISK_SIZE",
                          "8G",
                          "OB_MEMORY_LIMIT",
                          "6G"))
                  .withNetwork(network)
                  .withFilesToMount(
                      ImmutableMap.<String, String>builder().put("/tmp/obdata", "/root/ob").build())
                  .withExposePorts(ImmutableSet.of(OceanBaseContainer.OCEANBASE_PORT));
          OceanBaseContainer container = closer.register(oceanBaseBuilder.build());
          container.start();
          oceanBaseContainer = container;
        }
      }
    }
  }

  public void startKafkaContainer() {
    ITUtils.cleanDisk();
    if (kafkaContainer == null) {
      synchronized (ContainerSuite.class) {
        if (kafkaContainer == null) {
          initIfNecessary();
          KafkaContainer.Builder builder = KafkaContainer.builder().withNetwork(network);
          KafkaContainer container = closer.register(builder.build());
          try {
            container.start();
          } catch (Exception e) {
            LOG.error("Failed to start Kafka container", e);
            throw new RuntimeException("Failed to start Kafka container", e);
          }
          kafkaContainer = container;
        }
      }
    }
  }

  public void startLocalStackContainer() {
    ITUtils.cleanDisk();
    if (gravitinoLocalStackContainer == null) {
      synchronized (ContainerSuite.class) {
        if (gravitinoLocalStackContainer == null) {
          GravitinoLocalStackContainer.Builder builder =
              GravitinoLocalStackContainer.builder().withNetwork(network);
          GravitinoLocalStackContainer container = closer.register(builder.build());
          try {
            container.start();
          } catch (Exception e) {
            LOG.error("Failed to start LocalStack container", e);
            throw new RuntimeException("Failed to start LocalStack container", e);
          }
          gravitinoLocalStackContainer = container;
        }
      }
    }
  }

  public void startStarRocksContainer() {
    ITUtils.cleanDisk();
    if (starRocksContainer == null) {
      synchronized (ContainerSuite.class) {
        if (starRocksContainer == null) {
          initIfNecessary();
          // Start StarRocks container
          StarRocksContainer.Builder starRocksBuilder =
              StarRocksContainer.builder().withNetwork(network);
          StarRocksContainer container = closer.register(starRocksBuilder.build());
          try {
            container.start();
          } catch (Exception e) {
            LOG.error("Failed to start StarRocks container", e);
            throw new RuntimeException("Failed to start StarRocks container", e);
          }
          starRocksContainer = container;
        }
      }
    }
  }

  public void startClickHouseContainer(TestDatabaseName testDatabaseName) {
    ITUtils.cleanDisk();
    if (clickHouseContainer == null) {
      synchronized (ContainerSuite.class) {
        if (clickHouseContainer == null) {
          initIfNecessary();
          // Start ClickHouse container
          ClickHouseContainer.Builder clickHouseBuilder =
              ClickHouseContainer.builder()
                  .withImage(resolveClickHouseImage())
                  .withFilesToMount(resolveClickHouseTestFiles())
                  .withHostName("gravitino-ci-clickhouse")
                  .withEnvVars(
                      ImmutableMap.<String, String>builder()
                          .put("CLICKHOUSE_PASSWORD", ClickHouseContainer.PASSWORD)
                          .build())
                  .withExposePorts(ImmutableSet.of(ClickHouseContainer.CLICKHOUSE_PORT))
                  .withNetwork(network);

          ClickHouseContainer container = closer.register(clickHouseBuilder.build());
          container.start();
          clickHouseContainer = container;
        }
      }
    }
    synchronized (ClickHouseContainer.class) {
      clickHouseContainer.createDatabase(testDatabaseName);
    }
  }

  public void startClickHouseClusterContainer(
      TestDatabaseName testDatabaseName, String remoteServersTemplatePath) {
    if (clickHouseClusterContainers.isEmpty()) {
      synchronized (ContainerSuite.class) {
        if (clickHouseClusterContainers.isEmpty()) {
          initIfNecessary();
          startZooKeeperContainer();
          String zkHost = zooKeeperContainer.getContainerIpAddress();
          String resolvedConfigPath = prepareRemoteServersConfig(remoteServersTemplatePath, zkHost);
          List<ClickHouseContainer> containers = new ArrayList<>(CLICKHOUSE_CLUSTER_SIZE);
          for (int node = 1; node <= CLICKHOUSE_CLUSTER_SIZE; node++) {
            ClickHouseContainer.Builder clickHouseBuilder =
                ClickHouseContainer.builder()
                    .withImage(resolveClickHouseImage())
                    .withFilesToMount(resolveClickHouseTestFiles())
                    .withHostName(CLICKHOUSE_CLUSTER_HOST_PREFIX + node)
                    .withEnvVars(
                        ImmutableMap.<String, String>builder()
                            .put("CLICKHOUSE_PASSWORD", ClickHouseContainer.PASSWORD)
                            .build())
                    .withRemoteServersConfig(resolvedConfigPath)
                    .withExposePorts(
                        ImmutableSet.of(
                            ClickHouseContainer.CLICKHOUSE_PORT,
                            ClickHouseContainer.CLICKHOUSE_NATIVE_PORT))
                    .withNetwork(network);

            ClickHouseContainer container = closer.register(clickHouseBuilder.build());
            container.start();
            containers.add(container);
          }
          clickHouseClusterContainers = List.copyOf(containers);
          clickHouseClusterContainer = clickHouseClusterContainers.get(0);
        }
      }
    }
    synchronized (ClickHouseContainer.class) {
      clickHouseClusterContainer.createDatabaseOnCluster(
          testDatabaseName, ClickHouseContainer.DEFAULT_CLUSTER_NAME);
    }
  }

  private String prepareRemoteServersConfig(String templatePath, String zkHost) {
    try {
      String content =
          new String(Files.readAllBytes(Paths.get(templatePath)), StandardCharsets.UTF_8);
      String replaced =
          content
              .replace("${ZOOKEEPER_HOST}", zkHost)
              .replace("${ZOOKEEPER_PORT}", String.valueOf(ZooKeeperContainer.ZK_PORT));
      java.nio.file.Path tempFile = Files.createTempFile("remote_servers", ".xml").toAbsolutePath();
      Files.writeString(tempFile, replaced);
      // Change the access mode of temFile to 644 to avoid permission issues when ClickHouse
      // container read the file.
      if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
        Files.setPosixFilePermissions(
            tempFile,
            Set.of(
                PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.GROUP_READ,
                PosixFilePermission.OTHERS_READ));
      }
      return tempFile.toString();
    } catch (IOException e) {
      throw new RuntimeException("Failed to prepare remote_servers.xml", e);
    }
  }

  public void startZooKeeperContainer() {
    if (zooKeeperContainer == null) {
      synchronized (ContainerSuite.class) {
        if (zooKeeperContainer == null) {
          initIfNecessary();
          ZooKeeperContainer.Builder zkBuilder =
              ZooKeeperContainer.builder()
                  .withHostName(ZooKeeperContainer.HOST_NAME)
                  .withExposePorts(ImmutableSet.of(ZooKeeperContainer.ZK_PORT))
                  .withNetwork(network);
          ZooKeeperContainer container = closer.register(zkBuilder.build());
          container.start();
          zooKeeperContainer = container;
        }
      }
    }
  }

  public ClickHouseContainer getClickHouseContainer() {
    return clickHouseContainer;
  }

  public ClickHouseContainer getClickHouseClusterContainer() {
    return clickHouseClusterContainer;
  }

  /**
   * Returns every ClickHouse node in the repository-managed cluster fixture.
   *
   * @return an immutable list whose first element is also returned by {@link
   *     #getClickHouseClusterContainer()}
   */
  public List<ClickHouseContainer> getClickHouseClusterContainers() {
    return clickHouseClusterContainers;
  }

  public ZooKeeperContainer getZooKeeperContainer() {
    return zooKeeperContainer;
  }

  public GravitinoLocalStackContainer getLocalStackContainer() {
    return gravitinoLocalStackContainer;
  }

  /** Starts the shared RustFS object store for S3 credential-vending tests. */
  public void startRustFSContainer() {
    ITUtils.cleanDisk();
    if (rustFSContainer == null) {
      synchronized (ContainerSuite.class) {
        if (rustFSContainer == null) {
          RustFSContainer.Builder builder = RustFSContainer.builder().withNetwork(network);
          RustFSContainer container = closer.register(builder.build());
          try {
            container.start();
          } catch (Exception e) {
            LOG.error("Failed to start RustFS container", e);
            throw new RuntimeException("Failed to start RustFS container", e);
          }
          rustFSContainer = container;
        }
      }
    }
  }

  /**
   * Returns the shared RustFS fixture after {@link #startRustFSContainer()}.
   *
   * @return the RustFS fixture
   */
  public RustFSContainer getRustFSContainer() {
    return rustFSContainer;
  }

  public HiveContainer getHiveContainerWithS3() {
    return hiveContainerWithS3;
  }

  public KafkaContainer getKafkaContainer() {
    return kafkaContainer;
  }

  public TrinoContainer getTrinoContainer() {
    return trinoContainer;
  }

  public static TrinoITContainers getTrinoITContainers() {
    if (trinoITContainers == null) {
      trinoITContainers = new TrinoITContainers();
      closer.register(trinoITContainers);
    }
    return trinoITContainers;
  }

  public HiveContainer getHiveContainer() {
    return hiveContainer;
  }

  public HiveContainer getHiveRangerContainer() {
    return hiveRangerContainer;
  }

  public void startRangerContainer() {
    if (rangerContainer == null) {
      synchronized (ContainerSuite.class) {
        if (rangerContainer == null) {
          initIfNecessary();
          // Start Ranger container
          RangerContainer.Builder rangerBuilder = RangerContainer.builder().withNetwork(network);
          RangerContainer container = closer.register(rangerBuilder.build());
          try {
            container.start();
          } catch (Exception e) {
            LOG.error("Failed to start Ranger container", e);
            throw new RuntimeException("Failed to start Ranger container", e);
          }
          rangerContainer = container;
        }
      }
    }
  }

  public RangerContainer getRangerContainer() {
    return rangerContainer;
  }

  public HiveContainer getKerberosHiveContainer() {
    return kerberosHiveContainer;
  }

  public HiveContainer getSQLBaseAuthHiveContainer() {
    return sqlBaseHiveContainer;
  }

  public DorisContainer getDorisContainer() {
    return dorisContainer;
  }

  public DorisContainer getDorisContainer(DorisImageName imageName) {
    return dorisContainerMap.get(imageName);
  }

  public MySQLContainer getMySQLContainer() {
    return mySQLContainer;
  }

  public MySQLContainer getMySQLVersion5Container() {
    return mySQLVersion5Container;
  }

  public StarRocksContainer getStarRocksContainer() {
    return starRocksContainer;
  }

  public PostgreSQLContainer getPostgreSQLContainer() throws NoSuchElementException {
    return getPostgreSQLContainer(PGImageName.VERSION_13);
  }

  public PostgreSQLContainer getPostgreSQLContainer(PGImageName pgImageName)
      throws NoSuchElementException {
    if (!pgContainerMap.containsKey(pgImageName)) {
      throw new NoSuchElementException(
          String.format(
              "PostgreSQL container %s not found, please create it by calling startPostgreSQLContainer() first",
              pgImageName));
    }
    return pgContainerMap.get(pgImageName);
  }

  public OceanBaseContainer getOceanBaseContainer() {
    return oceanBaseContainer;
  }

  // Let containers assign addresses in a fixed subnet to avoid
  // `mac-docker-connector` needing to
  // refresh the configuration
  private static Network createDockerNetwork() {
    DockerClient dockerClient = DockerClientFactory.instance().client();

    // Remove the `gravitino-ci-network` if it exists
    boolean networkExists =
        dockerClient.listNetworksCmd().withNameFilter(NETWORK_NAME).exec().stream()
            .anyMatch(network -> network.getName().equals(NETWORK_NAME));
    if (networkExists) {
      RemoveNetworkCmd removeNetworkCmd = dockerClient.removeNetworkCmd(NETWORK_NAME);
      removeNetworkCmd.exec();
    }

    // Check if the subnet of the network conflicts with `gravitino-ci-network`
    List<com.github.dockerjava.api.model.Network> networks = dockerClient.listNetworksCmd().exec();

    for (com.github.dockerjava.api.model.Network network : networks) {
      List<Config> ipamConfigs = network.getIpam().getConfig();
      if (ipamConfigs == null) {
        continue;
      }
      for (Config ipamConfig : ipamConfigs) {
        try {
          if (ipRangesOverlap(ipamConfig.getSubnet(), CONTAINER_NETWORK_SUBNET)) {
            LOG.error(
                "The Docker of the network {} subnet {} conflicts with the `gravitino-ci-network` {}, "
                    + "You can either remove {} network from Docker, or modify the `ContainerSuite.CONTAINER_NETWORK_SUBNET` variable",
                network.getName(),
                ipamConfig.getSubnet(),
                CONTAINER_NETWORK_SUBNET,
                network.getName());
            throw new RuntimeException(
                "The Docker of the network "
                    + network.getName()
                    + " subnet "
                    + ipamConfig.getSubnet()
                    + " conflicts with the `gravitino-ci-network` "
                    + CONTAINER_NETWORK_SUBNET);
          }
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
    }

    Config ipamConfig = new Config();
    ipamConfig
        .withSubnet(CONTAINER_NETWORK_SUBNET)
        .withGateway(CONTAINER_NETWORK_GATEWAY)
        .withIpRange(CONTAINER_NETWORK_IPRANGE)
        .setNetworkID("gravitino-ci-network");

    return closer.register(
        Network.builder()
            .createNetworkCmdModifier(
                cmd ->
                    cmd.withIpam(
                        new com.github.dockerjava.api.model.Network.Ipam().withConfig(ipamConfig)))
            .build());
  }

  public static boolean ipRangesOverlap(String cidr1, String cidr2) throws Exception {
    long[] net1 = cidrToRange(cidr1);
    long[] net2 = cidrToRange(cidr2);

    long startIp1 = net1[0];
    long endIp1 = net1[1];
    long startIp2 = net2[0];
    long endIp2 = net2[1];

    LOG.info("Subnet1: {} allocate IP ranger [{} ~ {}]", cidr1, long2Ip(startIp1), long2Ip(endIp1));
    LOG.info("Subnet2: {} allocate IP ranger [{} ~ {}]", cidr2, long2Ip(startIp2), long2Ip(endIp2));

    if (startIp1 > endIp2 || endIp1 < startIp2) {
      return false;
    } else {
      return true;
    }
  }

  public static String long2Ip(final long ip) {
    final StringBuilder result = new StringBuilder(15);
    result.append(ip >> 24 & 0xff).append(".");
    result.append(ip >> 16 & 0xff).append(".");
    result.append(ip >> 8 & 0xff).append(".");
    result.append(ip & 0xff);

    return result.toString();
  }

  // Classless Inter-Domain Routing (CIDR)
  // https://en.wikipedia.org/wiki/Classless_Inter-Domain_Routing
  private static long[] cidrToRange(String cidr) throws Exception {
    String[] parts = cidr.split("/");
    InetAddress inetAddress = InetAddress.getByName(parts[0]);
    int prefixLength = Integer.parseInt(parts[1]);

    ByteBuffer buffer = ByteBuffer.wrap(inetAddress.getAddress());
    long ip =
        (inetAddress.getAddress().length == 4) ? buffer.getInt() & 0xFFFFFFFFL : buffer.getLong();
    long mask = -(1L << (32 - prefixLength));

    long startIp = ip & mask;

    long endIp;
    if (inetAddress.getAddress().length == 4) {
      // IPv4
      endIp = startIp + ((1L << (32 - prefixLength)) - 1);
    } else {
      // IPv6
      endIp = startIp + ((1L << (128 - prefixLength)) - 1);
    }

    return new long[] {startIp, endIp};
  }

  /**
   * Returns whether a Hive container can be reused: it must still be running, a container that has
   * exited is replaced even if its settings match, and have the same settings.
   *
   * @param running whether the container is running
   * @param runningEnv the environment variables the container was started with
   * @param requestedEnv the environment variables a test class asks for
   * @return true if the container can be reused
   */
  @VisibleForTesting
  static boolean canReuseHiveContainer(
      boolean running, Map<String, String> runningEnv, Map<String, String> requestedEnv) {
    return running && hasSameHiveSettings(runningEnv, requestedEnv);
  }

  /**
   * Returns whether a Hive container started with {@code runningEnv} behaves like one started with
   * {@code requestedEnv}. The environments are compared with the image defaults filled in, so an
   * omitted Hive version or SerDe setting matches its default and not whatever is running.
   *
   * @param runningEnv the environment variables the running container was started with
   * @param requestedEnv the environment variables a test class asks for
   * @return true if the running container can be reused
   */
  @VisibleForTesting
  static boolean hasSameHiveSettings(
      Map<String, String> runningEnv, Map<String, String> requestedEnv) {
    return effectiveHiveEnv(runningEnv).equals(effectiveHiveEnv(requestedEnv));
  }

  private static Map<String, String> effectiveHiveEnv(Map<String, String> env) {
    Map<String, String> effective = new HashMap<>(env);
    // The image runs Hive 3 only for "hive3" and Hive 2 otherwise.
    effective.put(
        HiveContainer.HIVE_RUNTIME_VERSION,
        HiveContainer.HIVE3.equals(env.get(HiveContainer.HIVE_RUNTIME_VERSION))
            ? HiveContainer.HIVE3
            : HiveContainer.HIVE2);
    // HiveContainer enables the SerDe overrides only for "true".
    effective.put(
        HiveContainer.ENABLE_SERDE_SCHEMA_TESTS,
        String.valueOf("true".equals(env.get(HiveContainer.ENABLE_SERDE_SCHEMA_TESTS))));
    return effective;
  }

  /**
   * Returns whether a Hive container request gets the Hive container shared between test tasks. A
   * class that asks for the defaults gets it, also when it names the default Hive version
   * explicitly, and so does a class that asks for its settings: both are started with {@link
   * #SHARED_HIVE_ENV} in the same order, so Testcontainers finds the shared container.
   *
   * @param sharing whether containers are shared between test tasks
   * @param env the settings the class asks for
   * @return true if the class gets the shared Hive container
   */
  @VisibleForTesting
  static boolean usesSharedHiveContainer(boolean sharing, Map<String, String> env) {
    return sharing
        && (hasSameHiveSettings(env, ImmutableMap.of())
            || hasSameHiveSettings(env, SHARED_HIVE_ENV));
  }

  /**
   * Starts a container. A shared one is kept for later test tasks instead of being registered with
   * the closer, and is removed if it fails to start, so later test tasks start a new one.
   */
  @VisibleForTesting
  static HiveContainer startMaybeShared(HiveContainer container, boolean shared, String slot) {
    if (shared) {
      container.shareWithLaterTestTasks(slot, SharedContainers.scope(System.getenv()));
    } else {
      closer.register(container);
    }
    try {
      container.start();
    } catch (RuntimeException e) {
      if (shared) {
        try {
          container.close();
        } catch (RuntimeException closeFailure) {
          // Keep the startup failure as the cause.
          e.addSuppressed(closeFailure);
        }
      }
      throw e;
    }
    return container;
  }

  private static void stopHiveContainer() {
    if (hiveContainer != null) {
      // close() also copies the container's logs to the CI artifacts. Unregister it first, so that
      // closing the suite does not close it, and copy its logs, a second time.
      closer.unregister(hiveContainer);
      hiveContainer.close();
      hiveContainer = null;
      hiveContainerEnv = ImmutableMap.of();
      hiveContainerShared = false;
    }
  }

  private static void stopKerberosHiveContainer() {
    if (kerberosHiveContainer != null) {
      closer.unregister(kerberosHiveContainer);
      kerberosHiveContainer.close();
      kerberosHiveContainer = null;
      kerberosHiveContainerEnv = ImmutableMap.of();
      kerberosHiveContainerShared = false;
    }
  }

  private static void stopHiveContainerWithS3() {
    if (hiveContainerWithS3 != null) {
      closer.unregister(hiveContainerWithS3);
      hiveContainerWithS3.close();
      hiveContainerWithS3 = null;
      hiveContainerWithS3Env = ImmutableMap.of();
    }
  }

  /**
   * Closes all containers, including the ones shared with later test tasks. Test classes that close
   * the suite themselves use this; a failure of such a class may be reported only after it closed
   * the suite, so its shared containers are not kept.
   */
  @Override
  public void close() throws IOException {
    closeContainers(false);
  }

  /**
   * Closes the containers when a test task ends. Shared containers are kept for the next test task,
   * after copying their logs, unless a test failed in this JVM: a failure may have left a container
   * in a bad state, so it is removed and the next test task starts a new one.
   */
  public void closeAtEndOfTestTask() {
    closeContainers(!TestFailureRecorder.anyFailed());
  }

  /**
   * Calls {@link #closeAtEndOfTestTask()} if this JVM created the suite. {@link
   * TestFailureRecorder} calls it when the test plan finishes, so the containers are closed
   * whichever classes ran, also when none of them registered {@link
   * org.apache.gravitino.integration.test.util.CloseContainerExtension}. Closing twice does
   * nothing.
   */
  public static void closeAtEndOfTestTaskIfCreated() {
    ContainerSuite suite = instance;
    if (suite != null) {
      suite.closeAtEndOfTestTask();
    }
  }

  /**
   * Closes the containers registered with the closer, and keeps or removes the shared ones.
   *
   * @param keepSharedContainers whether the shared containers keep running for the next test task
   */
  @VisibleForTesting
  void closeContainers(boolean keepSharedContainers) {
    synchronized (ContainerSuite.class) {
      try {
        closeSharedContainers(keepSharedContainers);
        closer.close();
      } catch (Exception e) {
        LOG.error("Failed to close ContainerEnvironment", e);
      } finally {
        // Clear the fields even if closing failed, so a second close does not touch the same
        // containers again.
        clearContainerFields();
      }
    }
  }

  private static void clearContainerFields() {
    mySQLContainer = null;
    mySQLVersion5Container = null;
    hiveContainer = null;
    hiveContainerEnv = ImmutableMap.of();
    hiveContainerShared = false;
    hiveContainerWithS3 = null;
    hiveContainerWithS3Env = ImmutableMap.of();
    hiveRangerContainer = null;
    trinoContainer = null;
    trinoITContainers = null;
    rangerContainer = null;
    kafkaContainer = null;
    dorisContainer = null;
    dorisContainerMap.clear();
    kerberosHiveContainer = null;
    kerberosHiveContainerEnv = ImmutableMap.of();
    kerberosHiveContainerShared = false;
    sqlBaseHiveContainer = null;
    pgContainerMap.clear();
  }

  /**
   * Makes the given containers the shared Hive and Kerberos Hive containers, so tests can check how
   * shared containers are closed without Docker.
   *
   * @param hive the shared Hive container, or null
   * @param kerberosHive the shared Kerberos Hive container, or null
   */
  @VisibleForTesting
  static void useSharedHiveContainers(HiveContainer hive, HiveContainer kerberosHive) {
    hiveContainer = hive;
    hiveContainerShared = hive != null;
    kerberosHiveContainer = kerberosHive;
    kerberosHiveContainerShared = kerberosHive != null;
  }

  // Shared containers are not registered with the closer, so they are kept or closed here. A
  // failure with one container is logged and does not stop the others from being handled.
  private static void closeSharedContainers(boolean keep) {
    if (hiveContainer != null && hiveContainerShared) {
      closeOrKeepQuietly(hiveContainer, keep);
    }
    if (kerberosHiveContainer != null && kerberosHiveContainerShared) {
      closeOrKeepQuietly(kerberosHiveContainer, keep);
    }
  }

  private static void closeOrKeepQuietly(HiveContainer container, boolean keep) {
    try {
      closeOrKeep(container, keep);
    } catch (RuntimeException e) {
      LOG.error("Failed to close or keep the shared container {}", container.getHostName(), e);
    }
  }

  private static void closeOrKeep(HiveContainer container, boolean keep) {
    if (!keep) {
      LOG.info("Removing the shared container {}", container.getHostName());
      container.close();
    } else {
      container.copyHiveLog();
      LOG.info(
          "Keeping the shared container {} ({}) for the next test task",
          container.getHostName(),
          container.getContainer().getContainerId());
    }
  }

  private static String resolveClickHouseImage() {
    String configuredImage = System.getenv(CLICKHOUSE_TEST_IMAGE_ENV);
    return configuredImage == null || configuredImage.isBlank()
        ? ClickHouseContainer.DEFAULT_IMAGE
        : configuredImage.trim();
  }

  private static Map<String, String> resolveClickHouseTestFiles() {
    // The feature-specific ClickHouse test image is 25.8+, where Time types require this setting.
    String configuredImage = System.getenv(CLICKHOUSE_TEST_IMAGE_ENV);
    if (configuredImage == null || configuredImage.isBlank()) {
      return ImmutableMap.of();
    }

    try (InputStream settings =
        Objects.requireNonNull(
            ContainerSuite.class.getResourceAsStream("/clickhouse-test-users.xml"))) {
      Path settingsPath = Files.createTempFile("gravitino-clickhouse-test-users-", ".xml");
      Files.copy(settings, settingsPath, StandardCopyOption.REPLACE_EXISTING);
      settingsPath.toFile().deleteOnExit();
      return ImmutableMap.of(
          "/etc/clickhouse-server/users.d/gravitino-test-settings.xml", settingsPath.toString());
    } catch (IOException e) {
      throw new IllegalStateException("Failed to resolve ClickHouse test user settings", e);
    }
  }
}
