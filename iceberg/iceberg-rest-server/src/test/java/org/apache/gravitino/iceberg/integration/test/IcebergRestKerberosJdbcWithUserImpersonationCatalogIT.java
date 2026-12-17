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
package org.apache.gravitino.iceberg.integration.test;

import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.gravitino.integration.test.container.ContainerSuite;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;

@Tag("gravitino-docker-test")
@TestInstance(Lifecycle.PER_CLASS)
public class IcebergRestKerberosJdbcWithUserImpersonationCatalogIT
    extends IcebergRestKerberosJdbcCatalogIT {

  private static final String NORMAL_USER = "normal";

  private static final ContainerSuite containerSuite = ContainerSuite.getInstance();

  @BeforeAll
  void prepareSQLContext() {
    // Change the ownership of /user/hive to normal user for user impersonation test. If we do not
    // change the ownership, the normal user will not have the permission to create table on HDFS
    // warehouse as the /user/hive is owned by user `cli`.
    containerSuite
        .getKerberosHiveContainer()
        .executeInContainer("hadoop", "fs", "-chown", "-R", NORMAL_USER, "/user/hive/");

    super.prepareSQLContext();
  }

  @Override
  Map<String, String> getCatalogConfig() {
    Map<String, String> superConfig = super.getCatalogConfig();
    Map<String, String> configMap = new HashMap<>(superConfig);

    // Enable user impersonation in Iceberg REST server side, so the user passed to
    // HDFS is `normal` instead of `cli`.
    configMap.put("gravitino.iceberg-rest.authentication.impersonation-enable", "true");
    return configMap;
  }

  // Spark deletes the purged files as the Kerberos client user, which cannot delete the files the
  // impersonated user wrote. Every delete then fails after retries with backoff, and cleanup takes
  // about three minutes. The files live in a warehouse directory of this test only.
  @Override
  protected boolean purgeTablesOnCleanup() {
    return false;
  }

  @Override
  protected void initSparkEnv() {
    int port = getServerPort();
    LOG.info("Iceberg REST server port:{}", port);
    String icebergRESTUri = String.format("http://127.0.0.1:%d/iceberg/", port);
    SparkConf sparkConf =
        new SparkConf()
            .set(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .set("spark.sql.catalog.rest", "org.apache.iceberg.spark.SparkCatalog")
            .set("spark.sql.catalog.rest.type", "rest")
            .set("spark.sql.catalog.rest.uri", icebergRESTUri)

            // Add basic auth to connect to Iceberg REST server, so the user name is `normal` and
            // the final real user is `normal` via user impersonation.
            .set("spark.sql.catalog.rest.rest.auth.type", "basic")
            .set("spark.sql.catalog.rest.rest.auth.basic.username", NORMAL_USER)
            .set("spark.sql.catalog.rest.rest.auth.basic.password", "mock")
            // drop Iceberg table purge may hang in spark local mode
            .set("spark.locality.wait.node", "0");

    if (supportsCredentialVending()) {
      sparkConf.set(
          "spark.sql.catalog.rest.header.X-Iceberg-Access-Delegation", "vended-credentials");
    }

    IcebergRestKerberosTestEnv.configureSparkKerberos(
        sparkConf, HDFS_CLIENT_PRINCIPAL, containerSuite.getKerberosHiveContainer().getHostName());

    sparkSession = SparkSession.builder().master("local[1]").config(sparkConf).getOrCreate();
  }

  protected String getTestNamespace(@Nullable String childNamespace) {
    String separator;
    String parentNamespace;

    if (supportsNestedNamespaces()) {
      parentNamespace = "iceberg_rest.nested.table_test";
      separator = ".";
    } else {
      parentNamespace = "iceberg_rest_with_kerberos_jdbc_impersonation_table_test";
      separator = "_";
    }

    if (childNamespace != null) {
      return parentNamespace + separator + childNamespace;
    } else {
      return parentNamespace;
    }
  }

  // Disable the following three tests as they contain data insert operations and which are not
  // controlled by the Gravitino Iceberg REST server currently.
  @Test
  @Disabled
  void testDML() {}

  @Test
  @Disabled
  void testRegisterTable() {}

  @Test
  @Disabled
  void testSnapshot() {}
}
