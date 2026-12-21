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

package org.apache.gravitino.hive.client;

import org.apache.gravitino.integration.test.container.HiveContainer;
import org.apache.gravitino.integration.test.util.ContainerGroup;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInstance;

/**
 * Kerberos-enabled HMS tests with the Hive 3 catalog name "hive". Reuses the Kerberos setup from
 * {@link TestHive2HMSWithKerberos}.
 *
 * <p>The Kerberos Hive image only ships Hive 2.3.9 (see {@code
 * dev/docker/kerberos-hive/hive-dependency.sh}) and ignores {@code HIVE_RUNTIME_VERSION}, so this
 * class runs against the same Kerberos Hive 2 container as the other Kerberos classes. It covers
 * the client with the Hive 3 catalog name over Kerberos, not a Hive 3 server; that needs a Kerberos
 * Hive 3 image.
 */
@Tag("gravitino-docker-test")
@ContainerGroup(3)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class TestHive3HMSWithKerberos extends TestHive2HMSWithKerberos {

  @BeforeAll
  @Override
  public void startHiveContainer() {
    testPrefix = "hive3_kerberos";
    catalogName = "hive"; // Hive3 default catalog

    containerSuite.startKerberosHiveContainer();
    hiveContainer = containerSuite.getKerberosHiveContainer();

    metastoreUri =
        String.format(
            "thrift://%s:%d",
            hiveContainer.getContainerIpAddress(), HiveContainer.HIVE_METASTORE_PORT);
    hdfsBasePath =
        String.format(
            "hdfs://%s:%d/tmp/gravitino_test",
            hiveContainer.getContainerIpAddress(), HiveContainer.HDFS_DEFAULTFS_PORT);

    // Prepare Kerberos config (keytab/krb5) for client connections.
    prepareKerberosConfig();

    hiveClient = connectHiveClient();
  }
}
