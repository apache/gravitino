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

package org.apache.gravitino.maintenance.storage.service;

import org.apache.gravitino.storage.relational.TestJDBCBackend;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;

class TestTableSnapshotMetricsMetaService extends TestJDBCBackend {

  @TestTemplate
  void testInsertAndGetMetrics() {
    TableSnapshotMetricsMetaService service = TableSnapshotMetricsMetaService.getInstance();
    long before = System.currentTimeMillis();
    long metricsId = service.insertMetrics(1L, 2L, "system_iceberg_compaction", 99L, "{\"mse\":1}");
    long after = System.currentTimeMillis();
    Assertions.assertEquals("{\"mse\":1}", service.getMetrics(metricsId).metricsValue());
    Assertions.assertEquals(
        "system_iceberg_compaction", service.getMetrics(metricsId).policyType());
    Assertions.assertEquals(99L, service.getMetrics(metricsId).snapshotId());
    Assertions.assertTrue(service.getMetrics(metricsId).createdAt() >= before);
    Assertions.assertTrue(service.getMetrics(metricsId).createdAt() <= after);
  }

  @TestTemplate
  void testSameSnapshotCanHaveMultipleMetricsRows() {
    TableSnapshotMetricsMetaService service = TableSnapshotMetricsMetaService.getInstance();
    long first = service.insertMetrics(3L, 4L, "system_iceberg_compaction", 88L, "{\"mse\":1}");
    long second = service.insertMetrics(3L, 4L, "system_iceberg_compaction", 88L, "{\"mse\":2}");
    Assertions.assertNotEquals(first, second);
    Assertions.assertEquals("{\"mse\":1}", service.getMetrics(first).metricsValue());
    Assertions.assertEquals("{\"mse\":2}", service.getMetrics(second).metricsValue());
  }
}
