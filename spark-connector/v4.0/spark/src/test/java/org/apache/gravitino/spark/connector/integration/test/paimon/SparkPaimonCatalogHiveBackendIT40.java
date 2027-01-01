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
package org.apache.gravitino.spark.connector.integration.test.paimon;

import org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark40;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/** Runs the Paimon Hive catalog tests on Spark 4.0. */
public class SparkPaimonCatalogHiveBackendIT40 extends SparkPaimonCatalogHiveBackendIT {

  @Test
  void testHiveBackendRejectsTextFormatFromNewerSparkRuntime() {
    String tableName = "test_text_format_on_older_hive_backend";
    dropTableIfExists(tableName);
    UnsupportedOperationException failure =
        Assertions.assertThrows(
            UnsupportedOperationException.class,
            () -> sql("CREATE TABLE " + tableName + " (value STRING) USING text"));
    Assertions.assertEquals(
        "Gravitino's Paimon Hive backend does not support format text", failure.getMessage());
    Assertions.assertFalse(tableExists(tableName));
  }

  @Test
  void testCatalogClassName() {
    String catalogClass =
        getSparkSession()
            .sessionState()
            .conf()
            .getConfString("spark.sql.catalog." + getCatalogName());
    Assertions.assertEquals(GravitinoPaimonCatalogSpark40.class.getName(), catalogClass);
  }
}
