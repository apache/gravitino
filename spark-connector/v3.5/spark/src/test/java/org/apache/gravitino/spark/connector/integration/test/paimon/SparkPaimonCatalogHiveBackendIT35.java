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

import java.util.List;
import java.util.Map;
import org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark35;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.view.ViewImpl;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SparkPaimonCatalogHiveBackendIT35 extends SparkPaimonCatalogHiveBackendIT {

  @Test
  void testCatalogClassName() {
    String catalogClass =
        getSparkSession()
            .sessionState()
            .conf()
            .getConfString("spark.sql.catalog." + getCatalogName());
    Assertions.assertEquals(GravitinoPaimonCatalogSpark35.class.getName(), catalogClass);
  }

  @Test
  void testReadPaimonViewOverPaimonTable() throws Exception {
    String database = getDefaultDatabase();
    String table = "paimon_view_input";
    Identifier view = Identifier.create(database, "paimon_report");
    String catalog = getCatalogName();
    String qualifiedTable = catalog + "." + database + "." + table;
    Options options =
        Options.fromMap(
            Map.of("metastore", "hive", "uri", hiveMetastoreUri, "warehouse", warehouse));
    CatalogContext context =
        CatalogContext.create(options, getSparkSession().sparkContext().hadoopConfiguration());

    try (Catalog backend = CatalogFactory.createCatalog(context)) {
      sql("CREATE TABLE " + qualifiedTable + " (id BIGINT, label STRING)");
      try {
        sql("INSERT INTO " + qualifiedTable + " VALUES (1L, 'first'), (2L, 'second')");
        backend.createView(
            view,
            new ViewImpl(
                view,
                List.of(
                    new DataField(0, "id", DataTypes.BIGINT()),
                    new DataField(1, "label", DataTypes.STRING())),
                "SELECT id, label FROM " + table,
                Map.of(),
                null,
                Map.of()),
            false);
        try {
          Assertions.assertEquals(
              List.of("second"),
              getQueryData(
                  "SELECT label FROM " + catalog + "." + view.getFullName() + " WHERE id = 2"));
        } finally {
          backend.dropView(view, false);
        }
      } finally {
        sql("DROP TABLE " + qualifiedTable);
      }
    }
  }
}
