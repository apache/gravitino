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
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.paimon.GravitinoPaimonCatalogSpark35;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class SparkPaimonCatalogFilesystemBackendIT35 extends SparkPaimonCatalogFilesystemBackendIT {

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
  void testReadPaimonViewOverPaimonTable() {
    String table = "paimon_view_input";
    NameIdentifier view = NameIdentifier.of(getDefaultDatabase(), "paimon_report");
    String qualifiedTable = getCatalogName() + "." + getDefaultDatabase() + "." + table;
    ViewCatalog views = getGravitinoCatalog().asViewCatalog();

    sql("CREATE TABLE " + qualifiedTable + " (id BIGINT, label STRING)");
    try {
      sql("INSERT INTO " + qualifiedTable + " VALUES (1L, 'first'), (2L, 'second')");
      views.createView(
          view,
          null,
          new Column[] {
            Column.of("id", Types.LongType.get()), Column.of("label", Types.StringType.get())
          },
          new Representation[] {
            SQLRepresentation.builder()
                .withDialect(PaimonConstants.VIEW_QUERY_DIALECT)
                .withSql("SELECT id, label FROM " + table)
                .build()
          },
          null,
          null,
          Map.of());
      try {
        Assertions.assertEquals(
            List.of("second"),
            getQueryData("SELECT label FROM " + getCatalogName() + "." + view + " WHERE id = 2"));
      } finally {
        views.dropView(view);
      }
    } finally {
      sql("DROP TABLE " + qualifiedTable);
    }
  }
}
