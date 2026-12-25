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

package org.apache.gravitino.flink.connector.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.apache.flink.connector.jdbc.postgres.database.dialect.PostgresDialect;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.types.logical.RowType;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.CatalogCompatFlink120;
import org.apache.gravitino.flink.connector.utils.TypeUtils;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Test;

/** JDBC catalog and PostgreSQL reader tests for Flink 1.20. */
public class TestGravitinoJdbcCatalogFlink120 extends TestGravitinoJdbcCatalog {

  @Test
  void testPostgresExternalNumericRead() throws SQLException {
    RowType rowType =
        RowType.of(
            TypeUtils.toFlinkType(Types.ExternalType.of("numeric")).getLogicalType(),
            TypeUtils.toFlinkType(Types.ExternalType.of("numeric(42,10)")).getLogicalType());
    String value = "123456789012345678901234567890123456789.1234567890123456789";
    ResultSet result = mock(ResultSet.class);
    when(result.getObject(1)).thenReturn(new BigDecimal(value));
    when(result.getObject(2)).thenReturn(null);

    RowData row = new PostgresDialect().getRowConverter(rowType).toInternal(result);
    assertEquals(value, row.getString(0).toString());
    assertTrue(row.isNullAt(1));
  }

  @Override
  protected CatalogCompat catalogCompat() {
    return CatalogCompatFlink120.INSTANCE;
  }

  @Override
  protected GravitinoJdbcCatalog createNativeCatalog(
      CatalogFactory.Context context,
      String defaultDatabase,
      SchemaAndTablePropertiesConverter schemaAndTablePropertiesConverter,
      PartitionConverter partitionConverter) {
    return new GravitinoJdbcCatalogFlink120(
        context, defaultDatabase, schemaAndTablePropertiesConverter, partitionConverter) {
      @Override
      protected Catalog catalog() {
        throw new NoSuchCatalogException("Catalog %s does not exist", context.getName());
      }
    };
  }
}
