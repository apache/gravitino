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

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialectConverter;
import org.apache.flink.connector.jdbc.postgres.database.dialect.PostgresDialect;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.flink.connector.PartitionConverter;
import org.apache.gravitino.flink.connector.SchemaAndTablePropertiesConverter;
import org.apache.gravitino.flink.connector.utils.CatalogCompat;
import org.apache.gravitino.flink.connector.utils.CatalogCompatFlink120;
import org.apache.gravitino.flink.connector.utils.TypeUtils;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestGravitinoJdbcCatalogFlink120 extends TestGravitinoJdbcCatalog {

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

  @Test
  void testPostgresUnconstrainedNumericReadsAsString() throws SQLException {
    DataType flinkType = TypeUtils.toFlinkType(Types.ExternalType.of("numeric"));
    Assertions.assertEquals(DataTypes.STRING(), flinkType);

    RowType rowType =
        RowType.of(new LogicalType[] {flinkType.getLogicalType()}, new String[] {"free_num"});
    JdbcDialectConverter converter = new PostgresDialect().getRowConverter(rowType);

    String expectedNumeric = "123456789012345678901234567890123456789.1234567890123456789";
    ResultSet nonNullResultSet = Mockito.mock(ResultSet.class);
    Mockito.when(nonNullResultSet.getObject(1)).thenReturn(new BigDecimal(expectedNumeric));
    RowData nonNullRow = converter.toInternal(nonNullResultSet);
    Assertions.assertFalse(nonNullRow.isNullAt(0));
    Assertions.assertEquals(expectedNumeric, nonNullRow.getString(0).toString());

    ResultSet nullResultSet = Mockito.mock(ResultSet.class);
    Mockito.when(nullResultSet.getObject(1)).thenReturn(null);
    RowData nullRow = converter.toInternal(nullResultSet);
    Assertions.assertTrue(nullRow.isNullAt(0));
  }
}
