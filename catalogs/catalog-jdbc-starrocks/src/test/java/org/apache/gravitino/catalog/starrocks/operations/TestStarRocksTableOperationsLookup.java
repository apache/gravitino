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
package org.apache.gravitino.catalog.starrocks.operations;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.Map;
import javax.sql.DataSource;
import org.apache.gravitino.catalog.jdbc.operation.TestJdbcTableLookup;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** Metadata lookup compatibility tests for StarRocksTableOperations. */
public class TestStarRocksTableOperationsLookup extends TestJdbcTableLookup {
  /** Creates the compatibility tests using the connector's actual operations. */
  public TestStarRocksTableOperationsLookup() {
    super(new StarRocksTableOperations(), new String[] {"TABLE"});
  }

  @Test
  void testViewIsRejectedBeforeShowCreateTable() throws Exception {
    DataSource source = Mockito.mock(DataSource.class);
    Connection connection = Mockito.mock(Connection.class);
    DatabaseMetaData metadata = Mockito.mock(DatabaseMetaData.class);
    ResultSet tables = Mockito.mock(ResultSet.class);
    Mockito.when(source.getConnection()).thenReturn(connection);
    Mockito.when(connection.getMetaData()).thenReturn(metadata);
    Mockito.when(
            metadata.getTables(
                Mockito.any(),
                Mockito.any(),
                Mockito.eq("source_view"),
                Mockito.any(String[].class)))
        .thenReturn(tables);
    StarRocksTableOperations operations = new StarRocksTableOperations();
    operations.initialize(source, null, null, null, Map.of());

    Assertions.assertThrows(
        NoSuchTableException.class, () -> operations.load("schema", "source_view"));
    Mockito.verify(connection, Mockito.never()).createStatement();
    Mockito.verify(metadata, Mockito.never())
        .getColumns(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    Mockito.verify(connection).close();
  }
}
