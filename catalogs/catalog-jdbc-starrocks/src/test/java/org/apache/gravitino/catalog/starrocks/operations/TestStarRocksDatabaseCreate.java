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
import java.sql.Statement;
import java.util.Collections;
import javax.sql.DataSource;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class TestStarRocksDatabaseCreate {
  @Test
  void testSchemaCommentValidation() throws Exception {
    DataSource source = Mockito.mock(DataSource.class);
    StarRocksDatabaseOperations operations = new StarRocksDatabaseOperations();
    operations.initialize(source, new JdbcExceptionConverter(), Collections.emptyMap());
    IllegalArgumentException error =
        Assertions.assertThrows(
            IllegalArgumentException.class,
            () -> operations.create("sales", "private text", Collections.emptyMap()));
    Assertions.assertTrue(error.getMessage().contains("sales"));
    Assertions.assertTrue(error.getMessage().contains("comment"));
    Assertions.assertFalse(error.getMessage().contains("private text"));
    Mockito.verifyNoInteractions(source);

    Connection connection = Mockito.mock(Connection.class);
    Mockito.when(source.getConnection()).thenReturn(connection);
    Mockito.when(connection.getCatalog()).thenReturn("other");
    Mockito.when(connection.createStatement()).thenReturn(Mockito.mock(Statement.class));
    for (String comment :
        new String[] {null, "", StringIdentifier.addToComment(StringIdentifier.fromId(1L), "")}) {
      operations.create("sales", comment, Collections.emptyMap());
    }
    Mockito.verify(source, Mockito.times(3)).getConnection();
  }
}
