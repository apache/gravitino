/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.catalog.jdbc.utils;

import java.sql.Connection;
import java.sql.Statement;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestJdbcConnectorUtils {

  @Test
  void testExistingColumnNamesAllowQuotedContentButRejectInvalidNames() {
    for (String name : new String[] {"native column", "native.column", "col`name", "col\"name"}) {
      Assertions.assertTrue(JdbcConnectorUtils.existingQuotedColumnName(name).supported());
    }
    for (String name : new String[] {"", "bad\0name", "*"}) {
      Assertions.assertFalse(JdbcConnectorUtils.existingQuotedColumnName(name).supported());
    }
  }

  @Test
  void testExistingTableNamesRejectMetadataSeparators() {
    Assertions.assertTrue(JdbcConnectorUtils.existingQuotedTableName("native table").supported());
    Assertions.assertFalse(JdbcConnectorUtils.existingQuotedTableName("native.table").supported());
  }

  @Test
  void testQuotedIdentifiersPreservePunctuation() {
    Assertions.assertEquals(
        "\"a\"\"b\\' ; --\"", JdbcConnectorUtils.quoteIdentifier("a\"b\\' ; --", '"'));
    Assertions.assertEquals(
        "`a``b\\' ; --`", JdbcConnectorUtils.quoteIdentifier("a`b\\' ; --", '`'));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> JdbcConnectorUtils.quoteIdentifier("name", '\''));
  }

  @Test
  public void testEscapeSqlLiteral() {
    String value = "owner\\'s \"comment\"; DROP TABLE marker; --";

    Assertions.assertEquals(
        "owner\\\\''s \"comment\"; DROP TABLE marker; --",
        JdbcConnectorUtils.escapeSqlLiteral(value, '\''));
    Assertions.assertEquals(
        "owner\\\\'s \"\"comment\"\"; DROP TABLE marker; --",
        JdbcConnectorUtils.escapeSqlLiteral(value, '"'));
    Assertions.assertThrows(
        IllegalArgumentException.class, () -> JdbcConnectorUtils.escapeSqlLiteral(value, '`'));
    Assertions.assertEquals("null", JdbcConnectorUtils.escapeSqlLiteral(null, '\''));
  }

  @Test
  public void testUnescapeSqlLiteral() {
    String value = "owner\\'s \"comment\"; DROP TABLE marker; --";

    // Round-trip: unescape(escape(x)) == x for both quote styles.
    Assertions.assertEquals(
        value,
        JdbcConnectorUtils.unescapeSqlLiteral(
            JdbcConnectorUtils.escapeSqlLiteral(value, '\''), '\''));
    Assertions.assertEquals(
        value,
        JdbcConnectorUtils.unescapeSqlLiteral(
            JdbcConnectorUtils.escapeSqlLiteral(value, '"'), '"'));

    // Backslash-style escaping is unescaped too.
    Assertions.assertEquals(
        "owner's \"comment\"",
        JdbcConnectorUtils.unescapeSqlLiteral("owner's \\\"comment\\\"", '"'));

    // Text that was never escaped passes through unchanged, including a lone backslash before an
    // ordinary character and a lone trailing backslash.
    Assertions.assertEquals(
        "D:\\data; --", JdbcConnectorUtils.unescapeSqlLiteral("D:\\data; --", '"'));
    Assertions.assertEquals("tail\\", JdbcConnectorUtils.unescapeSqlLiteral("tail\\", '"'));

    Assertions.assertThrows(
        IllegalArgumentException.class, () -> JdbcConnectorUtils.unescapeSqlLiteral(value, '`'));
  }

  @Test
  void testExecuteUpdateAppliesAPositiveStatementTimeout() throws Exception {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeUpdate(Mockito.anyString())).thenReturn(0);

    JdbcConnectorUtils.executeUpdate(connection, "DROP TABLE t", 7);

    Mockito.verify(statement).setQueryTimeout(7);
    Mockito.verify(statement).executeUpdate("DROP TABLE t");
    Mockito.verify(statement).close();
  }

  @Test
  void testExecuteUpdateSkipsTheTimeoutWhenNonPositive() throws Exception {
    for (int timeout : new int[] {0, -1}) {
      Connection connection = Mockito.mock(Connection.class);
      Statement statement = Mockito.mock(Statement.class);
      Mockito.when(connection.createStatement()).thenReturn(statement);
      Mockito.when(statement.executeUpdate(Mockito.anyString())).thenReturn(0);

      JdbcConnectorUtils.executeUpdate(connection, "DROP TABLE t", timeout);

      Mockito.verify(statement, Mockito.never()).setQueryTimeout(Mockito.anyInt());
      Mockito.verify(statement).executeUpdate("DROP TABLE t");
    }
  }

  @Test
  void testTwoArgExecuteUpdateAppliesNoTimeout() throws Exception {
    Connection connection = Mockito.mock(Connection.class);
    Statement statement = Mockito.mock(Statement.class);
    Mockito.when(connection.createStatement()).thenReturn(statement);
    Mockito.when(statement.executeUpdate(Mockito.anyString())).thenReturn(0);

    JdbcConnectorUtils.executeUpdate(connection, "DROP TABLE t");

    Mockito.verify(statement, Mockito.never()).setQueryTimeout(Mockito.anyInt());
    Mockito.verify(statement).executeUpdate("DROP TABLE t");
  }
}
