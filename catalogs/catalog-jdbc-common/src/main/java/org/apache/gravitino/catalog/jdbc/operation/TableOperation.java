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

package org.apache.gravitino.catalog.jdbc.operation;

import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.gravitino.catalog.jdbc.JdbcColumn;
import org.apache.gravitino.catalog.jdbc.JdbcTable;
import org.apache.gravitino.catalog.jdbc.converter.JdbcColumnDefaultValueConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcExceptionConverter;
import org.apache.gravitino.catalog.jdbc.converter.JdbcTypeConverter;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;

public interface TableOperation {

  /**
   * Initializes the table operations.
   *
   * @param dataSource The data source to use for the operations.
   * @param exceptionMapper The exception mapper to use for the operations.
   * @param jdbcTypeConverter The type converter to use for the operations.
   * @param conf The configuration to use for the operations.
   * @param jdbcColumnDefaultValueConverter The converter used to handle default column values.
   */
  void initialize(
      DataSource dataSource,
      JdbcExceptionConverter exceptionMapper,
      JdbcTypeConverter jdbcTypeConverter,
      JdbcColumnDefaultValueConverter jdbcColumnDefaultValueConverter,
      Map<String, String> conf);

  /**
   * @param databaseName The name of the database.
   * @param tableName The name of the table.
   * @param columns The columns of the table.
   * @param comment The comment of the table.
   * @param properties The properties of the table.
   * @param partitioning The partitioning of the table.
   * @param distribution The distribution information of the table.
   * @param indexes The indexes of the table.
   */
  void create(
      String databaseName,
      String tableName,
      JdbcColumn[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes)
      throws TableAlreadyExistsException;

  /**
   * Create a table with sort orders.
   *
   * @param databaseName database name of the table
   * @param tableName name of the table
   * @param columns columns of the table
   * @param comment comment of the table
   * @param properties properties of the table
   * @param partitioning partitioning of the table
   * @param distribution distribution information of the table
   * @param indexes indexes of the table
   * @param sortOrders sort orders of the table
   * @throws TableAlreadyExistsException if the table already exists
   */
  void create(
      String databaseName,
      String tableName,
      JdbcColumn[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Distribution distribution,
      Index[] indexes,
      SortOrder[] sortOrders)
      throws TableAlreadyExistsException;

  /**
   * @param databaseName The name of the database.
   * @param tableName The name of the table.
   * @return true if the table is successfully dropped; false if the table does not exist.
   */
  boolean drop(String databaseName, String tableName);

  /**
   * @param databaseName The name of the database.
   * @return A list of table names in the database.
   */
  List<String> listTables(String databaseName) throws NoSuchSchemaException;

  /**
   * @param databaseName The name of the database.
   * @param tableName The name of the table.
   * @return information object of the JDBC table.
   * @throws NoSuchTableException if the specified table does not exist
   */
  JdbcTable load(String databaseName, String tableName) throws NoSuchTableException;

  /**
   * @param databaseName The name of the database.
   * @param oldTableName The name of the table to rename.
   * @param newTableName The new name of the table.
   */
  void rename(String databaseName, String oldTableName, String newTableName)
      throws NoSuchTableException;

  /**
   * @param databaseName The name of the database.
   * @param tableName The name of the table.
   * @param changes The changes to apply to the table.
   */
  void alterTable(String databaseName, String tableName, TableChange... changes)
      throws NoSuchTableException;

  /**
   * @param databaseName The name of the database.
   * @param tableName The name of the table.
   * @return true if the table is successfully purged; false otherwise.
   */
  boolean purge(String databaseName, String tableName);

  default JdbcTablePartitionOperations createJdbcTablePartitionOperations(JdbcTable loadedTable) {
    throw new UnsupportedOperationException("Table partition operation is not supported yet");
  }

  /**
   * Maps a table name to the name under which the table is physically stored, when the two can
   * differ for this backend.
   *
   * <p>The default returns {@code normalizedName} unchanged: most backends store a table under
   * exactly the normalized name. A backend whose name normalization is not reversible (for example
   * one that folds unquoted names to a fixed case while also preserving case-sensitive names) may
   * override this so a name returned by {@link #listTables(String)} round-trips through
   * load/alter/drop. See {@link
   * org.apache.gravitino.connector.SupportsTableNameResolution#resolveTableName} for the resolution
   * contract (exact match on the normalized name, then a unique case-insensitive match; otherwise
   * keep the normalized name; never throw when absent).
   *
   * <p>Implementations must be side-effect free and reuse the operation's existing data source
   * rather than opening new connections.
   *
   * @param databaseName The name of the database (schema).
   * @param normalizedName The table name after Gravitino's case normalization.
   * @return The physically stored table name; {@code normalizedName} unchanged when no unambiguous
   *     mapping applies.
   */
  default String resolveTableName(String databaseName, String normalizedName) {
    return normalizedName;
  }

  /**
   * Loads the physical identity of a table in the source, which tells a table apart from a table of
   * the same name that was dropped and created again.
   *
   * <p>The default returns {@code null}, meaning the backend reports no identity, and tables
   * matched by name only. A backend overrides it only when it has a value that stays the same for
   * the lifetime of a physical table, including after {@code ALTER TABLE}, and differs for a table
   * created again with the same name. See {@link
   * org.apache.gravitino.connector.SupportsTableSourceIdentity#loadTableSourceIdentity} for the
   * contract.
   *
   * @param databaseName The name of the database (schema).
   * @param tableName The name of the table.
   * @return The opaque physical identity, or {@code null} if the backend reports none.
   * @throws NoSuchTableException If the table does not exist.
   */
  @Nullable
  default String loadTableSourceIdentity(String databaseName, String tableName)
      throws NoSuchTableException {
    return null;
  }
}
