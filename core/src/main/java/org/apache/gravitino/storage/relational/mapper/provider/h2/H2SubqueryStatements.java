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
package org.apache.gravitino.storage.relational.mapper.provider.h2;

/**
 * H2 forms of writes filtered by a subquery. With query result reuse off (see {@code H2Database}),
 * H2 reruns an uncorrelated {@code IN (SELECT ...)} once for every row that reaches it, while the
 * source of a {@code MERGE} runs once. Each target column must be indexed.
 */
public final class H2SubqueryStatements {

  private H2SubqueryStatements() {}

  /**
   * Builds SQL soft-deleting the live rows whose column value a subquery selects.
   *
   * @param table table to update
   * @param column indexed column matched against the subquery
   * @param ids subquery selecting a single ID column
   * @param now expression for the deletion time
   * @return the SQL statement
   */
  public static String softDelete(String table, String column, String ids, String now) {
    return merge(table, column, ids, "t.deleted_at = 0", "UPDATE SET deleted_at = " + now);
  }

  /**
   * Builds SQL applying an action to the rows whose column value a subquery selects.
   *
   * @param table table to change
   * @param column indexed column matched against the subquery
   * @param ids subquery selecting a single ID column
   * @param rowFilter extra condition on the target row {@code t}, or empty
   * @param action {@code MERGE} action for a matched row
   * @return the SQL statement
   */
  public static String merge(
      String table, String column, String ids, String rowFilter, String action) {
    // MERGE rejects a target row matched by two source rows, hence DISTINCT. The row filter stays
    // out of ON, where H2 may pick a deleted_at index and scan every live row per source row.
    return "MERGE INTO "
        + table
        + " t USING (SELECT DISTINCT * FROM ("
        + ids
        + ") AS q(id)) s ON t."
        + column
        + " = s.id WHEN MATCHED"
        + (rowFilter.isEmpty() ? "" : " AND " + rowFilter)
        + " THEN "
        + action;
  }
}
