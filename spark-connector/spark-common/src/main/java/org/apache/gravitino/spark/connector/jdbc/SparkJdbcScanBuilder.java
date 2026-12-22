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

package org.apache.gravitino.spark.connector.jdbc;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScan;
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder;
import org.apache.spark.sql.jdbc.JdbcDialect;
import org.apache.spark.sql.jdbc.JdbcDialects;
import scala.Function2;
import scala.Option;

/**
 * A JDBC scan builder that keeps expressions in Spark when the source could evaluate them with
 * different semantics. Other predicates, aggregates, Top-N, limits, and offsets are pushed as
 * usual.
 */
public class SparkJdbcScanBuilder extends SparkJdbcScanBuilderBase {

  private final transient SparkJdbcPushDownPolicy policy;

  SparkJdbcScanBuilder(JDBCScanBuilder delegate, SparkJdbcPushDownPolicy policy) {
    super(delegate);
    this.policy = policy;
  }

  /** Preserves logical column names while supplying escaped SQL to Spark's JDBC reader. */
  @Override
  public JDBCScan build() {
    JDBCScan scan = super.build();
    // Spark builds partition predicates independently of the projection, even if the partition
    // column was pruned. Single-partition scans have no range predicates.
    if (scan.relation().parts().length > 1 && jdbcOptions().partitionColumn().isDefined()) {
      validatePartitionColumn(jdbcOptions().partitionColumn().get());
    }
    String[] names = scan.readSchema().fieldNames();
    if (scan.groupByColumns().isDefined()
        || Arrays.stream(names).noneMatch(name -> name.contains("\""))) {
      return scan;
    }
    JdbcDialect dialect = JdbcDialects.get(jdbcOptions().url());
    if (!GravitinoJdbcCatalog.needsQuoteEscaping(dialect)) {
      return scan;
    }
    // With an explicit empty grouping list JDBCScan takes pre-quoted expressions verbatim.
    // No GROUP BY clause is generated and the pruned schema keeps the original field names.
    String[] projection =
        Arrays.stream(names)
            .map(GravitinoJdbcCatalog::escapeQuotes)
            .map(dialect::quoteIdentifier)
            .toArray(String[]::new);
    return scan.copy(
        scan.relation(),
        scan.prunedSchema(),
        scan.pushedPredicates(),
        projection,
        Option.apply(new String[0]),
        scan.tableSample(),
        scan.pushedLimit(),
        scan.sortOrders(),
        scan.pushedOffset());
  }

  /**
   * Pushes exact predicates and candidate-row prefilters that Spark still evaluates.
   *
   * @param predicates the predicates Spark offers to the source
   * @return the predicates Spark must still evaluate after the scan
   */
  @Override
  public Predicate[] pushPredicates(Predicate[] predicates) {
    Set<Predicate> kept = new LinkedHashSet<>();
    List<Predicate> candidates = new ArrayList<>();
    for (Predicate predicate : predicates) {
      if (policy.canPush(predicate)) {
        candidates.add(predicate);
      } else {
        kept.add(predicate);
        if (policy.canPrefilter(predicate)) {
          candidates.add(predicate);
        }
      }
    }
    kept.addAll(Arrays.asList(super.pushPredicates(candidates.toArray(new Predicate[0]))));
    return kept.toArray(new Predicate[0]);
  }

  /**
   * Checks whether an aggregation can be fully evaluated by the source.
   *
   * @param aggregation the aggregation Spark offers to the source
   * @return false if any part of the aggregation must stay in Spark
   */
  @Override
  public boolean supportCompletePushDown(Aggregation aggregation) {
    return canPush(aggregation) && super.supportCompletePushDown(aggregation);
  }

  /**
   * Pushes an aggregation only when every function and group-by expression is safe.
   *
   * @param aggregation the aggregation Spark offers to the source
   * @return true if the source evaluates the aggregation
   */
  @Override
  public boolean pushAggregation(Aggregation aggregation) {
    return canPush(aggregation) && super.pushAggregation(aggregation);
  }

  /**
   * Pushes Top-N only when every sort expression is safe.
   *
   * @param orders the sort orders
   * @param limit the number of rows to return
   * @return true if the source evaluates the Top-N
   */
  @Override
  public boolean pushTopN(SortOrder[] orders, int limit) {
    for (SortOrder order : orders) {
      if (!policy.canPush(order.expression())) {
        return false;
      }
    }
    return super.pushTopN(orders, limit);
  }

  private void validatePartitionColumn(String partitionColumn) {
    JdbcDialect dialect = JdbcDialects.get(jdbcOptions().url());
    if (!GravitinoJdbcCatalog.needsQuoteEscaping(dialect)) {
      return;
    }
    // Match JDBCRelation's first raw or dialect-quoted name with the session's case rules.
    Function2<String, String, Object> resolver = session().sessionState().conf().resolver();
    for (String name : schema().fieldNames()) {
      if (!(boolean) resolver.apply(name, partitionColumn)
          && !(boolean) resolver.apply(dialect.quoteIdentifier(name), partitionColumn)) {
        continue;
      }
      if (name.contains("\"")) {
        throw new UnsupportedOperationException(
            "Spark JDBC cannot escape the double quote in partitionColumn '"
                + name
                + "'. Choose another column or set numPartitions to 1.");
      }
      return;
    }
  }

  private boolean canPush(Aggregation aggregation) {
    for (Expression expression : aggregation.aggregateExpressions()) {
      if (!policy.canPushAggregate(expression)) {
        return false;
      }
    }
    for (Expression expression : aggregation.groupByExpressions()) {
      if (!policy.canPushAggregate(expression)) {
        return false;
      }
    }
    return true;
  }
}
