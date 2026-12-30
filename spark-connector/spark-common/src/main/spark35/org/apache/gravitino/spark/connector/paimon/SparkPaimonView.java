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

package org.apache.gravitino.spark.connector.paimon;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.catalog.lakehouse.paimon.PaimonConstants;
import org.apache.gravitino.rel.Dialects;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.catalog.CatalogStorageFormat;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.catalog.CatalogTableType;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.catalyst.plans.logical.Command;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.catalyst.plans.logical.ParsedStatement;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import scala.Option;
import scala.collection.JavaConverters;
import scala.collection.Seq;

/** Adapts authorized Paimon view metadata to a Spark analyzer view. */
final class SparkPaimonView {

  private SparkPaimonView() {}

  static Table asTable(View view, String catalog, String namespace, SparkTypeConverter converter) {
    NameIdentifier identifier = NameIdentifier.of(catalog, namespace, view.name());
    Optional<SQLRepresentation> representation = view.sqlFor(Dialects.SPARK);
    String sql =
        (representation.isPresent()
                ? representation
                : view.sqlFor(PaimonConstants.VIEW_QUERY_DIALECT))
            .map(SQLRepresentation::sql)
            .orElseThrow(
                () ->
                    new UnsupportedOperationException(
                        "Paimon view " + identifier + " requires Spark SQL or Paimon query SQL"));
    StructType schema =
        new StructType(
            Arrays.stream(view.columns())
                .map(
                    column ->
                        new StructField(
                            column.name(),
                            converter.toSparkType(column.dataType()),
                            column.nullable(),
                            Metadata.empty()))
                .toArray(StructField[]::new));
    // Paimon stores output columns by position. Preserve their names even when the query uses
    // different aliases. A newline keeps a trailing line comment inside the subquery.
    String columnAliases =
        Arrays.stream(schema.fieldNames())
            .map(name -> "`" + name.replace("`", "``") + "`")
            .collect(Collectors.joining(", "));
    String query =
        "SELECT * FROM (\n"
            + sql.replaceFirst(";\\s*$", "")
            + "\n) AS paimon_view("
            + columnAliases
            + ")";
    validateQuery(identifier, query);

    String defaultCatalog = view.defaultCatalog();
    String defaultSchema = view.defaultSchema();
    Seq<String> viewNamespace =
        JavaConverters.asScalaBuffer(
                Collections.singletonList(defaultSchema == null ? namespace : defaultSchema))
            .toList();

    // Spark 3.5 resolves a V1Table marked VIEW in a named catalog through its analyzer when it
    // does not track partitions in that catalog. The analyzer handles scope, nesting and execution.
    return new V1Table(
        new CatalogTable(
            new TableIdentifier(view.name(), Option.apply(namespace), Option.apply(catalog)),
            CatalogTableType.VIEW(),
            CatalogStorageFormat.empty(),
            schema,
            CatalogTable.apply$default$5(),
            CatalogTable.apply$default$6(),
            CatalogTable.apply$default$7(),
            CatalogTable.apply$default$8(),
            CatalogTable.apply$default$9(),
            CatalogTable.apply$default$10(),
            CatalogTable.apply$default$11(),
            CatalogTable.catalogAndNamespaceToProps(
                defaultCatalog == null ? catalog : defaultCatalog, viewNamespace),
            CatalogTable.apply$default$13(),
            Option.apply(query),
            Option.apply(view.comment()),
            CatalogTable.apply$default$16(),
            false,
            CatalogTable.apply$default$18(),
            CatalogTable.apply$default$19(),
            Option.apply(sql)));
  }

  private static void validateQuery(NameIdentifier identifier, String sql) {
    try {
      // parsePlan checks the complete statement. Spark's view parser uses parseQuery, which
      // does not require end of input and can accept just a prefix of a non-query statement.
      LogicalPlan plan = SparkSession.active().sessionState().sqlParser().parsePlan(sql);
      if (plan instanceof Command || plan instanceof ParsedStatement) {
        throw new UnsupportedOperationException(
            "Paimon view " + identifier + " does not contain a Spark-compatible query");
      }
    } catch (ParseException e) {
      throw new UnsupportedOperationException(
          "Paimon view " + identifier + " does not contain a Spark-compatible query", e);
    }
  }
}
