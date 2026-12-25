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

package org.apache.gravitino.spark.connector.catalog;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ListMultimap;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionParam;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.spark.internal.config.ConfigEntry;
import org.apache.spark.sql.catalyst.util.CharVarcharUtils;
import org.apache.spark.sql.connector.catalog.functions.BoundFunction;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SQLConf$;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;

/** Binds a registered Spark Java overload once the analyzer has the SQL argument types. */
final class SparkFunctionOverloads implements UnboundFunction {
  // Spark 3.5 accepts arbitrary session keys but does not register this Spark 4 option.
  private static final ConfigEntry<?> PRESERVE_CHAR_VARCHAR =
      SQLConf$.MODULE$.getConfigEntry("spark.sql.preserveCharVarcharTypeInfo");

  private final String name;
  private final ListMultimap<Integer, String> byArity = ArrayListMultimap.create();
  private final ListMultimap<List<DataType>, String> signatures = ArrayListMultimap.create();

  SparkFunctionOverloads(String name, Map<FunctionDefinition, String> implementations) {
    this.name = name;
    SparkTypeConverter converter = new SparkTypeConverter();
    ListMultimap<Integer, FunctionDefinition> definitions = ArrayListMultimap.create();
    for (FunctionDefinition definition : implementations.keySet()) {
      FunctionParam[] parameters = definition.parameters();
      // Index every legal prefix. The Java binder handles the omitted defaults.
      int count = parameters.length;
      definitions.put(count, definition);
      while (count > 0 && hasDefault(parameters[count - 1])) {
        count--;
        definitions.put(count, definition);
      }
    }
    definitions.forEach(
        (count, definition) -> {
          String className = implementations.get(definition);
          byArity.put(count, className);
          if (definitions.get(count).size() > 1) {
            try {
              List<DataType> signature =
                  Arrays.stream(definition.parameters(), 0, count)
                      .map(param -> converter.toSparkType(param.dataType()))
                      .collect(Collectors.toList());
              signatures.put(signature, className);
            } catch (UnsupportedOperationException ignored) {
              // A definition with no corresponding Spark type cannot win an exact type match.
            }
          }
        });
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public String description() {
    return name;
  }

  @Override
  public BoundFunction bind(StructType inputType) {
    List<String> candidates = byArity.get(inputType.size());
    // With one candidate of this arity, its binder retains control of Spark input coercion.
    if (candidates.size() > 1) {
      SQLConf conf = SQLConf.get();
      boolean preserve =
          PRESERVE_CHAR_VARCHAR != null
              && !conf.charVarcharAsString()
              && Boolean.TRUE.equals(conf.getConf(PRESERVE_CHAR_VARCHAR));
      candidates =
          signatures.entries().stream()
              .filter(entry -> matches(entry.getKey(), inputType, preserve))
              .map(Map.Entry::getValue)
              .collect(Collectors.toList());
    }
    if (candidates.size() != 1) {
      String reason = candidates.isEmpty() ? "No matching overload" : "Ambiguous overload";
      throw new UnsupportedOperationException(
          reason + " for " + name + " with " + inputType.catalogString());
    }
    String className = candidates.get(0);
    return instantiate(className)
        .orElseThrow(
            () -> new UnsupportedOperationException(className + " is not an UnboundFunction"))
        .bind(inputType);
  }

  static Optional<UnboundFunction> instantiate(String className) {
    try {
      ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
      Object instance =
          Class.forName(className, true, classLoader).getDeclaredConstructor().newInstance();
      return instance instanceof UnboundFunction
          ? Optional.of((UnboundFunction) instance)
          : Optional.empty();
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException("Failed to instantiate function class: " + className, e);
    }
  }

  private static boolean hasDefault(FunctionParam parameter) {
    return parameter.defaultValue() != null
        && parameter.defaultValue() != Column.DEFAULT_VALUE_NOT_SET;
  }

  private static boolean matches(List<DataType> signature, StructType inputType, boolean preserve) {
    if (signature.size() != inputType.size()) {
      return false;
    }
    for (int i = 0; i < signature.size(); i++) {
      // Comparing a candidate is not a SQL cast and must not emit Spark's cast warning.
      DataType expected =
          preserve
              ? signature.get(i)
              : CharVarcharUtils.replaceCharVarcharWithString(signature.get(i));
      if (!expected.sameType(inputType.fields()[i].dataType())) {
        return false;
      }
    }
    return true;
  }
}
