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
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.spark.sql.connector.catalog.functions.BoundFunction;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;

/** Binds a registered Spark Java overload once the analyzer has the SQL argument types. */
final class SparkFunctionOverloads implements UnboundFunction {
  private final String name;
  private final ListMultimap<Integer, String> byArity = ArrayListMultimap.create();
  private final ListMultimap<List<DataType>, String> signatures = ArrayListMultimap.create();

  SparkFunctionOverloads(String name, Map<FunctionDefinition, String> implementations) {
    this.name = name;
    SparkTypeConverter converter = new SparkTypeConverter();
    implementations.forEach(
        (definition, className) -> byArity.put(definition.parameters().length, className));
    implementations.forEach(
        (definition, className) -> {
          if (byArity.get(definition.parameters().length).size() > 1) {
            try {
              List<DataType> signature =
                  Arrays.stream(definition.parameters())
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
      candidates =
          signatures.entries().stream()
              .filter(entry -> matches(entry.getKey(), inputType))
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

  private static boolean matches(List<DataType> signature, StructType inputType) {
    if (signature.size() != inputType.size()) {
      return false;
    }
    for (int i = 0; i < signature.size(); i++) {
      if (!signature.get(i).sameType(inputType.fields()[i].dataType())) {
        return false;
      }
    }
    return true;
  }
}
