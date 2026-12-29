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
package org.apache.gravitino.lance.common.ops.gravitino;

import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.lance.namespace.errors.InvalidInputException;

/**
 * Utility identifier parser for Lance namespace/table string IDs.
 *
 * <p>A Lance identifier is a single string whose levels are joined by a delimiter, for example
 * {@code catalog$schema}. An empty string or the delimiter alone denotes the root namespace.
 */
public class ObjectIdentifier {

  private final List<String> levels;

  private ObjectIdentifier(List<String> levels) {
    this.levels = levels;
  }

  /**
   * Parses a Lance identifier.
   *
   * @param id the identifier, an empty string denotes the root namespace.
   * @param delimiterRegex the regular expression matching the level delimiter.
   * @return the parsed identifier.
   * @throws InvalidInputException if the delimiter matches an empty string or a level is empty
   */
  public static ObjectIdentifier of(String id, String delimiterRegex) {
    Preconditions.checkArgument(id != null, "Identifier cannot be null");
    Preconditions.checkArgument(
        StringUtils.isNotBlank(delimiterRegex), "Delimiter regex cannot be blank");

    Pattern delimiter = Pattern.compile(delimiterRegex);
    if (delimiter.matcher("").matches()) {
      throw new InvalidInputException("Delimiter cannot be empty", "", id);
    }
    if (id.isEmpty() || delimiter.matcher(id).matches()) {
      return new ObjectIdentifier(Collections.emptyList());
    }

    // Preserve trailing empty levels so malformed paths never resolve to a shorter identifier.
    List<String> levels = Arrays.asList(delimiter.split(id, -1));
    if (levels.contains("")) {
      throw new InvalidInputException("Identifier levels cannot be empty", "", id);
    }
    return new ObjectIdentifier(levels);
  }

  /**
   * Returns the number of levels in the identifier.
   *
   * @return the number of levels, {@code 0} for the root namespace.
   */
  public int levels() {
    return levels.size();
  }

  /**
   * Returns the level at the given position.
   *
   * @param index the zero-based position of the level.
   * @return the level name at the given position.
   */
  public String levelAtListPos(int index) {
    return levels.get(index);
  }

  /**
   * Returns the identifier levels as an immutable list.
   *
   * @return the identifier levels, from the outermost to the innermost.
   */
  public List<String> listStyleId() {
    return Collections.unmodifiableList(levels);
  }
}
