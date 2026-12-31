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
package org.apache.gravitino.catalog;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import org.apache.gravitino.NameIdentifier;

/**
 * The metalake, catalog or schema that the current thread is dropping. MANAGED filesets within it
 * do not stop each other from being dropped. An EXTERNAL fileset within it still stops the drop of
 * data it uses, unless the whole metalake is being dropped.
 *
 * <p>The scope is held per thread, so it covers the drops that the cascading drop makes on the same
 * thread. The outermost scope wins: a catalog or schema dropped as part of a larger drop does not
 * narrow it. Use with try-with-resources.
 */
public final class FilesetDropScope implements AutoCloseable {

  private static final ThreadLocal<State> CURRENT = new ThreadLocal<>();

  private final boolean outermost;

  private FilesetDropScope(boolean outermost) {
    this.outermost = outermost;
  }

  /**
   * Enters the scope of a drop, unless the thread is already in one.
   *
   * @param container the identifier of the metalake, catalog or schema being dropped
   * @return the handle that leaves the scope when closed
   */
  public static FilesetDropScope enter(NameIdentifier container) {
    boolean outermost = CURRENT.get() == null;
    if (outermost) {
      CURRENT.set(new State(container));
    }
    return new FilesetDropScope(outermost);
  }

  /**
   * Returns the scope of the drop that includes an object.
   *
   * @param ident the identifier of the object being dropped
   * @return the scope, or empty if the thread is not dropping anything that includes the object
   */
  public static Optional<NameIdentifier> enclosing(NameIdentifier ident) {
    return Optional.ofNullable(CURRENT.get())
        .map(state -> state.container)
        .filter(scope -> isWithin(ident, scope));
  }

  /**
   * Returns whether an object is the container or inside it.
   *
   * @param ident the identifier of the object
   * @param container the identifier of a metalake, catalog or schema
   * @return true if the object is within the container
   */
  public static boolean isWithin(NameIdentifier ident, NameIdentifier container) {
    String[] outer = levels(container);
    String[] inner = levels(ident);
    return inner.length >= outer.length
        && Arrays.equals(inner, 0, outer.length, outer, 0, outer.length);
  }

  /**
   * Records that the pre-check of a drop passed. It is kept only if the pre-check covered exactly
   * the scope of the thread.
   *
   * @param container the container that was pre-checked
   * @param rowId the greatest location row ID before the pre-check read any location
   * @param filesetIds the filesets whose locations were compared with the ones that could refuse
   *     the drop
   */
  static void recordPreCheck(NameIdentifier container, long rowId, Set<Long> filesetIds) {
    State state = CURRENT.get();
    if (state != null && state.container.equals(container)) {
      state.checkedRowId = rowId;
      state.checkedFilesetIds = filesetIds;
    }
  }

  /**
   * Returns the location row ID up to which the locations of a fileset were already compared by the
   * pre-check of the current drop.
   *
   * @param filesetId the fileset ID
   * @return the row ID, or empty if the pre-check did not compare the fileset
   */
  static OptionalLong checkedRowId(long filesetId) {
    State state = CURRENT.get();
    return state != null && state.checkedFilesetIds.contains(filesetId)
        ? OptionalLong.of(state.checkedRowId)
        : OptionalLong.empty();
  }

  @Override
  public void close() {
    if (outermost) {
      CURRENT.remove();
    }
  }

  private static String[] levels(NameIdentifier ident) {
    String[] namespace = ident.namespace().levels();
    String[] levels = Arrays.copyOf(namespace, namespace.length + 1);
    levels[namespace.length] = ident.name();
    return levels;
  }

  private static final class State {

    private final NameIdentifier container;

    private long checkedRowId;

    private Set<Long> checkedFilesetIds = Collections.emptySet();

    private State(NameIdentifier container) {
      this.container = container;
    }
  }
}
