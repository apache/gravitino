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
package org.apache.gravitino.ontology;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.gravitino.NameIdentifier;

/** Result of checking a replacement against live mappings. */
public record OntologyPreview(Map<NameIdentifier, String> conflicts, int hiddenConflictCount) {

  /** Takes a snapshot of the visible conflicts. */
  public OntologyPreview {
    conflicts = ImmutableMap.copyOf(conflicts);
    Preconditions.checkArgument(hiddenConflictCount >= 0, "Negative hidden conflict count");
  }

  /**
   * @return Whether all mappings, including restricted ones, are compatible.
   */
  public boolean compatible() {
    return conflicts.isEmpty() && hiddenConflictCount == 0;
  }
}
