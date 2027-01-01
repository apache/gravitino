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
package org.apache.gravitino.tag;

import java.io.IOException;
import java.util.List;
import org.apache.gravitino.Entity;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.RelationalEntity;
import org.apache.gravitino.SupportsRelationOperations;

/**
 * Reads relations for batch tag and policy resolution. The default reads the entity store; a
 * preview can layer an unsaved change on top of it.
 */
@FunctionalInterface
public interface RelationReader {

  /**
   * Lists the relations of several source entities of one type.
   *
   * @param type the relation type
   * @param identifiers the source identifiers
   * @param identifierType the entity type of the sources
   * @return the relations
   * @throws IOException if reading fails
   */
  List<RelationalEntity<?>> read(
      SupportsRelationOperations.Type type,
      List<NameIdentifier> identifiers,
      Entity.EntityType identifierType)
      throws IOException;
}
