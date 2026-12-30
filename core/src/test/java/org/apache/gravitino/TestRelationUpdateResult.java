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
package org.apache.gravitino;

import java.util.ArrayList;
import java.util.List;
import org.apache.gravitino.meta.TagEntity;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** Tests explicit relation attribution and the compatibility contract for list-only stores. */
public class TestRelationUpdateResult {
  @Test
  void testUnknownAndKnownEmptyChanges() throws Exception {
    SupportsRelationOperations legacy =
        Mockito.mock(SupportsRelationOperations.class, Mockito.CALLS_REAL_METHODS);
    RelationUpdate update =
        RelationUpdate.of(
            SupportsRelationOperations.Type.TAG_METADATA_OBJECT_REL,
            NameIdentifier.of("lake", "catalog"),
            Entity.EntityType.CATALOG,
            new RelationEdgeTarget[0],
            new RelationEdgeTarget[0]);
    Mockito.doReturn(new ArrayList<TagEntity>()).when(legacy).updateEntityRelations(update);
    RelationUpdateResult<TagEntity> unknown = legacy.updateEntityRelationsWithResult(update);
    Assertions.assertTrue(unknown.addedTargets().isEmpty());
    Assertions.assertTrue(unknown.removedTargets().isEmpty());
    RelationUpdateResult<TagEntity> noOp =
        RelationUpdateResult.withChanges(
            List.of(), new RelationEdgeTarget[0], new RelationEdgeTarget[0]);
    Assertions.assertEquals(0, noOp.addedTargets().orElseThrow().length);
    Assertions.assertEquals(0, noOp.removedTargets().orElseThrow().length);
  }

  @Test
  void testCopiesSurviveDelegation() {
    TagEntity tag = Mockito.mock(TagEntity.class);
    List<TagEntity> entities = new ArrayList<>(List.of(tag));
    RelationEdgeTarget target =
        RelationEdgeTarget.of(NameIdentifier.of("lake", "tag"), Entity.EntityType.TAG, "risk");
    RelationEdgeTarget[] added = {target};
    RelationUpdateResult<TagEntity> result =
        RelationUpdateResult.withChanges(entities, added, new RelationEdgeTarget[0]);
    entities.clear();
    added[0] = null;
    result.addedTargets().orElseThrow()[0] = null;
    Assertions.assertEquals(List.of(tag), result.entities());
    Assertions.assertSame(target, result.addedTargets().orElseThrow()[0]);
    Assertions.assertThrows(UnsupportedOperationException.class, () -> result.entities().clear());
    RelationUpdateResult<TagEntity> forwarded =
        RelationUpdateResult.withChanges(
            new ArrayList<>(result.entities()),
            result.addedTargets().orElseThrow(),
            result.removedTargets().orElseThrow());
    Assertions.assertSame(target, forwarded.addedTargets().orElseThrow()[0]);
  }
}
