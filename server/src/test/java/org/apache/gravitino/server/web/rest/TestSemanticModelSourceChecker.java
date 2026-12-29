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
package org.apache.gravitino.server.web.rest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.gravitino.Entity;
import org.apache.gravitino.MetadataObject;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.catalog.ViewDispatcher;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelSource;
import org.apache.gravitino.semantic.SemanticModelSourceCheckResult;
import org.apache.gravitino.semantic.SourceReferenceStatus;
import org.junit.jupiter.api.Test;

public class TestSemanticModelSourceChecker {

  @Test
  public void testMatchedAndSameNameReplacementAndMissing() {
    TableDispatcher tables = mock(TableDispatcher.class);
    ViewDispatcher views = mock(ViewDispatcher.class);
    GravitinoAuthorizer allowAll = mock(GravitinoAuthorizer.class);
    when(allowAll.authorize(any(), any(), any(), any(), any())).thenReturn(true);

    Table matchedTable = mock(Table.class);
    when(matchedTable.properties())
        .thenReturn(Map.of(StringIdentifier.ID_KEY, StringIdentifier.fromId(101L).toString()));
    when(tables.loadTable(NameIdentifier.of("m1", "c1", "s1", "t_matched")))
        .thenReturn(matchedTable);

    Table replacedTable = mock(Table.class);
    when(replacedTable.properties())
        .thenReturn(Map.of(StringIdentifier.ID_KEY, StringIdentifier.fromId(999L).toString()));
    when(tables.loadTable(NameIdentifier.of("m1", "c1", "s1", "t_replaced")))
        .thenReturn(replacedTable);

    when(tables.loadTable(NameIdentifier.of("m1", "c1", "s1", "t_missing")))
        .thenThrow(new NoSuchTableException("missing"));

    SemanticModel model =
        mockModel(
            List.of(
                mockDataset("ds_matched", NameIdentifier.of("c1", "s1", "t_matched")),
                mockDataset("ds_replaced", NameIdentifier.of("c1", "s1", "t_replaced")),
                mockDataset("ds_missing", NameIdentifier.of("c1", "s1", "t_missing"))));

    List<SemanticModelSource> bindings =
        List.of(
            new SemanticModelSource("ds_matched", Entity.EntityType.TABLE, 101L),
            new SemanticModelSource("ds_replaced", Entity.EntityType.TABLE, 202L),
            new SemanticModelSource("ds_missing", Entity.EntityType.TABLE, 303L));

    SemanticModelSourceChecker checker =
        new SemanticModelSourceChecker(
            tables, views, () -> allowAll, ident -> bindings, (type, id) -> Optional.empty());

    SemanticModelSourceCheckResult result =
        checker.check("m1", NameIdentifier.of("m1", "c1", "s1", "sm1"), model);

    assertFalse(result.healthy());
    assertEquals(3, result.datasetResults().size());
    assertEquals(SourceReferenceStatus.MATCHED, result.datasetResults().get(0).status());
    assertEquals(SourceReferenceStatus.REPLACED, result.datasetResults().get(1).status());
    assertEquals(SourceReferenceStatus.MISSING, result.datasetResults().get(2).status());
  }

  @Test
  public void testRenamedWithAndWithoutPermission() {
    TableDispatcher tables = mock(TableDispatcher.class);
    ViewDispatcher views = mock(ViewDispatcher.class);
    GravitinoAuthorizer auth = mock(GravitinoAuthorizer.class);

    NameIdentifier oldFull = NameIdentifier.of("m1", "c1", "s1", "t_old");
    NameIdentifier newFull = NameIdentifier.of("m1", "c1", "s1", "t_new");
    when(tables.loadTable(oldFull)).thenThrow(new NoSuchTableException("renamed"));

    // Caller can access oldFull and newFull
    when(auth.authorize(any(), any(), any(), any(), any())).thenReturn(true);

    SemanticModel model =
        mockModel(List.of(mockDataset("ds_renamed", NameIdentifier.of("c1", "s1", "t_old"))));
    List<SemanticModelSource> bindings =
        List.of(new SemanticModelSource("ds_renamed", Entity.EntityType.TABLE, 505L));

    SemanticModelSourceChecker checkerWithPerm =
        new SemanticModelSourceChecker(
            tables,
            views,
            () -> auth,
            ident -> bindings,
            (type, id) ->
                id == 505L && type == MetadataObject.Type.TABLE
                    ? Optional.of(newFull)
                    : Optional.empty());

    SemanticModelSourceCheckResult res1 =
        checkerWithPerm.check("m1", NameIdentifier.of("m1", "c1", "s1", "sm1"), model);
    assertEquals(SourceReferenceStatus.RENAMED, res1.datasetResults().get(0).status());
    assertEquals(
        Optional.of(NameIdentifier.of("c1", "s1", "t_new")),
        res1.datasetResults().get(0).currentResolvedName());

    // Caller has USE_CATALOG, USE_SCHEMA, and SELECT_TABLE on t_old only (not on t_new) -> must
    // not leak new name
    GravitinoAuthorizer restrictedAuth = mock(GravitinoAuthorizer.class);
    when(restrictedAuth.authorize(any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              MetadataObject obj = inv.getArgument(2);
              org.apache.gravitino.authorization.Privilege.Name priv = inv.getArgument(3);
              if (priv == org.apache.gravitino.authorization.Privilege.Name.USE_CATALOG
                  && "c1".equals(obj.fullName())) {
                return true;
              }
              if (priv == org.apache.gravitino.authorization.Privilege.Name.USE_SCHEMA
                  && "c1.s1".equals(obj.fullName())) {
                return true;
              }
              return priv == org.apache.gravitino.authorization.Privilege.Name.SELECT_TABLE
                  && "c1.s1.t_old".equals(obj.fullName());
            });

    SemanticModelSourceChecker checkerNoPerm =
        new SemanticModelSourceChecker(
            tables,
            views,
            () -> restrictedAuth,
            ident -> bindings,
            (type, id) ->
                id == 505L && type == MetadataObject.Type.TABLE
                    ? Optional.of(newFull)
                    : Optional.empty());

    SemanticModelSourceCheckResult res2 =
        checkerNoPerm.check("m1", NameIdentifier.of("m1", "c1", "s1", "sm1"), model);
    assertEquals(SourceReferenceStatus.UNKNOWN, res2.datasetResults().get(0).status());
    assertTrue(res2.datasetResults().get(0).currentResolvedName().isEmpty());
  }

  @Test
  public void testLegacyModelWithoutBindingsAndInaccessibleSource() {
    TableDispatcher tables = mock(TableDispatcher.class);
    ViewDispatcher views = mock(ViewDispatcher.class);
    GravitinoAuthorizer denyAll = mock(GravitinoAuthorizer.class);
    when(denyAll.authorize(any(), any(), any(), any(), any())).thenReturn(false);

    SemanticModel model =
        mockModel(
            List.of(
                mockDataset("ds_legacy", NameIdentifier.of("c1", "s1", "t_legacy")),
                mockDataset("ds_denied", NameIdentifier.of("c1", "s1", "t_denied"))));

    List<SemanticModelSource> bindings =
        List.of(new SemanticModelSource("ds_denied", Entity.EntityType.TABLE, 777L));

    SemanticModelSourceChecker checker =
        new SemanticModelSourceChecker(
            tables, views, () -> denyAll, ident -> bindings, (type, id) -> Optional.empty());

    SemanticModelSourceCheckResult result =
        checker.check("m1", NameIdentifier.of("m1", "c1", "s1", "sm1"), model);

    assertFalse(result.healthy());
    assertEquals(SourceReferenceStatus.UNKNOWN, result.datasetResults().get(0).status());
    assertEquals(SourceReferenceStatus.UNKNOWN, result.datasetResults().get(1).status());
  }

  private static SemanticModel mockModel(List<Dataset> datasets) {
    SemanticModel model = mock(SemanticModel.class);
    SemanticModelDefinition def = mock(SemanticModelDefinition.class);
    when(def.datasets()).thenReturn(datasets.toArray(new Dataset[0]));
    when(model.definition()).thenReturn(def);
    when(model.revision()).thenReturn(1);
    return model;
  }

  private static Dataset mockDataset(String name, NameIdentifier source) {
    Dataset ds = mock(Dataset.class);
    when(ds.name()).thenReturn(name);
    when(ds.source()).thenReturn(source);
    return ds;
  }
}
