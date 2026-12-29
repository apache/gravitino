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
package org.apache.gravitino.classification;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.security.Principal;
import java.time.Instant;
import java.util.List;
import org.apache.gravitino.MetadataObjects;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.authorization.GravitinoAuthorizer;
import org.apache.gravitino.catalog.TableDispatcher;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.tag.TagDispatcher;
import org.junit.jupiter.api.Test;

public class TestColumnTagFindingService {

  @Test
  public void testIdempotentReplayDoesNotDuplicateOrUndoRejection() {
    ColumnTagFindingService service = new ColumnTagFindingService();
    GravitinoAuthorizer allowAll = mock(GravitinoAuthorizer.class);
    when(allowAll.isOwner(any(), any(), any(), any())).thenReturn(true);
    Principal reviewer = () -> "steward";

    NameIdentifier src = NameIdentifier.of("c1", "s1", "users");
    NameIdentifier dst = NameIdentifier.of("c1", "s2", "users_copy");
    Instant t1 = Instant.parse("2026-12-29T01:00:00Z");

    ColumnTagFinding first =
        service.submitFinding("m1", src, "email", dst, "user_email", "pii", "run-1", t1);
    ColumnTagFinding replay =
        service.submitFinding("m1", src, "email", dst, "user_email", "pii", "run-2", t1);
    assertEquals(first.findingId(), replay.findingId());
    assertEquals(1, service.listFindings("m1", null, allowAll, reviewer).size());

    // Reject finding, then replay event -> rejection must NOT be undone
    service.rejectFinding("m1", first.findingId(), "steward", allowAll, reviewer);
    ColumnTagFinding afterReplay =
        service.submitFinding("m1", src, "email", dst, "user_email", "pii", "run-3", t1);
    assertEquals(FindingStatus.REJECTED, afterReplay.status());
    assertEquals(1, service.listFindings("m1", null, allowAll, reviewer).size());
  }

  @Test
  public void testAcceptRechecksFieldIdentityAndRestrictsVisibility() {
    ColumnTagFindingService service = new ColumnTagFindingService();
    GravitinoAuthorizer allowAll = mock(GravitinoAuthorizer.class);
    when(allowAll.isOwner(any(), any(), any(), any())).thenReturn(true);
    GravitinoAuthorizer denyAll = mock(GravitinoAuthorizer.class);
    when(denyAll.isOwner(any(), any(), any(), any())).thenReturn(false);
    when(denyAll.authorize(any(), any(), any(), any(), any())).thenReturn(false);

    Principal reviewer = () -> "steward";
    Principal unauthorized = () -> "viewer";

    NameIdentifier src = NameIdentifier.of("c1", "s1", "users");
    NameIdentifier dst = NameIdentifier.of("c1", "s2", "users_copy");
    ColumnTagFinding finding =
        service.submitFinding(
            "m1", src, "ssn", dst, "tax_id", "pii", "run-1", Instant.parse("2026-12-29T01:00:00Z"));

    // Unauthorized user cannot list or review findings
    assertThrows(
        ForbiddenException.class, () -> service.listFindings("m1", null, denyAll, unauthorized));

    TableDispatcher tables = mock(TableDispatcher.class);
    TagDispatcher tags = mock(TagDispatcher.class);

    // If destination column was dropped, acceptance must fail
    Table missingColTable = mock(Table.class);
    when(missingColTable.columns())
        .thenReturn(new Column[] {Column.of("other_col", Types.StringType.get())});
    when(tables.loadTable(NameIdentifier.of("m1", "c1", "s2", "users_copy")))
        .thenReturn(missingColTable);

    assertThrows(
        IllegalStateException.class,
        () ->
            service.acceptFinding(
                "m1", finding.findingId(), "steward", tables, tags, allowAll, reviewer));

    // When destination column exists, acceptance associates only the suggested tag
    Table validTable = mock(Table.class);
    when(validTable.columns())
        .thenReturn(new Column[] {Column.of("tax_id", Types.StringType.get())});
    when(tables.loadTable(NameIdentifier.of("m1", "c1", "s2", "users_copy")))
        .thenReturn(validTable);

    ColumnTagFinding accepted =
        service.acceptFinding(
            "m1", finding.findingId(), "steward", tables, tags, allowAll, reviewer);
    assertEquals(FindingStatus.ACCEPTED, accepted.status());
    verify(tags)
        .associateTagsForMetadataObject(
            "m1",
            MetadataObjects.of(
                List.of("c1", "s2", "users_copy", "tax_id"),
                org.apache.gravitino.MetadataObject.Type.COLUMN),
            new String[] {"pii"},
            new String[0]);
  }
}
