<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to you under the Apache License, Version 2.0
(the "License"). You may not use this file except in compliance with
the License. You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Check a daily Iceberg partition on demand

Call `IcebergPartitionCheck.check` from Java with the maintenance jobs module
and Iceberg on the classpath. This example uses an initialized Iceberg
`Catalog`. Orders for March 7 are due by 6 AM the following day in New York,
with a minimum of 100 live rows.

```java
import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.OptionalLong;
import org.apache.gravitino.maintenance.jobs.iceberg.IcebergPartitionCheck;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;

class OrdersCheck {
  static void check(Catalog catalog) {
    LocalDate day = LocalDate.of(2026, 3, 7);
    IcebergPartitionCheck.Result result =
        IcebergPartitionCheck.check(
            () -> catalog.loadTable(TableIdentifier.of("sales", "orders")),
            "order_date",
            day,
            day.plusDays(1).atTime(6, 0).atZone(ZoneId.of("America/New_York")),
            OptionalLong.of(100),
            Clock.systemUTC());
    System.out.printf("%s %s %s%n", result.observedAt(), result.arrival(), result.rowCount());
  }
}
```

Pass the source column of an identity date partition or a day transform.
The time zone sets the deadline. Iceberg determines the partition day.
Use `OptionalLong.empty()` to skip the count check (`NOT_REQUESTED`).

| Arrival | Meaning at observation time |
| --- | --- |
| `ARRIVED` | The current snapshot contains a data file for the requested day. |
| `PENDING` | No matching files were found and the deadline is still ahead. |
| `MISSED_DEADLINE` | No matching files were found at or after the deadline. |
| `UNKNOWN` | The lookup failed or the partition evidence was inconclusive. |

The count is `SATISFIED` or `BELOW_MINIMUM` when the files provide a reliable
live row count. It is `UNKNOWN` when evidence is missing, matching delete
files could affect the count, or older partition layouts make it ambiguous.

Run the check again after a late delivery to see recovery. The observation
time records when the check started. It cannot establish the first arrival
time or prove that ingestion finished. Rewriting files for another day
cannot satisfy the check.
