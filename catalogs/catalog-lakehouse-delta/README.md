<!--
Licensed to the Apache Software Foundation (ASF) under one or more contributor
license agreements. See the NOTICE file distributed with this work for additional
information regarding copyright ownership. The ASF licenses this file to you
under the Apache License, Version 2.0 (the "License"); you may not use this file
except in compliance with the License. You may obtain a copy of the License at
http://www.apache.org/licenses/LICENSE-2.0 . Unless required by applicable law
or agreed to in writing, software distributed under the License is distributed
on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
express or implied. See the License for the specific language governing
permissions and limitations under the License.
-->

# Delta Lake catalog

Create a relational catalog with provider `lakehouse-delta` and set its
`warehouse` property to an absolute URI such as `s3a://analytics/warehouse`.
Configure the server's Hadoop S3A credentials and endpoint through the
deployment's Hadoop configuration. Use a warehouse prefix dedicated to this
catalog and coordinate writers to each table according to the
[Delta storage configuration](https://docs.delta.io/delta-storage/).

For an existing schema named `sales`, POST this body to
`/api/metalakes/{metalake}/catalogs/{catalog}/schemas/sales/tables`.

```json
{
  "name": "events",
  "properties": {"external": "false"},
  "columns": [
    {"name": "id", "type": "long", "nullable": true},
    {"name": "region", "type": "string", "nullable": true}
  ],
  "partitioning": [{"strategy": "identity", "fieldName": ["region"]}]
}
```

The response includes the table location, `s3a://analytics/warehouse/sales/events`.
Creation writes the initial transaction in `_delta_log`. A Delta-enabled Spark
session can read the empty table by path and append the first Parquet data file.

```python
location = "s3a://analytics/warehouse/sales/events"
spark.createDataFrame([(1, "west")], "id long, region string").write.format(
    "delta").mode("append").save(location)
spark.read.format("delta").load(location).show()
```

If creation stops between the Delta commit and the Gravitino registration,
repeat the same create request before writing data. The provider verifies the
creation transaction, schema, partitions and version before registering the table.
A duplicate request for a registered table returns an already-exists error.

To register an existing Delta table, use `"external": "true"`, set the table
property `location` and provide an empty `columns` array. The provider reads
the schema and partitions from that table's log. Dropping an external
registration preserves its files. Managed-table alter, drop and purge are
outside the current provider's supported operations.

## Packaged integration test

Run `python3 src/test/python/test_packaged_delta.py /path/to/distribution`
from this module. The test starts an isolated server twice and uses a temporary
local warehouse by default. To exercise S3A, set `DELTA_TEST_WAREHOUSE` to a
fresh test prefix and supply S3A configuration to the server. With a
Delta-enabled PySpark environment, set `DELTA_TEST_SPARK=1` to append and
read a row after the server restarts. The test leaves remote objects in that
prefix for inspection.
