---
title: "Iceberg Compaction Policy"
slug: "/iceberg-compaction-policy"
date: 2026-03-05
keyword: "iceberg, compaction, policy, optimizer, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Overview

`system_iceberg_compaction` is a built-in policy type used by the optimizer to generate compaction strategies and job contexts for Iceberg tables.

The optimizer treats `CATALOG`, `SCHEMA`, and `TABLE` as the applicable object types for this
policy. That list is not an association reject list: associating a policy does not check
`supportedObjectTypes`, and object policy lookup does not filter by it. Consumers decide whether
the policy type applies to the object they are processing. See
[Policies](./policies.md) and the OpenAPI description of `supportedObjectTypes`.

## Policy Content

The typed content for `system_iceberg_compaction` supports the following fields:

| Field                    | Required | Default     | Description                                                                                                            |
| ------------------------ | -------- | ----------- | ---------------------------------------------------------------------------------------------------------------------- |
| `targetFileSizeBytes`    | No       | `134217728` | Compaction target file size in bytes. Must be `> 0`.                                                                   |
| `tolerance`              | No       | `0.15`      | Allowed size deviation as a fraction of `targetFileSizeBytes`. Must be between `0` and `1`.                            |
| `minDeleteFileNumber`    | No       | `1`         | Minimum threshold for metric `custom-delete-file-number`. Must be `>= 0`.                                              |
| `dataFileMseWeight`      | No       | `1`         | Score weight of `custom-data-file-mse`. Must be `>= 0`.                                                                |
| `deleteFileNumberWeight` | No       | `100`       | Score weight of `custom-delete-file-number`. Must be `>= 0`.                                                           |
| `maxPartitionNum`        | No       | `50`        | Maximum number of partitions selected by optimizer. Must be `> 0`.                                                     |
| `rewriteStrategy`        | No       | `binpack`   | Iceberg `rewrite_data_files` top-level `strategy`. Supported values: `binpack`, `sort`.                                |
| `sortOrder`              | No       | `""`        | Iceberg `rewrite_data_files` top-level `sort_order`. Required for `sort`; must be empty for `binpack`.                 |
| `rewriteOptions`         | No       | see below   | Iceberg `rewrite_data_files` `options`. `min-input-files` must be `>= 2`. `rewrite-all=true` sets `trigger-expr=true`. |

When `rewriteOptions` omits `delete-file-threshold` (including an empty map), Gravitino fills
`delete-file-threshold = 1` so delete-based triggers rewrite data files that have matching delete
files. When `rewriteOptions` omits `remove-dangling-deletes`, Gravitino fills
`remove-dangling-deletes = true` so the rewrite also removes position-delete files that no longer
match any live data file. Those dangling delete files would otherwise still count toward
`custom-delete-file-number`, and the table would stay due after a successful compaction.
Explicit values are kept as provided.

Gravitino fills `rewriteOptions.target-file-size-bytes` from `targetFileSizeBytes`. If both
are set, they must be equal. `builtin-iceberg-rewrite-data-files` and
`builtin-iceberg-update-stats` both receive this map as job `options`. Update-stats reads
`target-file-size-bytes`, `min-file-size-bytes`, and `max-file-size-bytes` from that bag when
computing `custom-data-file-mse` and the rewrite-eligible file metrics.

Save rejects rewrite options that Iceberg would refuse on every run. `delete-ratio-threshold` must
be greater than `0` and at most `1`. File sizes must satisfy `min < target < max`, where omitted
`min-file-size-bytes` and `max-file-size-bytes` use Iceberg's 75% and 180% defaults of
`targetFileSizeBytes`. To set a `min-file-size-bytes` or `max-file-size-bytes` that does not fit the
default 128 MiB target, set `targetFileSizeBytes` as well.

`rewriteStrategy` and `sortOrder` are **not** part of `rewriteOptions`. Iceberg treats them as procedure
parameters separate from the `options` map.

Typed compaction fields and the procedure names `strategy`, `sort_order`, `options`, and
`where_clause` belong on content, not in `jobOptions` or `updaterOptions`. Nested
`rewriteOptions` keys such as `delete-file-threshold` are Iceberg rewrite options and are not
reserved option-bag keys. See [Table Maintenance Service](./table-maintenance-service/service.md)
for `jobOptions` rules.

## Upgrade from Gravitino 2.0

Gravitino 2.0 persisted `system_iceberg_compaction` content with `minDataFileMse`.
This release stores `targetFileSizeBytes` and `tolerance`, and derives `minDataFileMse` from those fields.
Stored `minDataFileMse` is ignored on read.
A policy that omits `targetFileSizeBytes` loads with the default 128 MiB target.
If that policy also stored a different `rewriteOptions.target-file-size-bytes`, the load fails because the two values must be equal.
After upgrading, recreate each existing compaction policy with the intended `targetFileSizeBytes` and `tolerance`, then restore its tag associations.

## Generated Rules and Properties

Typed content fields on CREATE/GET are the REST payload. The optimizer (and other consumers)
derive stable properties and evaluation rules from those fields. The derived keys below are
**not** serialized as `strategy.type`, `trigger-expr`, or `job.options.*` entries on the policy
REST `content` object.

After a GET (or create) through the Java or Python client, inspect them with
`policy.content().properties()` and `policy.content().rules()` (for example
`metalake.getPolicy(name).content().rules()`).

Derived properties:

- `strategy.type=iceberg-data-compaction`
- `job.template-name=builtin-iceberg-rewrite-data-files`

Derived rules:

- `trigger-expr=(custom-data-file-mse >= minDataFileMse && (custom-rewrite-file-number >= minInputFiles || custom-rewrite-total-size > targetFileSizeBytes)) || custom-delete-file-number >= minDeleteFileNumber`
- `trigger-expr=true` when `rewriteOptions.rewrite-all` is `true`
- `minInputFiles=<min-input-files or 5>`
- `score-expr=custom-data-file-mse * dataFileMseWeight + custom-delete-file-number * deleteFileNumberWeight`
- `max-partition-num=<maxPartitionNum>`
- `rewriteStrategy=<rewriteStrategy>`
- `sortOrder=<sortOrder>`
- `job.options.<key>=<value>` for each rewrite option

## Parameter Tuning Guide

### Metric Unit and Threshold Formula

`custom-data-file-mse` is expected to be in `byte^2`.

Set `targetFileSizeBytes` and `tolerance`. Gravitino derives the trigger threshold:

`minDataFileMse = (long) ((targetFileSizeBytes * tolerance)^2)`

Recommended `tolerance` range: `0.1` to `0.2`.

Default values use:

- `targetFileSizeBytes = 134217728` (128 MiB)
- `tolerance = 0.15`
- derived `minDataFileMse = 405323966463344`

`minDataFileMse` is an internal trigger threshold. It is not a policy content field.

### Trigger Behavior

The trigger expression uses `>=` for the MSE, rewrite-file-count, and delete-file thresholds.
The rewrite-total-size check uses `>`.

The MSE branch counts only data files Iceberg `rewrite_data_files` would select by size:
files smaller than `min-file-size-bytes` or larger than `max-file-size-bytes`. Those defaults
are `0.75` and `1.8` times `targetFileSizeBytes`. `custom-data-file-number`,
`custom-data-total-size`, `custom-data-small-number`, and `custom-data-avg-size` remain inventory
metrics and do not drive the default trigger.
The MSE branch fires when `custom-rewrite-file-number >= minInputFiles`,
or when `custom-rewrite-total-size > targetFileSizeBytes` so a small rewrite-eligible group
can still compact once the combined rewrite size already exceeds the target.
`minInputFiles` defaults to 5, matching Iceberg `rewrite_data_files`.
When `rewriteOptions` sets `min-input-files`, that value is used instead.
`min-input-files` must be at least `2`. Iceberg still requires more than one file in a rewrite
group, so `1` cannot produce a compaction rewrite.
Tables whose remaining rewrite-eligible files stay below this file count and target size
leave the MSE trigger, so later cycles skip a no-op rewrite.
Files with matching deletes still compact through the delete-file branch.

When `rewriteOptions.rewrite-all` is `true`, the generated `trigger-expr` is `true`, so compaction
runs even if the table is below the MSE, file-count, size, and delete-file thresholds.
The optimizer ignores the score and rewrites the whole table.

Unpartitioned tables evaluate `trigger-expr` against table-level statistics.
Partitioned tables evaluate each partition separately and fire when any partition matches.
The optimizer then selects up to `maxPartitionNum` matching partitions for rewrite.
TMS re-evaluates the same trigger in the Spark job and rewrites only the matching partitions.
That rewrite uses the same partition `where` helper as `builtin-iceberg-rewrite-data-files`.
A caller-supplied `where` keeps that predicate.
`rewrite-all=true` rewrites the whole table and does not use the score to skip the job.

The default trigger needs `custom-rewrite-file-number` and `custom-rewrite-total-size`. After
upgrading, re-run `builtin-iceberg-update-stats` so those statistics are present. If they are
missing, the compaction trigger skips, including the delete-file branch.

- Set `minDeleteFileNumber = 1` to trigger when at least one delete file exists.
- Set `minDeleteFileNumber > 1` to reduce compaction frequency for delete files.

### Score Weights

Score is computed as:

`custom-data-file-mse * dataFileMseWeight + custom-delete-file-number * deleteFileNumberWeight`

- Keep `dataFileMseWeight = 1` as baseline.
- Increase `deleteFileNumberWeight` if you want partitions with more delete files to be prioritized.
- Keep both weights non-negative.

### Recommended Defaults for Production Start

- `targetFileSizeBytes = 134217728`
- `tolerance = 0.15`
- derived `minDataFileMse = 405323966463344`
- `minDeleteFileNumber = 1`
- `dataFileMseWeight = 1`
- `deleteFileNumberWeight = 100`
- `maxPartitionNum = 50`

Recommended additional `rewriteOptions` for production start (beyond the built-in
`delete-file-threshold = 1`, `remove-dangling-deletes = true`, and
`target-file-size-bytes = 134217728` defaults):

- `min-input-files = 5`

### Rewrite Strategy and Sort Order

Use `rewriteStrategy = sort` with a non-empty `sortOrder` when compaction should rewrite files with
Iceberg sort or z-order, for example:

- `rewriteStrategy = sort`
- `sortOrder = zorder(c1,c2)`
- `sortOrder = id DESC NULLS LAST`

Keep the defaults (`binpack` and empty `sortOrder`) for size-based binpack compaction.

## Policy Examples

<Tabs groupId='language' queryString>
<TabItem value="shell" label="Shell">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "iceberg_compaction_default",
    "comment": "Built-in iceberg compaction policy",
    "policyType": "system_iceberg_compaction",
    "enabled": true,
    "content": {}
  }' \
  http://localhost:8090/api/metalakes/test/policies
```

</TabItem>
<TabItem value="java" label="Java">

```java
GravitinoClient client = ...;

PolicyContent content = PolicyContents.icebergDataCompaction();

Policy policy =
    client.createPolicy(
        "iceberg_compaction_default",
        "system_iceberg_compaction",
        "Built-in iceberg compaction policy",
        true,
        content);
```

</TabItem>
</Tabs>

## Apply the Policy Through a Tag

After creating the policy, create or reuse a tag, associate the policy with that tag using the
`ALL_VALUES` selector, and assign the tag to a table or one of its ancestors. The optimizer reads
the table's derived policies to evaluate strategy triggering and job submission context. See
[Manage Policies](./manage-policies-in-gravitino.md#policy-to-tag-associations) for association
operations and the [Table maintenance service walkthrough](./table-maintenance-service/optimizer.md#compaction)
for a complete REST example.
