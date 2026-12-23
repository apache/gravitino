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

| Field                    | Required | Default           | Description                                                                                            |
| ------------------------ | -------- | ----------------- | ------------------------------------------------------------------------------------------------------ |
| `targetFileSizeBytes`    | No       | `134217728`       | Compaction target file size in bytes. Must be `> 0`. New policies persist this value.                   |
| `tolerance`              | No       | `0.15`            | Allowed size deviation as a fraction of `targetFileSizeBytes`. Must be between `0` and `1`.            |
| `minDataFileMse`         | No       | derived           | Derived as `(targetFileSizeBytes * tolerance)^2`. Accepted for compatibility with older stored policies. |
| `minDeleteFileNumber`    | No       | `1`               | Minimum threshold for metric `custom-delete-file-number`. Must be `>= 0`.                              |
| `dataFileMseWeight`      | No       | `1`               | Score weight of `custom-data-file-mse`. Must be `>= 0`.                                                |
| `deleteFileNumberWeight` | No       | `100`             | Score weight of `custom-delete-file-number`. Must be `>= 0`.                                           |
| `maxPartitionNum`        | No       | `50`              | Maximum number of partitions selected by optimizer. Must be `> 0`.                                     |
| `rewriteStrategy`        | No       | `binpack`         | Iceberg `rewrite_data_files` top-level `strategy`. Supported values: `binpack`, `sort`.                |
| `sortOrder`              | No       | `""`              | Iceberg `rewrite_data_files` top-level `sort_order`. Required for `sort`; must be empty for `binpack`. |
| `rewriteOptions`         | No       | see below         | Iceberg `rewrite_data_files` `options` map entries, expanded as `job.options.*` rules.                 |

When `rewriteOptions` omits `delete-file-threshold` (including an empty map), Gravitino fills
`delete-file-threshold = 1` so delete-based triggers rewrite data files that have matching delete
files. Explicit values are kept as provided.

New policies also fill `rewriteOptions.target-file-size-bytes` from `targetFileSizeBytes`. If both
are set, they must be equal. `builtin-iceberg-rewrite-data-files` and
`builtin-iceberg-update-stats` both receive this map as job `options`. Update-stats reads
`target-file-size-bytes` from that bag when computing `custom-data-file-mse`.

`rewriteStrategy` and `sortOrder` are **not** part of `rewriteOptions`. Iceberg treats them as procedure
parameters separate from the `options` map.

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

- `trigger-expr=(custom-data-file-mse >= minDataFileMse && custom-file-number >= minInputFiles) || custom-delete-file-number >= minDeleteFileNumber`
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

Policies persisted before these fields existed may still contain only `minDataFileMse`. Those
rows keep the stored threshold.

### Trigger Behavior

The trigger expression uses `>=`.

The MSE branch also requires `custom-file-number >= minInputFiles`.
`minInputFiles` defaults to 5, matching Iceberg `rewrite_data_files`.
When `rewriteOptions` sets `min-input-files`, that value is used instead.
Tables that already compacted below this file count stay out of the MSE trigger, so later cycles skip a no-op rewrite.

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
`delete-file-threshold = 1` and `target-file-size-bytes = 134217728` defaults):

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
operations and the [Table maintenance service walkthrough](./table-maintenance-service/optimizer.md#step-4-configure-a-compaction-policy-through-a-tag)
for a complete REST example.
