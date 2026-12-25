<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Design of Classification Findings in Gravitino

## Background

Gravitino can tag tables and columns, but a tag assignment only says that a tag applies. An external
classifier (for example a PII scanner) has two choices today, and both are poor:

1. **Apply tags directly.** A false positive takes effect immediately. Tags can drive tag-based
   access control, so a wrong guess can change who reads data. If a steward removes the tag, the
   next scan applies it again.
2. **Keep results outside Gravitino.** Stewards review them elsewhere, and the catalog has no record
   of where a tag came from or how fresh the scan is.

`tag_relation_meta` holds only the tag, the object, the value and audit information. It has no place
for a detector, a confidence, a scan time or a review decision.

---

## Goals

1. **Report**: A classifier can submit findings for tables and columns over REST. Submitting the
   same batch again changes nothing.
2. **Review**: A steward can list pending findings and accept or reject each one.
3. **Apply**: An accepted finding becomes an ordinary tag assignment, so existing tag lookup, search
   and policy consumers see it without changes.
4. **Durable decisions**: No later report changes a review decision.
5. **Provenance**: Each finding records detector, detector version, confidence, scan time, reviewer
   and review time.
6. **Visibility**: A caller never sees a finding on an object or tag they cannot see.

---

## Non-Goals

1. **Scanner runtime**: Scanning, sampling and scheduling belong to the classifier.
2. **Automatic acceptance**: Thresholds are left to a later version. A trusted classifier that has
   review permission can report and then accept.
3. **Raw evidence**: Findings store no sample values or free text, so they cannot leak PII.
4. **Scan history**: Only the latest report of a finding is kept. Changes are recorded in audit
   events.
5. **New taxonomy**: A classification is an existing tag, optionally with a tag value.
6. **Search and enforcement**: Covered by the metadata search and tag-based access control designs.

---

## Solution Investigations

| Approach | Pros | Cons | Decision |
|----------|------|------|----------|
| Classifier applies tags, provenance in tag `properties` | No new storage | Properties are global to a tag, and unreviewed guesses take effect | Rejected |
| Add review state and provenance to `tag_relation_meta` | One table for suggested and applied tags | Every reader, including authorization, must filter out unreviewed rows. One missed filter grants or denies access wrongly. Rejected rows must be kept in an assignment table | Rejected |
| Separate findings table; accepting writes a tag assignment (chosen) | Tag readers are unchanged, and unreviewed data cannot affect access | One new table and API | **Chosen** |

---

## Proposal

### Data model

A **finding** states that a detector believes a tag, with an optional value, applies to an object.
Its identity is `(object, tag, value)`. The detector is not part of the identity, so a rejection
holds for every detector and version.

New table `classification_finding_meta`:

| Column | Description |
|--------|-------------|
| `finding_id`, `metalake_id` | Identifiers |
| `metadata_object_id`, `metadata_object_type` | `TABLE` or `COLUMN` |
| `tag_id`, `tag_value` | The proposed classification; empty value means none |
| `state` | `PENDING`, `ACCEPTED` or `REJECTED` |
| `detector`, `detector_version` | Source of the latest report |
| `confidence` | Optional, 0 to 1 |
| `scanned_at` | Scan time of the latest report |
| `data_type` | Column type at the latest report, null for tables |
| `audit_info`, `deleted_at` | Reporter and reviewer with times; soft delete |

A unique key on `(metadata_object_id, metadata_object_type, tag_id, tag_value, deleted_at)` enforces
identity.

### Lifecycle

```
report ──> PENDING ──accept──> ACCEPTED ──> tag assignment written
              │                   ▲  │
              └──reject──> REJECTED  │
                              └──────┘   (a reviewer may change either decision)
```

| Event | Behavior |
|-------|----------|
| Same report again | No change |
| Newer `scannedAt` | Updates provenance only, never `state` |
| Older `scannedAt` | Ignored |
| Steward removes an accepted tag | Stays removed. The finding stays `ACCEPTED` with `applied: false` |
| Tag applied by hand, then reported | Reported as `PENDING` with `applied: true` |
| Two detectors, same tag and value | One finding, latest scan wins |
| Two detectors, different values | Two findings, each reviewed on its own |
| Column renamed through Gravitino | Finding follows the column ID |
| Column type changed | Decision kept, response has `typeChanged: true` |
| Object or tag deleted | Findings are deleted with it |

A column renamed or replaced directly in the source catalog gets a new column ID, as it does for
tags today. Its old findings are deleted and the next scan reports it again as `PENDING`.

### REST API

All paths are under `/api/metalakes/{metalake}`.

#### POST /findings

```json
{
  "detector": "acme-pii",
  "detectorVersion": "3.2",
  "scannedAt": "2026-12-22T10:00:00Z",
  "findings": [
    {
      "object": { "type": "column", "fullName": "hive.sales.customers.contact" },
      "tag": "pii",
      "value": "email",
      "confidence": 0.97
    }
  ]
}
```

**Response:** `200 OK` with the stored findings in request order, including `state`.

**Behavior:**

- Accepts 1 to 1000 findings in one transaction: all are stored or none are.
- `404` if an object or tag does not exist or is hidden from the caller.
- `400` for an unsupported object type, a value outside the tag's `allowedValues`, a confidence out
  of range, or a `scannedAt` in the future beyond clock skew.

#### GET /findings

Query parameters: `state`, `tag`, `objectType`, `object` (full name; a table includes its columns),
`limit` (1 to 100, default 20) and `pageToken`. Returns `findings` and `nextPageToken`. As in the
metadata search design, pages are filtered by authorization and may hold fewer than `limit` items.

Each finding returns the fields above plus `applied` and `typeChanged`, both computed when read.

#### POST /findings/review

```json
{
  "object": { "type": "column", "fullName": "hive.sales.customers.contact" },
  "tag": "pii",
  "value": "email",
  "decision": "ACCEPTED"
}
```

**Behavior:**

- `ACCEPTED` applies the tag value with the same authorization checks and dispatcher as the tag
  association API, so reviewing grants no extra authority and tag events are published. A value that
  is already assigned counts as success.
- `REJECTED` records the decision only. It never removes a tag, because removing one can change
  access. Use the tag association API for that.
- The tag is written before the state. If the second write fails the finding keeps its old state,
  and repeating the request completes it.
- `404` if the finding does not exist or is hidden. `409` if two reviews race.

### Authorization

| Operation | Required |
|-----------|----------|
| Report a finding | Same as applying that tag to that object |
| Review a finding | Same as applying that tag to that object |
| Read `PENDING` or `REJECTED` | Same as applying that tag to that object |
| Read `ACCEPTED` | Permission to view the object and the tag |

Unreviewed findings point at sensitive data that may not be protected yet, so only people who could
tag it see them.

### Implementation

```
Classifier ──POST /findings──> FindingOperations ──> FindingManager ──> classification_finding_meta
Steward ──POST /findings/review──> FindingOperations ──> FindingManager ──> TagDispatcher
```

- `FindingManager` in `core/` resolves names to entity IDs, the same way tag association does.
- Report and review publish events for the audit log.
- New table scripts for H2, MySQL and PostgreSQL, with upgrade scripts.

### User process

1. An admin creates the tag `pii` with allowed values such as `email` and `phone`, and lets the
   classifier's service user apply it.
2. The classifier scans and calls `POST /findings`.
3. A steward lists `GET /findings?state=PENDING` and reviews each result.
4. Users find accepted columns through the existing tag APIs and see provenance on the asset page.

### Backward compatibility

The change adds one table and new endpoints. Existing tag APIs and storage do not change.

---

## Open Questions

1. **Reporting privilege**: Reusing tag application rights lets a classifier apply tags without
   review. Is a separate report-only privilege worth adding in the first version? This design says
   no.
2. **Other object types**: Should filesets, topics and models be supported from the start?

---

## Task Breakdown

- [ ] Add the `classification_finding_meta` schema and upgrade scripts
- [ ] Add the finding entity, mapper and storage, including cleanup on object and tag deletion
- [ ] Add `FindingManager` with report, list and review, plus events
- [ ] Add REST endpoints, DTOs and authorization in `server/`
- [ ] Add the OpenAPI specification and user documentation
- [ ] Add Java client support (parallel)
- [ ] Add Python client support (parallel)
- [ ] Show and review findings on table and column pages in the web UI
- [ ] Add an integration test covering report, review, tag lookup, rescan and hidden objects
- [ ] Add one example classifier adapter
