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

# Multi-server read/write implementation plan

A client should be able to send an operation to any healthy Gravitino server sharing the same
store. The checklist below gives a proposed order as of December 7, 2026. Track implementation
and test results in the linked issues and PRs. Release owners can use those results to decide
what fits in 2.0, 2.0.1 or 2.1. [Tracking epic #13730](https://github.com/apache/gravitino/issues/13730)

## 1. Follow up on the three open PRs

- [ ] **Managed functions.** Review the reported two-server PostgreSQL results for duplicate
  registration, stale alter/drop after same-name recreation, and registration racing with schema
  deletion. Check the losing response and the surviving function and version rows. Continue in
  [#15632](https://github.com/apache/gravitino/issues/15632) / [PR #15647](https://github.com/apache/gravitino/pull/15647).
- [ ] **Iceberg REST.** Review ordinary table create and the final commit of a staged create
  against namespace drop. The PR reports both orderings on two replicas. Check the table,
  namespace and owner in both systems. Review the contention from the shared lock row and the
  upgrade and deployment limits before choosing a release.
  [#15633](https://github.com/apache/gravitino/issues/15633) / [PR #15648](https://github.com/apache/gravitino/pull/15648).
- [ ] **External tables, schemas, views and topics.** Coordinate with the author on rebasing the
  existing PR onto main. On the rebased diff, identify which create, alter, rename and drop pairs
  have two-server coverage for each affected connector. Land verified paths independently.
  Track remaining identity, lifecycle and stale-cache cases in step 3.
  [#13733](https://github.com/apache/gravitino/issues/13733) / [PR #13757](https://github.com/apache/gravitino/pull/13757).

## 2. Start independent work while those PRs are in review

1. **Partition statistics.** Start with the Lance regression. Pause an update between deleting
   and appending a statistic. Read and update the same partition and key from a second server.
   Implement atomic replacement and verify that readers see a complete value and only one value
   remains for that key. [#13732](https://github.com/apache/gravitino/issues/13732)
2. **Users, groups, roles and grants.** Delay the grant callback on one server until a revoke on
   the other has committed and reached the authorization plugin. Use this test to select an
   ordering protocol the plugin can enforce. After both calls finish, the store and plugin must
   agree on the effective permissions. [#13178](https://github.com/apache/gravitino/issues/13178)
3. **Filesets.** Agree on read visibility and when the name can be reused during create and
   delete. Then implement lifecycle transitions and recoverable storage cleanup. Race create/drop
   on two servers and interrupt a multi-location delete. Verify that cleanup preserves the
   replacement's files and that every active fileset has all its locations.
   [#13179](https://github.com/apache/gravitino/issues/13179)

## 3. Unblock catalog and metalake lifecycle work

- [ ] **EntityStore prerequisites.** Start the transaction work in parallel with steps 1 and 2.
  Establish transaction composition, fresh reads and cache publication at transaction completion.
  Then expose the guarantees needed to validate an observed identity and decide lifecycle
  preconditions in the same transaction as the write.
  [Transaction roadmap #13621](https://github.com/apache/gravitino/issues/13621) ·
  [Identity #13625](https://github.com/apache/gravitino/issues/13625) ·
  [Lifecycle #13627](https://github.com/apache/gravitino/issues/13627)
- [ ] **Same-name recreation.** Reuse the earlier test cases and coordinate with PR #13757 on
  which paths it covers. Pause a drop or alter, recreate the object on another server, then resume
  the old request. The replacement must retain its identity, metadata and grants.
  [#13172](https://github.com/apache/gravitino/issues/13172) · [Earlier PR #13198](https://github.com/apache/gravitino/pull/13198)
- [ ] **Catalog and metalake lifecycle.** Start with non-force drop racing with child creation.
  The delete must preserve an unapproved child that committed first. Next cover enable/disable
  and catalog effective state, then prevent new children during force drop and define how an
  interrupted cascade resumes. Check both servers for stale catalog handles after alter/drop.
  [#13176](https://github.com/apache/gravitino/issues/13176) · [Earlier PR #13499](https://github.com/apache/gravitino/pull/13499) ·
  [#13733](https://github.com/apache/gravitino/issues/13733)

## 4. Verify each family before declaring HA support

- [ ] Run the race through two server processes with independent caches and locks against the same
  database. Record both client responses and the final Gravitino and external state. For SQL
  changes, also run the focused store tests on H2, MySQL and PostgreSQL where applicable.
- [ ] As each OSS family lands, replay its cases through downstream dispatchers and check
  consumers such as search and metrics. These checks can start with already-merged families.
- [ ] Exercise job submission and executor failover through two servers. Check remaining job
  lock sites individually, including template deletion while a job is active.
  [#13732](https://github.com/apache/gravitino/issues/13732)
- [ ] Exercise a retryable store lock timeout through the main REST API and verify HTTP 409,
  error code 1012, and rollback of the losing write.

### Already merged

- [x] Job submission intent and recovery, including multi-node manager tests.
  [#13180](https://github.com/apache/gravitino/issues/13180) / [PR #14278](https://github.com/apache/gravitino/pull/14278)
- [x] Store lock-wait timeout reporting, including real database contention tests.
  [#13776](https://github.com/apache/gravitino/issues/13776) / [PR #13792](https://github.com/apache/gravitino/pull/13792)

### Separate recovery work

Track recovery from a successful external create/drop followed by a failed Gravitino write in a
separate design issue. Specify how to detect the mismatch and repair the intended incarnation
without replaying a destructive operation against a same-name replacement.
