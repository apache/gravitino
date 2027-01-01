-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--  http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

CREATE SCHEMA gt_cascade_test;
CREATE TABLE gt_cascade_test.t (id integer);
CREATE VIEW gt_cascade_test.v AS SELECT id FROM gt_cascade_test.t;

DROP SCHEMA gt_cascade_test;
SHOW TABLES FROM gt_cascade_test;
DROP SCHEMA gt_cascade_test CASCADE;

SELECT count(*) FROM information_schema.schemata WHERE schema_name = 'gt_cascade_test';
