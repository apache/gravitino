CREATE SCHEMA gt_db2;
USE gt_db2;

CREATE TABLE format_test (id integer);
ALTER TABLE format_test SET PROPERTIES format = 'ORC';
SELECT value FROM "format_test$properties" WHERE key = 'write.format.default';

ALTER TABLE format_test SET PROPERTIES format = DEFAULT;
SELECT value FROM "format_test$properties" WHERE key = 'write.format.default';

DROP TABLE format_test;
DROP SCHEMA gt_db2;
