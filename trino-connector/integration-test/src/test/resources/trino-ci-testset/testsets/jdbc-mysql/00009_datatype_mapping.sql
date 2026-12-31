-- Table create by integration-test-common/docker-script/init/mysql/init.sql
show create table gt_mysql.gt_mysql_test_all_type.demo;

select * from gt_mysql.gt_mysql_test_all_type.demo;

-- The destination must also hold values larger than the MySQL TEXT limit.
CREATE TABLE gt_mysql.gt_mysql_test_all_type.mediumtext_copy AS
SELECT mediumtext_col FROM gt_mysql.gt_mysql_test_all_type.demo;

SELECT mediumtext_col FROM gt_mysql.gt_mysql_test_all_type.mediumtext_copy;

INSERT INTO gt_mysql.gt_mysql_test_all_type.mediumtext_copy VALUES (rpad('x', 70000, 'x'));

SELECT max(length(mediumtext_col)) FROM gt_mysql.gt_mysql_test_all_type.mediumtext_copy;

DROP TABLE gt_mysql.gt_mysql_test_all_type.mediumtext_copy;
