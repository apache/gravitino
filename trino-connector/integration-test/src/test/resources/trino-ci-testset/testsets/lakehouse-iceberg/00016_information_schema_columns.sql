CREATE SCHEMA gt_columns;
CREATE TABLE gt_columns.orders (id bigint, amount integer);
CREATE TABLE gt_columns.items (sku varchar);

SELECT table_name, column_name FROM information_schema.columns
WHERE table_schema = 'gt_columns'
ORDER BY table_name, ordinal_position;

SELECT column_name FROM information_schema.columns
WHERE table_schema = 'gt_columns' AND table_name = 'orders'
ORDER BY ordinal_position;

DROP TABLE gt_columns.items;
DROP TABLE gt_columns.orders;
DROP SCHEMA gt_columns;
