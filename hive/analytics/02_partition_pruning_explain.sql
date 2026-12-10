-- 02_partition_pruning_explain.sql
USE ecom_gold;

EXPLAIN
SELECT
    order_id,
    product_id,
    customer_id,
    order_status,
    line_amount_usd,
    order_date
FROM fact_sales
WHERE order_date = '2018-07-15';