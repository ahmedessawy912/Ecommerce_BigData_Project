CREATE DATABASE IF NOT EXISTS ecom_gold
LOCATION 'hdfs://master:9000/data/ecom/gold';

USE ecom_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS dim_customer (
    customer_id STRING,
    country STRING,
    city STRING,
    order_date STRING
)
CLUSTERED BY (customer_id) INTO 4 BUCKETS
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/dim_customer';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_product (
    product_id STRING,
    product_name STRING,
    category STRING,
    fx_base_code STRING,
    brl_per_usd DOUBLE,
    egp_per_usd DOUBLE,
    order_date STRING
)
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/dim_product';

CREATE EXTERNAL TABLE IF NOT EXISTS fact_sales (
    order_id STRING,
    product_id STRING,
    customer_id STRING,
    order_ts TIMESTAMP,
    order_status STRING,
    quantity INT,
    unit_price DOUBLE,
    line_amount DOUBLE,
    unit_price_usd DOUBLE,
    line_amount_usd DOUBLE
)
PARTITIONED BY (order_date STRING)
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/fact_sales';

MSCK REPAIR TABLE fact_sales;