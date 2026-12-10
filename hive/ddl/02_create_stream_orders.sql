CREATE DATABASE IF NOT EXISTS ecom_gold
LOCATION 'hdfs://master:9000/data/ecom/gold';

USE ecom_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS stream_orders (
    kafka_key STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    order_id STRING,
    order_item_id STRING,
    customer_id STRING,
    product_id STRING,
    seller_id STRING,
    order_ts STRING,
    order_date STRING,
    order_status STRING,
    quantity INT,
    unit_price DOUBLE,
    freight_value DOUBLE,
    line_amount DOUBLE,
    event_ts TIMESTAMP
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://master:9000/data/ecom/stream/orders';

MSCK REPAIR TABLE stream_orders;