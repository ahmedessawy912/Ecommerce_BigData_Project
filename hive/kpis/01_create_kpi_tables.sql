-- ===== memory settings (heap must be smaller than container size) =====
SET hive.execution.engine=tez;
SET hive.tez.container.size=1024;
SET hive.tez.java.opts=-Xmx768m;
SET tez.am.resource.memory.mb=1024;
SET tez.am.launch.cmd-opts=-Xmx768m;
SET tez.runtime.io.sort.mb=128;

-- ===== reduce load =====
SET hive.exec.reducers.max=2;
SET mapreduce.job.reduces=2;
SET hive.exec.parallel=false;
SET hive.tez.auto.reducer.parallelism=false;
SET tez.grouping.min-size=134217728;
SET tez.grouping.max-size=268435456;
SET hive.vectorized.execution.enabled=true;
SET hive.vectorized.execution.reduce.enabled=true;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=52428800;

USE ecom_gold;

-- ===== pre-aggregations: fact_sales is scanned only twice =====
CREATE TEMPORARY TABLE tmp_order_agg STORED AS ORC AS
SELECT
    order_id,
    order_date,
    customer_id,
    SUM(quantity)        AS items,
    SUM(line_amount)     AS amt_brl,
    SUM(line_amount_usd) AS amt_usd
FROM fact_sales
GROUP BY order_id, order_date, customer_id;

CREATE TEMPORARY TABLE tmp_product_agg STORED AS ORC AS
SELECT
    product_id,
    order_date,
    SUM(quantity)        AS total_quantity,
    SUM(line_amount)     AS revenue_brl,
    SUM(line_amount_usd) AS revenue_usd
FROM fact_sales
GROUP BY product_id, order_date;

-- ===================== 1) kpi_daily_sales =====================
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_daily_sales (
    order_date STRING,
    total_orders BIGINT,
    total_items BIGINT,
    total_revenue_brl DOUBLE,
    total_revenue_usd DOUBLE,
    avg_order_value_brl DOUBLE,
    avg_order_value_usd DOUBLE
)
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/kpis/kpi_daily_sales';

INSERT OVERWRITE TABLE kpi_daily_sales
SELECT
    order_date,
    COUNT(*),
    SUM(items),
    ROUND(SUM(amt_brl), 2),
    ROUND(SUM(amt_usd), 2),
    ROUND(SUM(amt_brl) / COUNT(*), 2),
    ROUND(SUM(amt_usd) / COUNT(*), 2)
FROM tmp_order_agg
GROUP BY order_date;

-- ===================== 2) kpi_top_products (window function) =====================
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_top_products (
    product_id STRING,
    product_name STRING,
    category STRING,
    order_date STRING,
    total_quantity BIGINT,
    revenue_brl DOUBLE,
    revenue_usd DOUBLE,
    category_rank INT
)
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/kpis/kpi_top_products';

INSERT OVERWRITE TABLE kpi_top_products
SELECT
    product_id,
    product_name,
    category,
    order_date,
    total_quantity,
    revenue_brl,
    revenue_usd,
    RANK() OVER (PARTITION BY category ORDER BY revenue_usd DESC) AS category_rank
FROM (
    SELECT
        a.product_id,
        COALESCE(p.product_name, a.product_id) AS product_name,
        COALESCE(p.category, 'unknown')        AS category,
        a.order_date,
        a.total_quantity,
        ROUND(a.revenue_brl, 2) AS revenue_brl,
        ROUND(a.revenue_usd, 2) AS revenue_usd
    FROM tmp_product_agg a
    LEFT JOIN dim_product p ON a.product_id = p.product_id
) t;

-- ===================== 3) kpi_city_sales =====================
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_city_sales (
    country STRING,
    city STRING,
    order_date STRING,
    total_orders BIGINT,
    total_items BIGINT,
    revenue_brl DOUBLE,
    revenue_usd DOUBLE
)
STORED AS ORC
LOCATION 'hdfs://master:9000/data/ecom/gold/kpis/kpi_city_sales';

INSERT OVERWRITE TABLE kpi_city_sales
SELECT
    COALESCE(c.country, 'unknown'),
    COALESCE(c.city, 'unknown'),
    o.order_date,
    COUNT(*),
    SUM(o.items),
    ROUND(SUM(o.amt_brl), 2),
    ROUND(SUM(o.amt_usd), 2)
FROM tmp_order_agg o
LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
GROUP BY COALESCE(c.country, 'unknown'), COALESCE(c.city, 'unknown'), o.order_date;