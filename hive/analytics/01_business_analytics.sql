USE ecom_gold;

-- Query 1: Top 10 Revenue-Generating Products (JOIN + Window Function: RANK)
SELECT
    f.product_id,
    COALESCE(p.product_name, f.product_id) AS product_name,
    COALESCE(p.category, 'unknown') AS category,
    ROUND(SUM(f.line_amount_usd), 2) AS total_revenue_usd,
    SUM(f.quantity) AS total_units_sold,
    RANK() OVER (ORDER BY SUM(f.line_amount_usd) DESC) AS overall_revenue_rank
FROM fact_sales f
LEFT JOIN dim_product p
    ON f.product_id = p.product_id
GROUP BY
    f.product_id,
    COALESCE(p.product_name, f.product_id),
    COALESCE(p.category, 'unknown')
ORDER BY overall_revenue_rank
LIMIT 10;


-- Query 2: Daily & Cumulative Revenue Trend (CTE + Window Function: Running SUM)
WITH daily_rev AS (
    SELECT
        order_date,
        ROUND(SUM(line_amount_usd), 2) AS daily_revenue_usd,
        ROUND(SUM(line_amount), 2) AS daily_revenue_brl
    FROM fact_sales
    GROUP BY order_date
)
SELECT
    order_date,
    daily_revenue_usd,
    daily_revenue_brl,
    ROUND(
        SUM(daily_revenue_usd) OVER (
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS cumulative_revenue_usd,
    ROUND(
        SUM(daily_revenue_brl) OVER (
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS cumulative_revenue_brl
FROM daily_rev
ORDER BY order_date;


-- Query 3: Day-over-Day Sales & Revenue Growth (CTE + Window Function: LAG)
WITH daily_sales AS (
    SELECT
        order_date,
        COUNT(DISTINCT order_id) AS orders_count,
        ROUND(SUM(line_amount_usd), 2) AS revenue_usd
    FROM fact_sales
    GROUP BY order_date
)
SELECT
    order_date,
    orders_count,
    revenue_usd,
    LAG(revenue_usd) OVER (ORDER BY order_date) AS prev_day_revenue_usd,
    ROUND(revenue_usd - LAG(revenue_usd) OVER (ORDER BY order_date), 2) AS diff_from_prev_day_usd,
    ROUND(
        (
            (revenue_usd - LAG(revenue_usd) OVER (ORDER BY order_date))
            / NULLIF(LAG(revenue_usd) OVER (ORDER BY order_date), 0)
        ) * 100,
        2
    ) AS pct_change_vs_prev_day
FROM daily_sales
ORDER BY order_date;


-- Query 4: Top 15 Cities & Country Revenue Share (CTE + JOIN + Partitioned SUM)
WITH city_totals AS (
    SELECT
        COALESCE(c.country, 'unknown') AS country,
        COALESCE(c.city, 'unknown') AS city,
        COUNT(DISTINCT f.order_id) AS orders_count,
        ROUND(SUM(f.line_amount_usd), 2) AS city_revenue_usd
    FROM fact_sales f
    LEFT JOIN dim_customer c
        ON f.customer_id = c.customer_id
    GROUP BY
        COALESCE(c.country, 'unknown'),
        COALESCE(c.city, 'unknown')
)
SELECT
    country,
    city,
    orders_count,
    city_revenue_usd,
    ROUND(SUM(city_revenue_usd) OVER (PARTITION BY country), 2) AS country_total_revenue_usd,
    ROUND(
        (city_revenue_usd / NULLIF(SUM(city_revenue_usd) OVER (PARTITION BY country), 0)) * 100,
        2
    ) AS city_share_of_country_pct
FROM city_totals
ORDER BY city_revenue_usd DESC
LIMIT 15;


-- Query 5: Order Status Distribution & Revenue Share (CTE + Global Window SUM)
WITH status_summary AS (
    SELECT
        COALESCE(order_status, 'unknown') AS order_status,
        COUNT(DISTINCT order_id) AS total_orders,
        COUNT(*) AS total_order_lines,
        ROUND(SUM(line_amount_usd), 2) AS revenue_usd
    FROM fact_sales
    GROUP BY COALESCE(order_status, 'unknown')
)
SELECT
    order_status,
    total_orders,
    total_order_lines,
    revenue_usd,
    ROUND((revenue_usd / NULLIF(SUM(revenue_usd) OVER (), 0)) * 100, 2) AS revenue_share_pct
FROM status_summary
ORDER BY revenue_usd DESC;