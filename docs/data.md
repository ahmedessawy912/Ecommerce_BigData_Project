# Data Sources & Data Contract (`docs/data.md`)

## 1. Data Sources & Licenses (`DATA-6`)

| Source Type | Name | Link | License | Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Primary Dataset** | Brazilian E-Commerce Public Dataset by Olist | https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce | CC BY-NC-SA 4.0 (Kaggle Dataset License) | Relational e-commerce dataset (~100k orders, 2016–2018) across multiple CSV files (`orders`, `order_items`, `customers`, `products`, `category_translation`, etc.). Prices are in **BRL**. Total raw size is ~125 MB (< 2 GB limit, no sampling required). Raw staging DDL is defined in `hive/ddl/00_raw_staging_tables.sql`. |
| **REST API** | ExchangeRate-API (Latest Exchange Rates) | https://open.er-api.com/v6/latest/USD | Free Public API (no API key required; attribution/terms per provider) | Provides USD-based exchange rates (including `BRL`, `EGP`, `EUR`, `GBP`) fetched with timeout and retry logic and saved as JSON Lines in HDFS under `/data/ecom/raw/api/exchange_rate/ingest_date=YYYY-MM-DD/`. |

---

## 2. Batch vs. Live Cutoff Date

- **Cutoff Date:** `2018-08-01`
  - **Batch Dates (`< 2018-08-01`):** Processed daily by the Airflow batch pipeline (`ecom_batch_pipeline`), one business date per run (`order_date=YYYY-MM-DD`).
  - **Live Dates (`>= 2018-08-01`):** Replayed in chronological order to Kafka (`ecom.orders`) by `streaming/replay_producer.py` and processed by Spark Structured Streaming (`spark/stream_orders.py`).

---

## 3. Data Contract & Column Mapping

Raw CSV files in `/data/ecom/raw/files/<entity>/` are read with explicit `StructType` schemas (no `inferSchema`) and mapped to the four standardized Silver/Gold entities below:

### 3.1 `customers`
- **Source file:** `olist_customers_dataset.csv` (`/data/ecom/raw/files/customers/`)

| Contract Column | Data Type | Source Column / Rule | Description |
| :--- | :--- | :--- | :--- |
| `customer_id` | `STRING` | `trim(customer_id)` | Unique customer order identifier (primary key). |
| `country` | `STRING` | Literal `"Brazil"` | Derived constant since all Olist orders originate in Brazil. |
| `city` | `STRING` | `trim(customer_city)` | Customer city name (additional column). |
| `state` | `STRING` | `trim(customer_state)` | Customer state code (additional column). |
| `order_date` | `STRING` | Partition column (`YYYY-MM-DD`) | Business date partition in Silver Parquet. |

### 3.2 `products`
- **Source files:** `olist_products_dataset.csv` (`/data/ecom/raw/files/products/`) + `product_category_name_translation.csv` (`/data/ecom/raw/files/category_translation/`)

| Contract Column | Data Type | Source Column / Rule | Description |
| :--- | :--- | :--- | :--- |
| `product_id` | `STRING` | `trim(product_id)` | Unique product identifier (primary key). |
| `product_name` | `STRING` | `concat_ws(" - ", category, substring(product_id, 1, 8))` | Derived human-readable product label combining English category and product ID prefix (since Olist does not provide product titles). |
| `category` | `STRING` | `coalesce(product_category_name_english, product_category_name, "unknown")` | English category name mapped via `category_translation`, falling back to Portuguese name or `"unknown"`. |
| `order_date` | `STRING` | Partition column (`YYYY-MM-DD`) | Business date partition in Silver Parquet. |

### 3.3 `orders`
- **Source file:** `olist_orders_dataset.csv` (`/data/ecom/raw/files/orders/`)

| Contract Column | Data Type | Source Column / Rule | Description |
| :--- | :--- | :--- | :--- |
| `order_id` | `STRING` | `trim(order_id)` | Unique order identifier (primary key). |
| `customer_id` | `STRING` | `trim(customer_id)` | Foreign key referencing `customers.customer_id`. |
| `order_ts` | `TIMESTAMP` | `to_timestamp(order_purchase_timestamp)` | Timestamp when the order was placed. |
| `order_status` | `STRING` | `trim(order_status)` | Order lifecycle status (e.g., `delivered`, `shipped`, `canceled`). |
| `order_date` | `STRING` | `date_format(order_ts, "yyyy-MM-dd")` | Business date partition in Silver Parquet. |

### 3.4 `order_lines`
- **Source file:** `olist_order_items_dataset.csv` (`/data/ecom/raw/files/order_items/`) joined with `orders` on `order_id`

| Contract Column | Data Type | Source Column / Rule | Description |
| :--- | :--- | :--- | :--- |
| `order_id` | `STRING` | `trim(order_id)` | Foreign key referencing `orders.order_id`. |
| `product_id` | `STRING` | `trim(product_id)` | Foreign key referencing `products.product_id`. |
| `quantity` | `INT` | Literal `1` | Each row in `olist_order_items_dataset.csv` represents a single item unit (`order_item_id`), so `quantity = 1`. |
| `unit_price` | `DOUBLE` | `cast(price as double)` | Item unit price in BRL. |
| `line_amount` | `DOUBLE` | `cast(quantity * unit_price as double)` | Total line item amount in BRL (item price only; excludes `freight_value`). |
| `order_date` | `STRING` | Inherited from `orders.order_date` | Business date partition in Silver Parquet. |

> **Batch vs. Streaming `line_amount` Note:** In the batch pipeline (`raw_to_silver.py`), `line_amount` equals `quantity * unit_price` (item price without freight). In the live replay producer (`streaming/replay_producer.py`), `line_amount` is computed as `round(price + freight_value, 2)` for streaming events (`ecom.orders`).

---

## 4. Data Cleaning Rules (`raw_to_silver.py`)

1. **Null & Empty String Handling (`nulls`):**
   - Rows with `NULL` or empty string (`""`) in `order_id`, `customer_id`, `order_ts`, `product_id`, `quantity`, `unit_price`, or `line_amount` are filtered out after `trim()`.
   - Missing product categories in `products` are replaced with `"unknown"` via `coalesce()`.
2. **Duplicate Removal (`duplicates`):**
   - `orders`: deduplicated on `["order_id"]`.
   - `order_lines`: deduplicated on `["order_id", "product_id", "quantity", "unit_price"]`.
   - `customers`: deduplicated on `["customer_id"]` and filtered to active customers for the processed `order_date`.
   - `products`: deduplicated on `["product_id"]` and filtered to active products for the processed `order_date`.
3. **Negative Quantities & Invalid Prices (`negative quantities`):**
   - Enforced `quantity > 0`, `unit_price >= 0.0`, and `line_amount >= 0.0`.
4. **Cancellations (`cancellations`):**
   - Orders with `order_status = 'canceled'` (or other non-delivered statuses) are **retained** in the Silver layer with their original `order_status` preserved so downstream Gold/analytics queries can track cancellation rates alongside completed orders.
5. **Date Boundary & Idempotency:**
   - Only records with `order_ts < 2018-08-01 00:00:00` and `order_date == <business_date>` are written using `spark.sql.sources.partitionOverwriteMode=dynamic` and `coalesce(1)`.

---

## 5. Gold Warehouse Modeling, Streaming Sink & Quality Gates (`DQ-1` & `DQ-2`)

- **Hive Gold External Tables (`ecom_gold`):**
  - `dim_customer` (`ORC`): Clustered by `customer_id` into 4 buckets (`hive/ddl/01_create_gold_tables.sql`).
  - `dim_product` (`ORC`): Product master dimension (`product_id`, `product_name`, `category`).
  - `fact_sales` (`ORC`): Partitioned by `order_date=YYYY-MM-DD`, joining order lines with FX rates to compute `revenue_brl` and `revenue_usd`.
  - `stream_orders` (`Parquet`): External table over `/data/ecom/stream/orders/event_date=YYYY-MM-DD/` (`hive/ddl/02_create_stream_orders.sql`), backed by Spark Structured Streaming checkpoints at `/data/ecom/checkpoints/` (`KFK-6`).
- **Automated Quality Gate (`DQ-1` in `ecom_batch_pipeline`):**
  - Validates `row_count > 0`, zero null/empty keys, and zero duplicate lines for the target `business_date` before promoting Silver data to Gold, pushing summary metrics to XCom (`AF-9`) and routing failures to `quality_failed`.
- **Rerun Idempotency (`DQ-2`):**
  - Re-running `ecom_batch_pipeline` for an already processed `business_date` dynamically overwrites only that `order_date` partition in Gold without duplicating records (verified with identical row counts across reruns).