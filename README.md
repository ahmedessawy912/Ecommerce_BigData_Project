# E-Commerce Data Engineering Platform (`ecom-platform`)

An end-to-end batch and real-time streaming data engineering platform built on **Apache Hadoop (HDFS & YARN)**, **Apache Spark 3.2.1**, **Apache Hive 4**, **Apache Kafka**, and **Apache Airflow**, processing the Brazilian E-Commerce (Olist) dataset alongside live exchange rate API data.

---

## 1. Architecture Overview

The platform follows a **Medallion Architecture** split cleanly by a business cutoff date (`2018-08-01`):

* **Historical Batch Path (`order_date < 2018-08-01`):**
  1. **Ingestion (`ingestion/`):** Raw Olist CSV files are stored in HDFS under `/data/ecom/raw/files/<entity>/` (with staging DDL defined in `hive/ddl/00_raw_staging_tables.sql`), and daily USD exchange rates (`BRL`, `EGP`, `EUR`, `GBP`) are fetched via `api_extract.py` and saved as JSON Lines under `/data/ecom/raw/api/exchange_rate/ingest_date=YYYY-MM-DD/`.
  2. **Silver Layer (`spark/raw_to_silver.py`):** Reads raw CSVs with explicit `StructType` schemas (no `inferSchema`), applies data cleaning and deduplication rules, preserves order statuses (including cancellations), enforces `quantity > 0` and `unit_price >= 0.0`, and writes partitioned Parquet tables (`order_date=YYYY-MM-DD`) using `partitionOverwriteMode=dynamic`.
  3. **Gold & Hive Warehouse (`spark/silver_to_gold.py` & `hive/`):** Builds external `ORC` tables in the `ecom_gold` database (`dim_customer` clustered into 4 buckets by `customer_id`, `dim_product`, `fact_sales` partitioned by `order_date`, and `stream_orders` partitioned by `event_date`), runs partition repairs (`MSCK REPAIR TABLE`), populates KPI tables (`kpi_city_sales`, etc.), and supports analytical SQL queries and execution plans (`EXPLAIN`).
  4. **Batch Orchestration & Quality (`airflow/dags/ecom_batch_pipeline.py`):** Scheduled daily (`@daily`, `catchup=False`) using `SSHOperator` against `master` via Airflow Connection (`ssh_master`), running `check_raw_files` and `extract_api` in parallel, executing `raw_to_silver`, running automated quality checks (`DQ-1`) via `BranchPythonOperator` (pushing lightweight summary metrics to XCom per `AF-9`), and branching to either `silver_to_gold -> repair_hive_partitions -> build_kpis -> end` or `quality_failed -> end`.

* **Real-Time Streaming Path (`order_date >= 2018-08-01`):**
  1. **Kafka Topic (`ecom.orders`):** Configured with **3 partitions** (`0`, `1`, `2`) and **replication factor 3** (`min.insync.replicas=2`).
  2. **Replay Producer (`streaming/replay_producer.py`):** Built with `confluent_kafka.Producer`, replays live orders chronologically after `cutoff_date` as JSON at a configurable rate (`--rate`) and message cap (`--max-messages`) with `acks=all`, `key=customer_id`, delivery callbacks, and `producer.flush()` on exit.
  3. **Spark Structured Streaming (`spark/stream_orders.py`):** Runs on YARN (`--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.1`), parses JSON with an explicit `order_schema`, filters invalid records, writes partitioned Parquet files to `/data/ecom/stream/orders/event_date=.../` backed by checkpointing under `/data/ecom/checkpoints/` for crash/restart recovery (`KFK-6`), and serves the external Hive table `ecom_gold.stream_orders`.
  4. **Streaming Session DAG (`airflow/dags/ecom_streaming_session.py`):** Manually triggered (`schedule=None`) orchestration flow:
     `create_topic -> start_stream_job -> run_producer -> wait -> repair_stream_table -> count_rows_in_hive`.

### Architecture Flow Diagram

```text
[Olist CSVs + ExchangeRate API]
        |
        +---> Batch (< 2018-08-01):
        |       HDFS Raw --> Spark (raw_to_silver.py) --> Silver Parquet
        |                                                       |
        |                                                [quality_check (DQ-1)]
        |                                                  /                  \
        |                                            (pass)                    (fail)
        |                                                /                        \
        |                                Spark (silver_to_gold.py)           quality_failed
        |                                                |
        |                                Hive External ORC (ecom_gold)
        |                                (dim_customer, dim_product, fact_sales)
        |                                                |
        |                                MSCK REPAIR + KPIs (kpi_city_sales)
        |                                                \                        /
        |                                                 +--------> end <--------+
        |
        +---> Streaming (>= 2018-08-01):
                replay_producer.py (acks=all, key=customer_id)
                        |
                        v
                Kafka Topic: ecom.orders (3 partitions, RF=3)
                        |
                        v
                Spark Structured Streaming (stream_orders.py on YARN)
                        |
                        +---> HDFS Parquet (/data/ecom/stream/orders/event_date=...)
                        +---> Checkpoints (/data/ecom/checkpoints/...)
                        +---> Hive External Table (ecom_gold.stream_orders)
```

---

## 2. Data Contract Notes (Batch vs. Streaming)

* **Batch `line_amount` (`raw_to_silver.py`):** Calculated as `quantity * unit_price` (item price in BRL excluding freight).
* **Streaming `line_amount` (`streaming/replay_producer.py`):** Calculated as `round(price + freight_value, 2)` for live streaming events published to `ecom.orders`.
* **Cancellations & Validation:** Invalid or missing keys/timestamps/quantities are filtered out; canceled orders retain their `order_status` in Silver/Gold so downstream analytics can measure cancellation rates accurately.

---

## 3. Repository Structure

```text
ecom-platform/
├── README.md
├── screenshots/
│   ├── ecom_batch_pipeline.png
│   ├── ecom_streaming_session.png
│   ├── spark_streaming_dag.png
│   ├── yarn_cluster_finished_apps.png
│   ├── hdfs_gold_fact_sales_partitions.png
│   ├── hdfs_stream_orders_parquet.png
│   └── hive_gold_revenue_query.png
├── docs/
│   ├── data.md
│   └── runbook.md
├── infra/
│   ├── docker-compose.yml
│   ├── workers
│   └── yarn-site-slaves.xml
├── ingestion/
│   ├── download_dataset.py
│   └── api_extract.py
├── spark/
│   ├── raw_to_silver.py
│   ├── silver_to_gold.py
│   └── stream_orders.py
├── streaming/
│   └── replay_producer.py
├── hive/
│   ├── ddl/
│   │   ├── 00_raw_staging_tables.sql
│   │   ├── 01_create_gold_tables.sql
│   │   └── 02_create_stream_orders.sql
│   ├── kpis/
│   └── analytics/
└── airflow/
    └── dags/
        ├── ecom_batch_pipeline.py
        └── ecom_streaming_session.py
```

---

## 4. Pipeline & Cluster Screenshots

### Orchestration (Apache Airflow)
* **Batch Pipeline DAG (`ecom_batch_pipeline`):**
  ![Airflow Batch Pipeline](screenshots/ecom_batch_pipeline.png)
* **Streaming Session DAG (`ecom_streaming_session`):**
  ![Airflow Streaming Session](screenshots/ecom_streaming_session.png)

### Stream Processing & Resource Management (Spark & YARN)
* **Spark Structured Streaming DAG:**
  ![Spark Streaming DAG](screenshots/spark_streaming_dag.png)
* **YARN ResourceManager Cluster & Finished Applications:**
  ![YARN Finished Applications](screenshots/yarn_cluster_finished_apps.png)

### Storage & Data Warehouse (HDFS & Hive)
* **HDFS Gold Layer Partitions (`fact_sales`):**
  ![HDFS Gold Partitions](screenshots/hdfs_gold_fact_sales_partitions.png)
* **HDFS Streaming Parquet Files (`stream_orders`):**
  ![HDFS Streaming Parquet](screenshots/hdfs_stream_orders_parquet.png)
* **Hive Analytical Query (`ecom_gold.fact_sales`):**
  ![Hive Revenue Query](screenshots/hive_gold_revenue_query.png)

---

## 5. How to Run & Verify

### 5.1 Verify Kafka Topic (`KFK-1`)
From a Kafka broker or container with Confluent/Kafka CLI tools:

```bash
kafka-topics --bootstrap-server kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092 \
  --describe --topic ecom.orders
```

Expected configuration: `PartitionCount: 3` and `ReplicationFactor: 3`.

### 5.2 Run & Re-run Batch Pipeline (`AF-2`, `DQ-1`, `DQ-2`)
1. Trigger `ecom_batch_pipeline` in Airflow (`http://localhost:8080`) for a historical date before `2018-08-01` (for example, `2017-11-20`):
   ```json
   {
     "business_date": "2017-11-20"
   }
   ```
2. Verify all tasks succeed (`quality_failed` skipped when checks pass) and inspect `fact_sales` / `kpi_city_sales` via Beeline:
   ```bash
   beeline -u "jdbc:hive2://hive-server:10000" -n root -e "
   SELECT order_date, COUNT(*) AS rows_cnt
   FROM ecom_gold.fact_sales
   WHERE order_date = '2017-11-20'
   GROUP BY order_date;
   "
   ```
3. **Idempotency / Rerun Check (`DQ-2`):** Trigger `ecom_batch_pipeline` again with the exact same `business_date` and confirm the row count for `fact_sales` on that date remains unchanged (`234` rows for `2017-11-20`).

### 5.3 Run Streaming Session & Checkpoint Recovery (`AF-3`, `KFK-4`, `KFK-6`)
1. Trigger `ecom_streaming_session` manually in Airflow with desired parameters, for example:
   ```json
   {
     "num_messages": 30,
     "rate": 2.0,
     "cutoff_date": "2018-08-01",
     "wait_seconds": 45
   }
   ```
2. Check `ecom_gold.stream_orders` row count from `count_rows_in_hive` or Beeline:
   ```bash
   beeline -u "jdbc:hive2://hive-server:10000" -n root -e "
   SELECT COUNT(*) AS total_stream_rows FROM ecom_gold.stream_orders;
   "
   ```
3. **Checkpoint Recovery & Exactness (`KFK-6`):** Re-run `ecom_streaming_session` (stopping and restarting the streaming job with checkpoints intact) and verify previously processed messages are not duplicated while new messages are appended cleanly once micro-batches finish committing before `wait` terminates the job.

---

## 6. Submission Hygiene

Before committing to Git or creating `FirstName_LastName_EcomPlatform.zip`, ensure no raw dataset archives, Hadoop/Spark binaries, local warehouse/derby artifacts, or credentials/passwords are included in the repository.
````[cite: 3, 4, 5, 6, 7, 8, 9, 11]