# Infrastructure & Cluster Operations Runbook

This document outlines the architecture modifications, environment setup, and operational procedures for running the 12-container E-Commerce Data Platform on Docker.

---

## 1. Environment Modifications (`ENV-1` to `ENV-5`)

To meet the project cluster requirements (1 Master + 5 Workers + Hive + Kafka + Airflow), the following changes were applied to the baseline class environment:

1. **Added `slave4` and `slave5` (`ENV-1`):**
   - Updated `infra/docker-compose.yml` by adding `slave4` and `slave5` services using the same `slave` image, `hadoop_network_2` network, and daemon startup commands (`sshd`, `datanode`, `nodemanager`).
2. **Updated Hadoop `workers` Configuration (`ENV-2`):**
   - Updated `infra/workers` to list `slave1` through `slave5` (converted to Unix `LF` line endings).
   - **Application Method (No Full Rebuild):** Instead of rebuilding the entire `master` image, the updated `workers` file was copied directly into the running `master` container at `/opt/hadoop/etc/hadoop/workers`, passwordless SSH keys were distributed to `slave4` and `slave5` via `ssh-copy-id` under the `hdfs` user, and HDFS/YARN daemons were restarted (`stop-dfs.sh`/`start-dfs.sh`, `stop-yarn.sh`/`start-yarn.sh`).
3. **Distributed Apache Spark & History Server (`ENV-3`):**
   - Copied the configured `/opt/spark` directory (`Spark 3.2.1`) from `master` to `slave4` and `slave5`, set ownership to `hdfs:hdfs`, installed `python3-pip` and `pyspark==3.2.1`, and configured environment variables (`SPARK_HOME`, `PATH`, `PYTHONPATH`).
   - Verified Spark on YARN execution and enabled the Spark History Server on port `18080` logging to `hdfs://master:9000/spark-history`.
4. **NodeManager Memory Allocation (`ENV-4`):**
   - Lowered `yarn.nodemanager.resource.memory-mb` in `infra/yarn-site-slaves.xml` from `4096` MB to **`2048` MB** per worker node (`10,240` MB total across 5 workers) to prevent host memory exhaustion while running all 12 containers simultaneously.
   - Copied the updated `yarn-site-slaves.xml` to `/opt/hadoop/etc/hadoop/yarn-site.xml` across `slave1`–`slave5` and restarted the NodeManagers.

---

## 2. Modified Files Kept in `infra/`

Per `ENV-5`, only the files modified from the baseline setup are tracked under `infra/` (without committing large Hadoop/Spark archives, datasets, or passwords):
- `infra/docker-compose.yml` — Added `slave4` and `slave5` worker definitions.
- `infra/workers` — Updated worker host list (`slave1` through `slave5` with `LF` line endings).
- `infra/yarn-site-slaves.xml` — Adjusted `yarn.nodemanager.resource.memory-mb` to `2048`.

---

## 3. Starting, Verifying & Stopping the Platform

### Start the Cluster
From the `infra/` directory:
```bash
# 1. Start Hadoop Master and 5 Workers
docker-compose -p hadoop_cluster up -d

# 2. Ensure Spark History Server is running on master
docker exec -it master su - hdfs -c "/opt/spark/sbin/start-history-server.sh"
```
*(Ensure supporting containers—`hive-server`, `kafka-controller`, `kafka-broker-1..3`, and `airflow`—are also started and attached to `hadoop_cluster_hadoop_network_2`.)*

### Verify Cluster Health
- **Container Status:** `docker ps` (verify all 12 containers are `Up`).
- **Node Processes:** Run `jps` on `master` (`NameNode`, `SecondaryNameNode`, `ResourceManager`, `HistoryServer`) and on each worker `slave1`–`slave5` (`DataNode`, `NodeManager`).
- **Web UIs:**
  - HDFS NameNode UI: `http://localhost:9870` (Confirm **5 Live DataNodes**)
  - YARN ResourceManager UI: `http://localhost:8088` (Confirm **5 Active NodeManagers** with `2048 MB` each)
  - Spark History Server UI: `http://localhost:18080`
  - Airflow UI: `http://localhost:8080`

### Run Pipelines & Sanity Checks
- **Batch Pipeline (`ecom_batch_pipeline`):** Trigger in Airflow with a `business_date` prior to `2018-08-01` (e.g., `{"business_date": "2017-11-20"}`). Re-running the same date (`DQ-2`) dynamically overwrites only that partition and keeps `ecom_gold.fact_sales` row count unchanged (`234` rows for `2017-11-20`).
- **Streaming Session (`ecom_streaming_session`):** Trigger manually with `num_messages`, `rate`, `cutoff_date` (`2018-08-01`), and sufficient `wait_seconds` (e.g., `45`–`50`s) so Spark Structured Streaming flushes micro-batches to `/data/ecom/stream/orders` and commits offsets to HDFS checkpoints (`KFK-6`), then verify via `ecom_gold.stream_orders`.

### Stop the Cluster
To stop containers without losing HDFS data or configurations:
```bash
docker-compose -p hadoop_cluster stop
```
*(Note: Do **not** run `docker-compose down -v` unless you intend to wipe container state and reformat HDFS.)*