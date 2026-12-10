from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.utils.trigger_rule import TriggerRule

SSH_CONN_ID = "ssh_master"
HDFS_BASE_PATH = Variable.get("hdfs_base_path", default_var="/data/ecom")
HIVE_JDBC_URL = Variable.get(
    "hive_jdbc_url", default_var="jdbc:hive2://hive-server:10000"
)

PROJECT_DIR = "/opt/E-commerce_Project"
API_EXTRACT_SCRIPT = f"{PROJECT_DIR}/ingestion/api_extract.py"
RAW_TO_SILVER_SCRIPT = f"{PROJECT_DIR}/jobs/raw_to_silver.py"
SILVER_TO_GOLD_SCRIPT = f"{PROJECT_DIR}/jobs/silver_to_gold.py"
KPI_SQL_FILE = f"{PROJECT_DIR}/hive/kpis/01_create_kpi_tables.sql"

TARGET_DATE_EXPR = (
    "{{ dag_run.conf.get('business_date') "
    "if dag_run and dag_run.conf and dag_run.conf.get('business_date') "
    "else params.get('business_date', ds) }}"
)

DERBY_HOME_OPT = '--conf spark.driver.extraJavaOptions="-Dderby.system.home=/root"'

SPARK_SQL_LIGHT_OPTS = (
    "--master 'local[1]' "
    "--driver-memory 512m "
    f"{DERBY_HOME_OPT} "
    "--conf spark.sql.warehouse.dir='file:/root/spark-warehouse' "
    "--conf spark.sql.shuffle.partitions=2 "
    "--conf spark.sql.cbo.enabled=false"
)

SPARK_LIGHT_OPTS = (
    "--driver-memory 512m "
    f"{DERBY_HOME_OPT} "
    "--conf spark.sql.warehouse.dir='file:/root/spark-warehouse' "
    "--conf spark.yarn.am.memory=512m "
    "--conf spark.yarn.am.memoryOverhead=256m "
    "--conf spark.executor.memory=512m "
    "--conf spark.executor.memoryOverhead=256m "
    "--conf spark.executor.instances=1 "
    "--conf spark.executor.cores=1 "
    "--conf spark.sql.shuffle.partitions=2 "
    "--conf spark.sql.cbo.enabled=false"
)

SPARK_DEFAULTS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=25),
}

TASK_DEFAULTS = {
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=10),
}

default_args = {
    "owner": "data_eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}


def resolve_target_date(context) -> str:
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf and dag_run.conf.get("business_date"):
        return str(dag_run.conf["business_date"]).strip()
    p = context.get("params") or {}
    if p.get("business_date"):
        return str(p["business_date"]).strip()
    return context["ds"]


def run_quality_check(**context):
    """
    DQ-1 checks on Silver order_lines for target_date:
    1) row_count > 0
    2) no NULLs in order_id or product_id
    3) no duplicate order lines
    Pushes only small summary metrics to XCom (AF-9).
    """
    target_date = resolve_target_date(context)
    hook = SSHHook(ssh_conn_id=SSH_CONN_ID, cmd_timeout=600)

    pyspark_code = (
        "from pyspark.sql import SparkSession; "
        "from pyspark.sql import functions as F; "
        "spark = SparkSession.builder.appName('ecom_dq_check').getOrCreate(); "
        "spark.sparkContext.setLogLevel('ERROR'); "
        f"df = spark.read.parquet('{HDFS_BASE_PATH}/silver/order_lines/order_date={target_date}'); "
        "row_count = df.count(); "
        "null_keys = df.filter(F.col('order_id').isNull() | (F.trim(F.col('order_id')) == '') | "
        "F.col('product_id').isNull() | (F.trim(F.col('product_id')) == '')).count(); "
        "distinct_lines = df.select('order_id', 'product_id', 'quantity', 'unit_price').dropDuplicates().count(); "
        "dup_lines = row_count - distinct_lines; "
        "print(f'DQ_RESULT|{row_count}|{null_keys}|{dup_lines}'); "
        "spark.stop()"
    )

    remote_script_cmd = (
        f"cat << 'EOF' > /tmp/ecom_dq_check.py\n{pyspark_code}\nEOF\n"
        f"spark-submit --master 'local[1]' --driver-memory 512m {DERBY_HOME_OPT} "
        "--conf spark.sql.warehouse.dir='file:/root/spark-warehouse' /tmp/ecom_dq_check.py; "
        "RC=$?; rm -f /tmp/ecom_dq_check.py; exit $RC"
    )

    ssh_client = hook.get_conn()
    try:
        _, stdout, stderr = ssh_client.exec_command(remote_script_cmd, timeout=600)
        exit_status = stdout.channel.recv_exit_status()
        output_text = stdout.read().decode("utf-8", errors="replace")
        error_text = stderr.read().decode("utf-8", errors="replace")
    finally:
        ssh_client.close()

    if exit_status != 0:
        raise RuntimeError(
            f"DQ Spark check failed (exit_status={exit_status}) for {target_date}: {error_text}"
        )

    row_count = 0
    null_keys_count = 1
    duplicate_lines_count = 1
    found_result = False

    for line in output_text.splitlines():
        if line.startswith("DQ_RESULT|"):
            parts = line.strip().split("|")
            if len(parts) == 4:
                row_count = int(parts[1])
                null_keys_count = int(parts[2])
                duplicate_lines_count = int(parts[3])
                found_result = True
            break

    if not found_result:
        raise RuntimeError(
            f"DQ_RESULT marker not found in output for {target_date}: {output_text}"
        )

    passed = (
        row_count > 0
        and null_keys_count == 0
        and duplicate_lines_count == 0
    )

    metrics = {
        "date": target_date,
        "row_count": row_count,
        "null_keys_count": null_keys_count,
        "duplicate_lines_count": duplicate_lines_count,
        "passed": passed,
    }
    context["ti"].xcom_push(key="dq_metrics", value=metrics)

    return "silver_to_gold" if passed else "quality_failed"


repair_hive_command = (
    f"beeline -u '{HIVE_JDBC_URL}' -n root "
    "-e \"CREATE DATABASE IF NOT EXISTS ecom_gold; MSCK REPAIR TABLE ecom_gold.fact_sales;\""
)

build_kpis_command = (
    f"beeline -u '{HIVE_JDBC_URL}' -n root -f {KPI_SQL_FILE}"
)


with DAG(
    dag_id="ecom_batch_pipeline",
    description="Daily E-commerce batch pipeline from raw/API to Silver, Gold, partitions, and KPIs",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    params={
        "business_date": Param(
            default="2017-03-01",
            type="string",
            description="Historical batch date before cutoff (YYYY-MM-DD)",
        )
    },
    tags=["ecommerce", "batch", "hive", "spark"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_raw_files = SSHOperator(
        task_id="check_raw_files",
        ssh_conn_id=SSH_CONN_ID,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=(
            f"hdfs dfs -test -e {HDFS_BASE_PATH}/raw/files/orders && "
            f"hdfs dfs -test -e {HDFS_BASE_PATH}/raw/files/order_items && "
            f"echo 'Raw files verified for {TARGET_DATE_EXPR}'"
        ),
    )

    extract_api = SSHOperator(
        task_id="extract_api",
        ssh_conn_id=SSH_CONN_ID,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=f"python {API_EXTRACT_SCRIPT} {TARGET_DATE_EXPR}",
    )

    raw_to_silver = SSHOperator(
        task_id="raw_to_silver",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=1200,
        retries=SPARK_DEFAULTS["retries"],
        retry_delay=SPARK_DEFAULTS["retry_delay"],
        execution_timeout=SPARK_DEFAULTS["execution_timeout"],
        command=(
            f"spark-submit --master yarn --deploy-mode client {SPARK_LIGHT_OPTS} "
            f"{RAW_TO_SILVER_SCRIPT} {TARGET_DATE_EXPR}"
        ),
    )

    branch = BranchPythonOperator(
        task_id="quality_check",
        python_callable=run_quality_check,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
    )

    silver_to_gold = SSHOperator(
        task_id="silver_to_gold",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=1200,
        retries=SPARK_DEFAULTS["retries"],
        retry_delay=SPARK_DEFAULTS["retry_delay"],
        execution_timeout=SPARK_DEFAULTS["execution_timeout"],
        command=(
            f"spark-submit --master yarn --deploy-mode client {SPARK_LIGHT_OPTS} "
            f"{SILVER_TO_GOLD_SCRIPT} {TARGET_DATE_EXPR}"
        ),
    )

    repair_hive_partitions = SSHOperator(
        task_id="repair_hive_partitions",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=600,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=repair_hive_command,
    )

    build_kpis = SSHOperator(
        task_id="build_kpis",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=600,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=build_kpis_command,
    )

    quality_failed = EmptyOperator(task_id="quality_failed")

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    start >> [check_raw_files, extract_api] >> raw_to_silver >> branch
    branch >> silver_to_gold >> repair_hive_partitions >> build_kpis >> end
    branch >> quality_failed >> end