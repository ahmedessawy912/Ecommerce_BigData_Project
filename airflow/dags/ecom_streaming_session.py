from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator

SSH_CONN_ID = "ssh_master"
HDFS_BASE_PATH = Variable.get("hdfs_base_path", default_var="/data/ecom")
HIVE_JDBC_URL = Variable.get(
    "hive_jdbc_url", default_var="jdbc:hive2://hive-server:10000"
)
KAFKA_BROKERS = Variable.get(
    "kafka_bootstrap_servers",
    default_var="kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092",
)
KAFKA_TOPIC = Variable.get("kafka_orders_topic", default_var="ecom.orders")

PROJECT_DIR = "/opt/E-commerce_Project"
PRODUCER_SCRIPT = f"{PROJECT_DIR}/streaming/replay_producer.py"
STREAM_JOB_SCRIPT = f"{PROJECT_DIR}/spark/stream_orders.py"
STREAM_DDL_FILE = f"{PROJECT_DIR}/hive/ddl/02_create_stream_orders.sql"

KAFKA_PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.1"

STREAM_SPARK_OPTS = (
    "--master yarn --deploy-mode client "
    "--driver-memory 512m "
    "--conf spark.driver.extraJavaOptions='-Dderby.system.home=/root' "
    "--conf spark.sql.warehouse.dir='file:/root/spark-warehouse' "
    "--conf spark.yarn.am.memory=512m "
    "--conf spark.yarn.am.memoryOverhead=256m "
    "--conf spark.executor.memory=512m "
    "--conf spark.executor.memoryOverhead=256m "
    "--conf spark.executor.instances=1 "
    "--conf spark.executor.cores=1 "
    "--conf spark.sql.shuffle.partitions=2"
)

NUM_MESSAGES_EXPR = (
    "{{ dag_run.conf.get('num_messages') "
    "if dag_run and dag_run.conf and dag_run.conf.get('num_messages') "
    "else params.get('num_messages', 30) }}"
)

MSG_RATE_EXPR = (
    "{{ dag_run.conf.get('rate') "
    "if dag_run and dag_run.conf and dag_run.conf.get('rate') "
    "else params.get('rate', 2.0) }}"
)

CUTOFF_DATE_EXPR = (
    "{{ dag_run.conf.get('cutoff_date') "
    "if dag_run and dag_run.conf and dag_run.conf.get('cutoff_date') "
    "else params.get('cutoff_date', '2018-08-01') }}"
)

WAIT_SECONDS_EXPR = (
    "{{ dag_run.conf.get('wait_seconds') "
    "if dag_run and dag_run.conf and dag_run.conf.get('wait_seconds') "
    "else params.get('wait_seconds', 40) }}"
)

default_args = {
    "owner": "data_eng",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=20),
}

SPARK_TASK_DEFAULTS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=25),
}

TASK_DEFAULTS = {
    "retries": 1,
    "retry_delay": timedelta(seconds=20),
    "execution_timeout": timedelta(minutes=10),
}


def count_stream_rows_remote(**context):
    hook = SSHHook(ssh_conn_id=SSH_CONN_ID, cmd_timeout=600)
    # Small Tez AM/container so the count fits in the memory left on YARN
    cmd = (
        f"beeline -u '{HIVE_JDBC_URL}' -n root --silent=true --outputformat=tsv "
        f"-e \"SET tez.am.resource.memory.mb=512; "
        f"SET tez.am.launch.cmd-opts=-Xmx384m; "
        f"SET hive.tez.container.size=512; "
        f"SET hive.tez.java.opts=-Xmx384m; "
        f"SELECT COUNT(*) FROM ecom_gold.stream_orders;\""
    )
    ssh_client = hook.get_conn()
    try:
        _, stdout, stderr = ssh_client.exec_command(cmd, timeout=600)
        exit_status = stdout.channel.recv_exit_status()
        out_text = stdout.read().decode("utf-8", errors="replace")
        err_text = stderr.read().decode("utf-8", errors="replace")
    finally:
        ssh_client.close()

    if exit_status != 0:
        raise RuntimeError(f"Failed counting ecom_gold.stream_orders: {err_text}")

    row_count = 0
    for line in out_text.splitlines():
        clean = line.strip().strip("'\"")
        if clean.isdigit():
            row_count = int(clean)

    metrics = {
        "topic": KAFKA_TOPIC,
        "hdfs_stream_path": f"{HDFS_BASE_PATH}/stream/orders",
        "stream_orders_row_count": row_count,
    }
    context["ti"].xcom_push(key="stream_metrics", value=metrics)
    return row_count


# The stream job is started in the background and fully detached from the SSH
# channel (nohup + setsid + all output redirected to the log file), so this
# task returns after a few seconds instead of hanging until the job ends.
START_STREAM_CMD = (
    "for pid in $(pgrep -f '[s]tream_orders\\.py' || true); do "
    "  if [ \"$pid\" != \"$$\" ] && [ \"$pid\" != \"$PPID\" ]; then "
    "    comm=$(ps -p \"$pid\" -o comm= 2>/dev/null || true); "
    "    if [ \"$comm\" != \"sshd\" ] && [ \"$comm\" != \"bash\" ]; then "
    "      kill -9 \"$pid\" 2>/dev/null || true; "
    "    fi; "
    "  fi; "
    "done; "
    "cat <<'EOF' > /tmp/run_stream_orders.sh\n"
    "#!/usr/bin/env bash\n"
    f"exec spark-submit {STREAM_SPARK_OPTS} --packages {KAFKA_PACKAGES} "
    f"{STREAM_JOB_SCRIPT} --bootstrap-servers {KAFKA_BROKERS} "
    f"--topic {KAFKA_TOPIC} --hdfs-base hdfs://master:9000{HDFS_BASE_PATH}\n"
    "EOF\n"
    "chmod +x /tmp/run_stream_orders.sh\n"
    "nohup setsid /tmp/run_stream_orders.sh > /tmp/stream_orders.log 2>&1 < /dev/null &\n"
    "sleep 3\n"
    "exit 0"
)

# Wait for the stream to flush, show the log, then stop the stream job
# (SIGTERM) so YARN has free resources for the Hive count that follows.
WAIT_AND_STOP_CMD = (
    f"sleep {WAIT_SECONDS_EXPR}; "
    "tail -n 25 /tmp/stream_orders.log; "
    "pkill -f '[s]tream_orders\\.py' || true; "
    "sleep 10; "
    "exit 0"
)


with DAG(
    dag_id="ecom_streaming_session",
    description="Manual streaming session: Kafka topic, Spark Structured Streaming on YARN, replay producer, Hive external table",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "num_messages": Param(default=30, type="integer", description="Number of live messages to replay"),
        "rate": Param(default=2.0, type="number", description="Messages per second"),
        "cutoff_date": Param(default="2018-08-01", type="string", description="Cutoff date YYYY-MM-DD"),
        "wait_seconds": Param(default=40, type="integer", description="Seconds to wait for stream flush"),
    },
    tags=["ecommerce", "streaming", "kafka", "spark", "hive"],
) as dag:

    create_topic = SSHOperator(
        task_id="create_topic",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=300,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=(
            f"python -c \""
            f"from confluent_kafka.admin import AdminClient, NewTopic; "
            f"admin = AdminClient({{'bootstrap.servers': '{KAFKA_BROKERS}'}}); "
            f"topic = NewTopic('{KAFKA_TOPIC}', num_partitions=3, replication_factor=3); "
            f"fs = admin.create_topics([topic]); "
            f"[fut.result() for t, fut in fs.items() if fut.exception() and 'TOPIC_ALREADY_EXISTS' not in str(fut.exception())]; "
            f"md = admin.list_topics(topic='{KAFKA_TOPIC}', timeout=15); "
            f"t_md = md.topics['{KAFKA_TOPIC}']; "
            f"print('Topic:', t_md.topic, 'Partitions:', len(t_md.partitions), 'RF:', len(t_md.partitions[0].replicas) if t_md.partitions else 0)"
            f"\""
        ),
    )

    start_stream_job = SSHOperator(
        task_id="start_stream_job",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=120,
        retries=SPARK_TASK_DEFAULTS["retries"],
        retry_delay=SPARK_TASK_DEFAULTS["retry_delay"],
        execution_timeout=SPARK_TASK_DEFAULTS["execution_timeout"],
        command=START_STREAM_CMD,
    )

    run_producer = SSHOperator(
        task_id="run_producer",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=300,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=(
            f"python {PRODUCER_SCRIPT} "
            f"--bootstrap-servers {KAFKA_BROKERS} "
            f"--topic {KAFKA_TOPIC} "
            f"--cutoff-date {CUTOFF_DATE_EXPR} "
            f"--rate {MSG_RATE_EXPR} "
            f"--max-messages {NUM_MESSAGES_EXPR}"
        ),
    )

    wait = SSHOperator(
        task_id="wait",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=300,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=WAIT_AND_STOP_CMD,
    )

    repair_stream_table = SSHOperator(
        task_id="repair_stream_table",
        ssh_conn_id=SSH_CONN_ID,
        cmd_timeout=300,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
        command=(
            f"beeline -u '{HIVE_JDBC_URL}' -n root -f {STREAM_DDL_FILE} && "
            f"beeline -u '{HIVE_JDBC_URL}' -n root -e \"MSCK REPAIR TABLE ecom_gold.stream_orders;\""
        ),
    )

    count_rows_in_hive = PythonOperator(
        task_id="count_rows_in_hive",
        python_callable=count_stream_rows_remote,
        retries=TASK_DEFAULTS["retries"],
        retry_delay=TASK_DEFAULTS["retry_delay"],
        execution_timeout=TASK_DEFAULTS["execution_timeout"],
    )

    create_topic >> start_stream_job >> run_producer >> wait >> repair_stream_table >> count_rows_in_hive