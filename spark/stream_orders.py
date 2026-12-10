import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def parse_args():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming for ecom.orders")
    parser.add_argument(
        "--bootstrap-servers",
        default="kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092",
        help="Kafka bootstrap servers",
    )
    parser.add_argument("--topic", default="ecom.orders", help="Kafka topic name")
    parser.add_argument(
        "--hdfs-base",
        default="hdfs://master:9000/data/ecom",
        help="Base HDFS path for /data/ecom",
    )
    return parser.parse_args()


order_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_item_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("seller_id", StringType(), True),
    StructField("order_ts", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("order_status", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True),
    StructField("line_amount", DoubleType(), True),
])


def main():
    args = parse_args()
    hdfs_base = args.hdfs_base.rstrip("/")
    stream_path = f"{hdfs_base}/stream/orders"
    parquet_ckpt = f"{hdfs_base}/checkpoints/orders"
    console_ckpt = f"{hdfs_base}/checkpoints/stream_orders"

    spark = (
        SparkSession.builder
        .appName("Ecom Stream Orders")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    orders_df = (
        kafka_df
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.from_json(F.col("value").cast("string"), order_schema).alias("v"),
        )
        .select("kafka_key", "kafka_partition", "kafka_offset", "v.*")
        .withColumn("event_ts", F.to_timestamp(F.col("order_ts"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn(
            "event_date",
            F.coalesce(F.col("order_date"), F.date_format(F.col("event_ts"), "yyyy-MM-dd")),
        )
        .filter(
            F.col("order_id").isNotNull() & (F.trim(F.col("order_id")) != "")
            & F.col("customer_id").isNotNull() & (F.trim(F.col("customer_id")) != "")
            & F.col("event_ts").isNotNull()
            & F.col("event_date").isNotNull()
            & (F.coalesce(F.col("quantity"), F.lit(0)) > 0)
            & (F.coalesce(F.col("line_amount"), F.lit(0.0)) >= 0.0)
        )
    )

    parquet_query = (
        orders_df.writeStream
        .format("parquet")
        .partitionBy("event_date")
        .option("path", stream_path)
        .option("checkpointLocation", parquet_ckpt)
        .outputMode("append")
        .start()
    )

    revenue_console_query = (
        orders_df
        .withWatermark("event_ts", "10 minutes")
        .groupBy(F.window(F.col("event_ts"), "5 minutes"))
        .agg(
            F.count("*").alias("orders_count"),
            F.round(F.sum("line_amount"), 2).alias("revenue_5m"),
        )
        .writeStream
        .format("console")
        .option("truncate", "false")
        .outputMode("update")
        .option("checkpointLocation", console_ckpt)
        .start()
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()