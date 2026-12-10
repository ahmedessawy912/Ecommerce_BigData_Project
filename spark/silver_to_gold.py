import sys
from datetime import datetime
from typing import List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CUTOFF_DATE = "2018-08-01"
HDFS_BASE = "hdfs://master:9000"
SILVER_BASE = f"{HDFS_BASE}/data/ecom/silver"
GOLD_BASE = f"{HDFS_BASE}/data/ecom/gold"
API_FX_BASE = f"{HDFS_BASE}/data/ecom/raw/api/exchange_rate"

FX_SCHEMA = StructType(
    [
        StructField("ingest_date", StringType(), True),
        StructField("base_code", StringType(), True),
        StructField("brl_rate", DoubleType(), True),
        StructField("egp_rate", DoubleType(), True),
        StructField("eur_rate", DoubleType(), True),
        StructField("gbp_rate", DoubleType(), True),
    ]
)


def parse_business_date(argv: List[str]) -> str:
    if len(argv) < 2:
        raise ValueError("Usage: silver_to_gold.py <YYYY-MM-DD>")
    date_str = argv[1].strip()
    dt = datetime.strptime(date_str, "%Y-%m-%d").date()
    cutoff = datetime.strptime(CUTOFF_DATE, "%Y-%m-%d").date()
    if dt >= cutoff:
        raise ValueError(
            f"Business date {date_str} must be strictly before cutoff {CUTOFF_DATE}"
        )
    return date_str


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ecom_silver_to_gold")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.cbo.enabled", "false")
        .getOrCreate()
    )


def read_silver_partition_or_latest(
    spark: SparkSession, entity: str, business_date: str
) -> DataFrame:
    part_path = f"{SILVER_BASE}/{entity}/order_date={business_date}"
    try:
        return spark.read.parquet(part_path)
    except Exception:
        return spark.read.parquet(f"{SILVER_BASE}/{entity}")


def main(argv: List[str]) -> None:
    business_date = parse_business_date(argv)
    spark = build_spark()

    try:
        orders_df = spark.read.parquet(f"{SILVER_BASE}/orders/order_date={business_date}")
        lines_df = spark.read.parquet(
            f"{SILVER_BASE}/order_lines/order_date={business_date}"
        )
        customers_df = read_silver_partition_or_latest(
            spark, "customers", business_date
        ).dropDuplicates(["customer_id"])
        products_df = read_silver_partition_or_latest(
            spark, "products", business_date
        ).dropDuplicates(["product_id"])

        fx_path = f"{API_FX_BASE}/ingest_date={business_date}"
        fx_df = (
            spark.read.schema(FX_SCHEMA)
            .json(fx_path)
            .filter(F.col("brl_rate").isNotNull() & (F.col("brl_rate") > 0))
            .select(
                F.col("base_code"),
                F.col("brl_rate").cast(DoubleType()).alias("brl_rate"),
                F.col("egp_rate").cast(DoubleType()).alias("egp_rate"),
            )
            .limit(1)
        )

        dim_product = (
            products_df.alias("p")
            .crossJoin(F.broadcast(fx_df).alias("fx"))
            .select(
                F.col("p.product_id").cast(StringType()).alias("product_id"),
                F.col("p.product_name").cast(StringType()).alias("product_name"),
                F.col("p.category").cast(StringType()).alias("category"),
                F.col("fx.base_code").cast(StringType()).alias("fx_base_code"),
                F.col("fx.brl_rate").alias("brl_per_usd"),
                F.col("fx.egp_rate").alias("egp_per_usd"),
                F.lit(business_date).cast(StringType()).alias("order_date"),
            )
            .dropDuplicates(["product_id"])
        )

        print("=== EXPLAIN dim_product (BroadcastHashJoin check) ===")
        dim_product.explain(mode="simple")

        day_customer_ids = orders_df.select("customer_id").distinct()
        dim_customer = (
            customers_df.alias("c")
            .join(
                F.broadcast(day_customer_ids).alias("dc"),
                on="customer_id",
                how="inner",
            )
            .select(
                F.col("customer_id").cast(StringType()).alias("customer_id"),
                F.col("c.country").cast(StringType()).alias("country"),
                F.col("c.city").cast(StringType()).alias("city"),
                F.lit(business_date).cast(StringType()).alias("order_date"),
            )
            .dropDuplicates(["customer_id"])
        )

        fact_sales = (
            lines_df.alias("l")
            .join(orders_df.alias("o"), on="order_id", how="inner")
            .crossJoin(F.broadcast(fx_df).alias("fx"))
            .select(
                F.col("l.order_id").cast(StringType()).alias("order_id"),
                F.col("l.product_id").cast(StringType()).alias("product_id"),
                F.col("o.customer_id").cast(StringType()).alias("customer_id"),
                F.col("o.order_ts").cast(TimestampType()).alias("order_ts"),
                F.col("o.order_status").cast(StringType()).alias("order_status"),
                F.col("l.quantity").cast(IntegerType()).alias("quantity"),
                F.col("l.unit_price").cast(DoubleType()).alias("unit_price"),
                F.col("l.line_amount").cast(DoubleType()).alias("line_amount"),
                F.round(F.col("l.unit_price") / F.col("fx.brl_rate"), 4)
                .cast(DoubleType())
                .alias("unit_price_usd"),
                F.round(F.col("l.line_amount") / F.col("fx.brl_rate"), 4)
                .cast(DoubleType())
                .alias("line_amount_usd"),
                F.lit(business_date).cast(StringType()).alias("order_date"),
            )
            .dropDuplicates(["order_id", "product_id", "quantity", "unit_price"])
        )

        print("=== EXPLAIN fact_sales (BroadcastHashJoin check) ===")
        fact_sales.explain(mode="simple")

        (
            dim_customer.coalesce(1)
            .write.mode("overwrite")
            .format("orc")
            .save(f"{GOLD_BASE}/dim_customer")
        )

        (
            dim_product.coalesce(1)
            .write.mode("overwrite")
            .format("orc")
            .save(f"{GOLD_BASE}/dim_product")
        )

        (
            fact_sales.coalesce(1)
            .write.mode("overwrite")
            .partitionBy("order_date")
            .format("orc")
            .save(f"{GOLD_BASE}/fact_sales")
        )

        print(f"Completed silver_to_gold for order_date={business_date}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv)