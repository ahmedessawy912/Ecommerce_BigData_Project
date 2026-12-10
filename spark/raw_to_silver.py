import sys
from datetime import datetime
from typing import List

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

CUTOFF_DATE = "2018-08-01"
HDFS_BASE = "hdfs://master:9000"
RAW_BASE = f"{HDFS_BASE}/data/ecom/raw/files"
SILVER_BASE = f"{HDFS_BASE}/data/ecom/silver"

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("customer_unique_id", StringType(), True),
        StructField("customer_zip_code_prefix", StringType(), True),
        StructField("customer_city", StringType(), True),
        StructField("customer_state", StringType(), True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("product_category_name", StringType(), True),
        StructField("product_name_lenght", StringType(), True),
        StructField("product_description_lenght", StringType(), True),
        StructField("product_photos_qty", StringType(), True),
        StructField("product_weight_g", StringType(), True),
        StructField("product_length_cm", StringType(), True),
        StructField("product_height_cm", StringType(), True),
        StructField("product_width_cm", StringType(), True),
    ]
)

CAT_TRANS_SCHEMA = StructType(
    [
        StructField("product_category_name", StringType(), True),
        StructField("product_category_name_english", StringType(), True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_purchase_timestamp", StringType(), True),
        StructField("order_approved_at", StringType(), True),
        StructField("order_delivered_carrier_date", StringType(), True),
        StructField("order_delivered_customer_date", StringType(), True),
        StructField("order_estimated_delivery_date", StringType(), True),
    ]
)

ORDER_ITEMS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("order_item_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("seller_id", StringType(), True),
        StructField("shipping_limit_date", StringType(), True),
        StructField("price", StringType(), True),
        StructField("freight_value", StringType(), True),
    ]
)


def parse_business_date(argv: List[str]) -> str:
    if len(argv) < 2:
        raise ValueError("Usage: raw_to_silver.py <YYYY-MM-DD>")
    date_str = argv[1].strip()
    dt = datetime.strptime(date_str, "%Y-%m-%d").date()
    cutoff = datetime.strptime(CUTOFF_DATE, "%Y-%m-%d").date()
    if dt >= cutoff:
        raise ValueError(
            f"Business date {date_str} must be strictly before cutoff {CUTOFF_DATE}"
        )
    return date_str


def main() -> None:
    business_date = parse_business_date(sys.argv)

    spark = (
        SparkSession.builder.appName(f"ecom_raw_to_silver_{business_date}")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    try:
        orders_raw = (
            spark.read.option("header", True)
            .schema(ORDERS_SCHEMA)
            .csv(f"{RAW_BASE}/orders/")
        )

        orders_silver = (
            orders_raw.withColumn(
                "order_ts", F.to_timestamp(F.col("order_purchase_timestamp"))
            )
            .withColumn("order_date", F.date_format(F.col("order_ts"), "yyyy-MM-dd"))
            .select(
                F.trim(F.col("order_id")).cast(StringType()).alias("order_id"),
                F.trim(F.col("customer_id")).cast(StringType()).alias("customer_id"),
                F.col("order_ts"),
                F.trim(F.col("order_status")).cast(StringType()).alias("order_status"),
                F.col("order_date").cast(StringType()).alias("order_date"),
            )
            .filter(
                F.col("order_id").isNotNull()
                & (F.col("order_id") != "")
                & F.col("customer_id").isNotNull()
                & (F.col("customer_id") != "")
                & F.col("order_ts").isNotNull()
                & (F.col("order_ts") < F.lit(f"{CUTOFF_DATE} 00:00:00"))
                & (F.col("order_date") == F.lit(business_date))
            )
            .dropDuplicates(["order_id"])
        )

        items_raw = (
            spark.read.option("header", True)
            .schema(ORDER_ITEMS_SCHEMA)
            .csv(f"{RAW_BASE}/order_items/")
        )

        order_lines_silver = (
            items_raw.select(
                F.trim(F.col("order_id")).cast(StringType()).alias("order_id"),
                F.trim(F.col("product_id")).cast(StringType()).alias("product_id"),
                F.lit(1).cast(IntegerType()).alias("quantity"),
                F.col("price").cast(DoubleType()).alias("unit_price"),
            )
            .join(
                orders_silver.select("order_id", "order_date"),
                on="order_id",
                how="inner",
            )
            .withColumn(
                "line_amount",
                (F.col("quantity") * F.col("unit_price")).cast(DoubleType()),
            )
            .select(
                "order_id",
                "product_id",
                "quantity",
                "unit_price",
                "line_amount",
                "order_date",
            )
            .filter(
                F.col("product_id").isNotNull()
                & (F.col("product_id") != "")
                & F.col("quantity").isNotNull()
                & (F.col("quantity") > 0)
                & F.col("unit_price").isNotNull()
                & (F.col("unit_price") >= 0.0)
                & F.col("line_amount").isNotNull()
                & (F.col("line_amount") >= 0.0)
            )
            .dropDuplicates(["order_id", "product_id", "quantity", "unit_price"])
        )

        customers_raw = (
            spark.read.option("header", True)
            .schema(CUSTOMERS_SCHEMA)
            .csv(f"{RAW_BASE}/customers/")
        )

        active_customer_ids = orders_silver.select("customer_id").distinct()

        customers_silver = (
            customers_raw.select(
                F.trim(F.col("customer_id")).cast(StringType()).alias("customer_id"),
                F.lit("Brazil").cast(StringType()).alias("country"),
                F.trim(F.col("customer_city")).cast(StringType()).alias("city"),
                F.trim(F.col("customer_state")).cast(StringType()).alias("state"),
            )
            .join(active_customer_ids, on="customer_id", how="inner")
            .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
            .withColumn("order_date", F.lit(business_date).cast(StringType()))
            .dropDuplicates(["customer_id"])
        )

        products_raw = (
            spark.read.option("header", True)
            .schema(PRODUCTS_SCHEMA)
            .csv(f"{RAW_BASE}/products/")
        )

        cat_trans_raw = (
            spark.read.option("header", True)
            .schema(CAT_TRANS_SCHEMA)
            .csv(f"{RAW_BASE}/category_translation/")
        )

        cat_trans = (
            cat_trans_raw.select(
                F.trim(F.col("product_category_name")).cast(StringType()).alias("cat_pt"),
                F.trim(F.col("product_category_name_english"))
                .cast(StringType())
                .alias("cat_en"),
            )
            .filter(F.col("cat_pt").isNotNull() & (F.col("cat_pt") != ""))
            .dropDuplicates(["cat_pt"])
        )

        active_product_ids = order_lines_silver.select("product_id").distinct()

        products_silver = (
            products_raw.select(
                F.trim(F.col("product_id")).cast(StringType()).alias("product_id"),
                F.trim(F.col("product_category_name"))
                .cast(StringType())
                .alias("product_category_name"),
            )
            .join(active_product_ids, on="product_id", how="inner")
            .join(cat_trans, F.col("product_category_name") == F.col("cat_pt"), how="left")
            .withColumn(
                "category",
                F.coalesce(
                    F.col("cat_en"), F.col("product_category_name"), F.lit("unknown")
                ).cast(StringType()),
            )
            .withColumn(
                "product_name",
                F.concat_ws(
                    " - ", F.col("category"), F.substring(F.col("product_id"), 1, 8)
                ).cast(StringType()),
            )
            .select("product_id", "product_name", "category")
            .filter(F.col("product_id").isNotNull() & (F.col("product_id") != ""))
            .withColumn("order_date", F.lit(business_date).cast(StringType()))
            .dropDuplicates(["product_id"])
        )

        for entity, df in [
            ("customers", customers_silver),
            ("products", products_silver),
            ("orders", orders_silver),
            ("order_lines", order_lines_silver),
        ]:
            (
                df.coalesce(1)
                .write.mode("overwrite")
                .partitionBy("order_date")
                .parquet(f"{SILVER_BASE}/{entity}")
            )

        print(
            f"Completed raw_to_silver for order_date={business_date} (cutoff={CUTOFF_DATE})"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()