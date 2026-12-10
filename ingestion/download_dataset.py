import os
import subprocess
from pathlib import Path
from typing import List

SOURCE_DIR = Path(os.getenv("RAW_LOCAL_DIR", "/opt/E-commerce_Project/Project_Files"))
HDFS_RAW_BASE = os.getenv("HDFS_RAW_BASE", "/data/ecom/raw/files")

ENTITY_FILES = {
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def run_cmd(cmd: List[str]) -> None:
    subprocess.run(cmd, check=True)


def upload_to_hdfs(local_file: Path, entity: str) -> None:
    hdfs_dir = f"{HDFS_RAW_BASE}/{entity}"
    run_cmd(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir])
    run_cmd(["hdfs", "dfs", "-put", "-f", str(local_file), f"{hdfs_dir}/"])


def main() -> None:
    for entity, filename in ENTITY_FILES.items():
        local_file = SOURCE_DIR / filename
        if not local_file.exists():
            raise FileNotFoundError(f"Missing dataset file: {local_file}")

        upload_to_hdfs(local_file, entity)
        print(f"Uploaded {filename} -> {HDFS_RAW_BASE}/{entity}/")


if __name__ == "__main__":
    main()