import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime
from typing import Any, Dict, List


DEFAULT_URL = "https://open.er-api.com/v6/latest/USD"
HDFS_BASE_DIR = "/data/ecom/raw/api/exchange_rate"


def parse_ingest_date(argv: List[str]) -> str:
    if len(argv) < 2:
        raise ValueError("Usage: api_extract.py <YYYY-MM-DD> [api_url]")
    date_str = argv[1].strip()
    datetime.strptime(date_str, "%Y-%m-%d")
    return date_str


def fetch_with_retry(url: str, timeout: int = 15, max_retries: int = 3, backoff_sec: float = 2.0) -> Dict[str, Any]:
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "Mozilla/5.0 (EcomPlatform-ING2)"},
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw_bytes = resp.read()
                payload = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("API response is not a JSON object")
                return payload
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
            last_err = exc
            print(f"[WARN] Attempt {attempt}/{max_retries} failed for {url}: {exc}")
            if attempt < max_retries:
                time.sleep(backoff_sec * attempt)
    raise RuntimeError(f"Failed to fetch API after {max_retries} attempts: {last_err}")


def build_jsonl_record(payload: Dict[str, Any], ingest_date: str, source_url: str) -> str:
    rates = payload.get("rates") if isinstance(payload.get("rates"), dict) else {}
    record = {
        "ingest_date": ingest_date,
        "source_url": source_url,
        "base_code": payload.get("base_code", "USD"),
        "result": payload.get("result"),
        "time_last_update_utc": payload.get("time_last_update_utc"),
        "brl_rate": rates.get("BRL"),
        "egp_rate": rates.get("EGP"),
        "eur_rate": rates.get("EUR"),
        "gbp_rate": rates.get("GBP"),
        "raw_payload": payload,
    }
    return json.dumps(record, ensure_ascii=False)


def upload_to_hdfs(local_jsonl_path: str, hdfs_target_dir: str) -> None:
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_target_dir], check=True)
    hdfs_file_path = f"{hdfs_target_dir.rstrip('/')}/exchange_rates.jsonl"
    subprocess.run(["hdfs", "dfs", "-put", "-f", local_jsonl_path, hdfs_file_path], check=True)
    print(f"[INFO] Uploaded JSONL to {hdfs_file_path}")


def main(argv: List[str]) -> None:
    ingest_date = parse_ingest_date(argv)
    api_url = argv[2].strip() if len(argv) >= 3 and argv[2].strip() else DEFAULT_URL

    payload = fetch_with_retry(api_url, timeout=15, max_retries=3, backoff_sec=2.0)
    jsonl_line = build_jsonl_record(payload, ingest_date=ingest_date, source_url=api_url)

    hdfs_target_dir = f"{HDFS_BASE_DIR}/ingest_date={ingest_date}"
    tmp_dir = tempfile.mkdtemp(prefix="ing2_api_")
    local_file = os.path.join(tmp_dir, "exchange_rates.jsonl")
    try:
        with open(local_file, "w", encoding="utf-8") as f:
            f.write(jsonl_line + "\n")
        upload_to_hdfs(local_file, hdfs_target_dir)
    finally:
        if os.path.exists(local_file):
            os.remove(local_file)
        if os.path.isdir(tmp_dir):
            os.rmdir(tmp_dir)


if __name__ == "__main__":
    main(sys.argv)