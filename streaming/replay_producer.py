from confluent_kafka import Producer
from datetime import datetime
import argparse
import csv
import json
import time


def delivery_report(err, msg):
    if err:
        print(f"❌ Failed to deliver message: {err}")
    else:
        key_str = msg.key().decode("utf-8") if msg.key() else ""
        print(
            f"✅ Sent key={key_str} to {msg.topic()} "
            f"[partition {msg.partition()} @ offset {msg.offset()}]"
        )


def parse_args():
    parser = argparse.ArgumentParser(description="Replay live Olist orders to Kafka")
    parser.add_argument(
        "--bootstrap-servers",
        default="kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092",
        help="Kafka bootstrap servers",
    )
    parser.add_argument("--topic", default="ecom.orders", help="Target Kafka topic")
    parser.add_argument(
        "--orders-file",
        default="/opt/E-commerce_Project/Project_Files_Data/olist_orders_dataset.csv",
        help="Path to olist_orders_dataset.csv",
    )
    parser.add_argument(
        "--items-file",
        default="/opt/E-commerce_Project/Project_Files_Data/olist_order_items_dataset.csv",
        help="Path to olist_order_items_dataset.csv",
    )
    parser.add_argument(
        "--cutoff-date",
        default="2018-08-01",
        help="Only replay orders strictly after this date (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=2.0,
        help="Messages per second (e.g. 2.0)",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=50,
        help="Max messages to send (0 for all matching events)",
    )
    return parser.parse_args()


def parse_order_ts(raw_ts):
    raw_ts = (raw_ts or "").strip()
    if not raw_ts:
        return None, None

    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%m/%d/%Y %H:%M",
        "%m/%d/%Y %H:%M:%S",
    ]
    for fmt in formats:
        try:
            dt = datetime.strptime(raw_ts, fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.strftime("%Y-%m-%d")
        except ValueError:
            continue

    return raw_ts, raw_ts[:10]


def load_items_by_order(items_file):
    items_map = {}
    with open(items_file, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            order_id = (row.get("order_id") or "").strip()
            if not order_id:
                continue

            price = float(row.get("price") or 0.0)
            freight = float(row.get("freight_value") or 0.0)
            quantity = 1
            line_amount = round(price + freight, 2)

            items_map.setdefault(order_id, []).append({
                "order_item_id": (row.get("order_item_id") or "").strip(),
                "product_id": (row.get("product_id") or "").strip(),
                "seller_id": (row.get("seller_id") or "").strip(),
                "quantity": quantity,
                "unit_price": round(price, 2),
                "freight_value": round(freight, 2),
                "line_amount": line_amount,
            })
    return items_map


def build_live_events(orders_file, items_file, cutoff_date):
    items_map = load_items_by_order(items_file)
    events = []

    with open(orders_file, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            order_ts, order_date = parse_order_ts(row.get("order_purchase_timestamp"))
            if not order_date or order_date <= cutoff_date:
                continue

            order_id = (row.get("order_id") or "").strip()
            customer_id = (row.get("customer_id") or "").strip()
            order_status = (row.get("order_status") or "unknown").strip()

            if not order_id or not customer_id:
                continue

            matched_items = items_map.get(order_id)
            if matched_items:
                for item in matched_items:
                    events.append({
                        "order_id": order_id,
                        "order_item_id": item["order_item_id"],
                        "customer_id": customer_id,
                        "product_id": item["product_id"],
                        "seller_id": item["seller_id"],
                        "order_ts": order_ts,
                        "order_date": order_date,
                        "order_status": order_status,
                        "quantity": item["quantity"],
                        "unit_price": item["unit_price"],
                        "freight_value": item["freight_value"],
                        "line_amount": item["line_amount"],
                    })
            else:
                events.append({
                    "order_id": order_id,
                    "order_item_id": "",
                    "customer_id": customer_id,
                    "product_id": "",
                    "seller_id": "",
                    "order_ts": order_ts,
                    "order_date": order_date,
                    "order_status": order_status,
                    "quantity": 1,
                    "unit_price": 0.0,
                    "freight_value": 0.0,
                    "line_amount": 0.0,
                })

    events.sort(key=lambda x: x["order_ts"] or "")
    return events


def main():
    args = parse_args()

    producer_config = {
        "bootstrap.servers": args.bootstrap_servers,
        "acks": "all",
    }
    producer = Producer(producer_config)

    events = build_live_events(args.orders_file, args.items_file, args.cutoff_date)
    if args.max_messages > 0:
        events = events[: args.max_messages]

    delay = (1.0 / args.rate) if args.rate > 0 else 0.0
    sent_count = 0

    try:
        for event in events:
            payload = json.dumps(event).encode("utf-8")
            key = event["customer_id"].encode("utf-8")

            producer.produce(
                topic=args.topic,
                key=key,
                value=payload,
                callback=delivery_report,
            )
            producer.poll(0)
            sent_count += 1

            if delay > 0:
                time.sleep(delay)

    except KeyboardInterrupt:
        print("\n🛑 Stopped by user (Ctrl+C). Flushing remaining messages...")

    finally:
        producer.flush()
        print(f"Done. Total messages produced: {sent_count}")


if __name__ == "__main__":
    main()