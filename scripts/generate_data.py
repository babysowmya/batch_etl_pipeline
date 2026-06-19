import json
import random
import uuid
from datetime import datetime, timedelta
import boto3
from botocore.client import Config
import io

# MinIO connection
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin123",
    config=Config(signature_version="s3v4"),
)

EVENTS = ["page_view", "click", "purchase", "add_to_cart", "search"]
PRODUCTS = ["laptop", "phone", "tablet", "headphones", "keyboard", "mouse"]
PAGES = ["/home", "/products", "/cart", "/checkout", "/search", "/about"]

def create_buckets():
    for bucket in ["bronze", "silver", "gold"]:
        try:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket: {bucket}")
        except Exception as e:
            print(f"Bucket {bucket} already exists or error: {e}")

def generate_event(date):
    ts = date + timedelta(
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59)
    )
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 10000)}",
        "event_type": random.choice(EVENTS),
        "product": random.choice(PRODUCTS) if random.random() > 0.4 else None,
        "page": random.choice(PAGES),
        "amount": round(random.uniform(10, 1500), 2) if random.random() > 0.7 else None,
        "timestamp": ts.isoformat(),
        "session_id": str(uuid.uuid4()),
        "country": random.choice(["IN", "US", "UK", "DE", "AU"]),
    }

def generate_and_upload(num_events=1_000_000, days_back=7):
    create_buckets()
    base_date = datetime.now()

    for day_offset in range(days_back):
        date = base_date - timedelta(days=day_offset)
        daily_events = num_events // days_back
        events = [generate_event(date) for _ in range(daily_events)]

        # Write as newline-delimited JSON
        content = "\n".join(json.dumps(e) for e in events)
        key = f"events/year={date.year}/month={date.month:02d}/day={date.day:02d}/events.json"

        s3.put_object(
            Bucket="bronze",
            Key=key,
            Body=content.encode("utf-8")
        )
        print(f"Uploaded {daily_events} events for {date.date()} → bronze/{key}")

if __name__ == "__main__":
    generate_and_upload()