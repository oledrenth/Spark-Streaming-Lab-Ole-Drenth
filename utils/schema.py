"""CSV -> JSON transformation for the transaction events, plus the matching Spark schema.

One CSV row  ``1,103,171.07,2024-01-01 10:00:20``
becomes one Kafka message value
``{"transaction_id": 1, "user_id": 103, "amount": 171.07, "timestamp": "2024-01-01 10:00:20"}``
"""
import csv
import json
from typing import Dict, Iterator

FIELDS = ("transaction_id", "user_id", "amount", "timestamp")


def csv_row_to_event(row: Dict[str, str]) -> Dict:
    """Convert one csv.DictReader row (all strings) into a typed event dict."""
    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"].strip(),
    }


def event_to_json(event: Dict) -> str:
    return json.dumps(event, separators=(",", ":"))


def read_events(path: str) -> Iterator[Dict]:
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            yield csv_row_to_event(row)


def spark_schema():
    """Spark StructType for the JSON value (imported lazily so the producer needs no pyspark)."""
    from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                                   StructField, StructType)
    return StructType([
        StructField("transaction_id", IntegerType()),
        StructField("user_id", IntegerType()),
        StructField("amount", DoubleType()),
        StructField("timestamp", StringType()),  # cast to TimestampType in Spark
    ])
