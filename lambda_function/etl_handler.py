"""
AWS Lambda ETL Handler
Triggered by S3 PUT events. Extracts CSV from S3, transforms the data,
and loads it into DynamoDB.

Pipeline: S3 (CSV) → Lambda (Extract/Transform/Load) → DynamoDB
"""

import csv
import io
import json
import os
import uuid
import logging
from datetime import datetime, timezone
from decimal import Decimal

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3_client = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")

TABLE_NAME = os.environ.get("DYNAMODB_TABLE", "IoTSensorReadings")
ALERTS_TABLE_NAME = os.environ.get("ALERTS_TABLE", "IoTSensorAlerts")


# ──────────────────────────────────────────────
# EXTRACT: Read CSV from S3
# ──────────────────────────────────────────────

def extract(bucket: str, key: str) -> list[dict]:
    """Download CSV from S3 and parse into list of dicts."""
    logger.info(f"EXTRACT: Reading s3://{bucket}/{key}")

    response = s3_client.get_object(Bucket=bucket, Key=key)
    content = response["Body"].read().decode("utf-8")

    reader = csv.DictReader(io.StringIO(content))
    rows = list(reader)

    logger.info(f"EXTRACT: Parsed {len(rows)} records from CSV")
    return rows


# ──────────────────────────────────────────────
# TRANSFORM: Clean, enrich, flag anomalies
# ──────────────────────────────────────────────

# Thresholds for anomaly detection
TEMP_HIGH_THRESHOLD = 40.0   # °C
TEMP_LOW_THRESHOLD = -10.0   # °C
HUMIDITY_HIGH_THRESHOLD = 85.0  # %
PRESSURE_LOW_THRESHOLD = 1000.0  # hPa


def classify_temperature(temp_c: float) -> str:
    """Classify temperature into a category."""
    if temp_c is None:
        return "UNKNOWN"
    if temp_c < 0:
        return "FREEZING"
    elif temp_c < 15:
        return "COLD"
    elif temp_c < 25:
        return "NORMAL"
    elif temp_c < 35:
        return "WARM"
    else:
        return "HOT"


def detect_alerts(record: dict) -> list[str]:
    """Detect anomalies and return list of alert types."""
    alerts = []
    temp = record.get("temperature_c")
    humidity = record.get("humidity_pct")
    pressure = record.get("pressure_hpa")

    if temp is not None:
        if temp > TEMP_HIGH_THRESHOLD:
            alerts.append("HIGH_TEMPERATURE")
        if temp < TEMP_LOW_THRESHOLD:
            alerts.append("LOW_TEMPERATURE")

    if humidity is not None and humidity > HUMIDITY_HIGH_THRESHOLD:
        alerts.append("HIGH_HUMIDITY")

    if pressure is not None and pressure < PRESSURE_LOW_THRESHOLD:
        alerts.append("LOW_PRESSURE")

    return alerts


def safe_decimal(value) -> Decimal | None:
    """Convert a value to Decimal for DynamoDB (floats not supported)."""
    if value is None or value == "" or value == "None":
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


def transform(raw_rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """
    Transform raw CSV rows:
    - Convert numeric fields to proper types
    - Add temperature classification
    - Convert Fahrenheit equivalent
    - Detect anomalies/alerts
    - Add processing metadata

    Returns: (transformed_records, alert_records)
    """
    logger.info(f"TRANSFORM: Processing {len(raw_rows)} records")

    transformed = []
    alerts = []
    skipped = 0

    for row in raw_rows:
        # Skip rows with missing critical fields
        if not row.get("device_id") or not row.get("timestamp"):
            skipped += 1
            continue

        # Parse numeric fields
        temp_c = safe_decimal(row.get("temperature_c"))
        humidity = safe_decimal(row.get("humidity_pct"))
        pressure = safe_decimal(row.get("pressure_hpa"))
        wind_speed = safe_decimal(row.get("wind_speed_kmh"))

        # Compute derived fields
        temp_f = None
        if temp_c is not None:
            temp_f = (temp_c * Decimal("1.8")) + Decimal("32")
            temp_f = temp_f.quantize(Decimal("0.01"))

        temp_category = classify_temperature(float(temp_c) if temp_c else None)

        # Build transformed record
        record = {
            "record_id": str(uuid.uuid4()),
            "device_id": row["device_id"],
            "timestamp": row["timestamp"],
            "location": row.get("location", "UNKNOWN"),
            "temperature_c": temp_c,
            "temperature_f": temp_f,
            "temperature_category": temp_category,
            "humidity_pct": humidity,
            "pressure_hpa": pressure,
            "wind_speed_kmh": wind_speed,
            "processed_at": datetime.now(timezone.utc).isoformat(),
        }

        # Remove None values (DynamoDB doesn't like None)
        record = {k: v for k, v in record.items() if v is not None}
        transformed.append(record)

        # Check for alerts
        alert_types = detect_alerts({
            "temperature_c": float(temp_c) if temp_c else None,
            "humidity_pct": float(humidity) if humidity else None,
            "pressure_hpa": float(pressure) if pressure else None,
        })

        if alert_types:
            alert_record = {
                "alert_id": str(uuid.uuid4()),
                "device_id": row["device_id"],
                "timestamp": row["timestamp"],
                "location": row.get("location", "UNKNOWN"),
                "alert_types": alert_types,
                "temperature_c": temp_c,
                "humidity_pct": humidity,
                "pressure_hpa": pressure,
                "severity": "CRITICAL" if any(
                    a in ["HIGH_TEMPERATURE", "LOW_TEMPERATURE"] for a in alert_types
                ) else "WARNING",
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            alert_record = {k: v for k, v in alert_record.items() if v is not None}
            alerts.append(alert_record)

    logger.info(
        f"TRANSFORM: {len(transformed)} records transformed, "
        f"{len(alerts)} alerts generated, {skipped} skipped"
    )
    return transformed, alerts


# ──────────────────────────────────────────────
# LOAD: Write to DynamoDB
# ──────────────────────────────────────────────

def load(records: list[dict], table_name: str):
    """Batch write records to DynamoDB."""
    if not records:
        logger.info(f"LOAD: No records to write to {table_name}")
        return 0

    table = dynamodb.Table(table_name)
    written = 0

    logger.info(f"LOAD: Writing {len(records)} records to {table_name}")

    # DynamoDB batch_write_item supports max 25 items per batch
    with table.batch_writer() as batch:
        for record in records:
            batch.put_item(Item=record)
            written += 1

    logger.info(f"LOAD: Successfully wrote {written} records to {table_name}")
    return written


# ──────────────────────────────────────────────
# LAMBDA HANDLER
# ──────────────────────────────────────────────

def lambda_handler(event, context):
    """
    Main Lambda entry point. Triggered by S3 PutObject events.
    """
    logger.info(f"Received event: {json.dumps(event, default=str)}")

    results = {
        "files_processed": 0,
        "records_transformed": 0,
        "alerts_generated": 0,
        "errors": [],
    }

    for record in event.get("Records", []):
        try:
            # Get S3 bucket and key from the event
            bucket = record["s3"]["bucket"]["name"]
            key = record["s3"]["object"]["key"]

            # Skip non-CSV files
            if not key.lower().endswith(".csv"):
                logger.info(f"Skipping non-CSV file: {key}")
                continue

            logger.info(f"Processing: s3://{bucket}/{key}")

            # === ETL Pipeline ===
            # 1. EXTRACT
            raw_rows = extract(bucket, key)

            # 2. TRANSFORM
            transformed_records, alert_records = transform(raw_rows)

            # 3. LOAD
            load(transformed_records, TABLE_NAME)
            load(alert_records, ALERTS_TABLE_NAME)

            results["files_processed"] += 1
            results["records_transformed"] += len(transformed_records)
            results["alerts_generated"] += len(alert_records)

            logger.info(
                f"Completed: {len(transformed_records)} records, "
                f"{len(alert_records)} alerts for {key}"
            )

        except Exception as e:
            error_msg = f"Error processing {record}: {str(e)}"
            logger.error(error_msg, exc_info=True)
            results["errors"].append(error_msg)

    logger.info(f"Pipeline complete: {json.dumps(results)}")
    return {
        "statusCode": 200,
        "body": json.dumps(results),
    }
