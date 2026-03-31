"""
Data Fetcher Script
Fetches real weather/sensor data from Open-Meteo API (free, no API key required),
saves it as CSV, and uploads to S3 to trigger the ETL Lambda pipeline.

Usage:
    python fetch_data.py --bucket <s3-bucket-name> [--days 7] [--local-only]
"""

import argparse
import csv
import io
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen, Request

try:
    import boto3
except ImportError:
    boto3 = None

# Cities to simulate IoT sensor locations
LOCATIONS = [
    {"name": "San Jose", "lat": 37.34, "lon": -121.89, "device_prefix": "SJ"},
    {"name": "New York", "lat": 40.71, "lon": -74.01, "device_prefix": "NY"},
    {"name": "London", "lat": 51.51, "lon": -0.13, "device_prefix": "LN"},
    {"name": "Tokyo", "lat": 35.68, "lon": 139.69, "device_prefix": "TK"},
    {"name": "Sydney", "lat": -33.87, "lon": 151.21, "device_prefix": "SY"},
]

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_weather_data(lat: float, lon: float, days: int = 7) -> dict:
    """Fetch hourly weather data from Open-Meteo API."""
    params = (
        f"?latitude={lat}&longitude={lon}"
        f"&hourly=temperature_2m,relative_humidity_2m,surface_pressure,wind_speed_10m"
        f"&past_days={days}&forecast_days=1"
        f"&timezone=UTC"
    )
    url = OPEN_METEO_URL + params
    print(f"  Fetching: {url}")
    req = Request(url, headers={"User-Agent": "ETL-Pipeline-Demo/1.0"})
    with urlopen(req, timeout=30) as response:
        return json.loads(response.read().decode())


def build_csv_rows(locations: list, days: int) -> list[dict]:
    """Fetch data for all locations and build CSV rows."""
    all_rows = []

    for loc in locations:
        print(f"Fetching data for {loc['name']} ({loc['lat']}, {loc['lon']})...")
        data = fetch_weather_data(loc["lat"], loc["lon"], days)

        hourly = data.get("hourly", {})
        times = hourly.get("time", [])
        temps = hourly.get("temperature_2m", [])
        humidities = hourly.get("relative_humidity_2m", [])
        pressures = hourly.get("surface_pressure", [])
        wind_speeds = hourly.get("wind_speed_10m", [])

        for i in range(len(times)):
            row = {
                "device_id": f"{loc['device_prefix']}-SENSOR-{(i % 3) + 1:03d}",
                "timestamp": times[i],
                "location": loc["name"],
                "temperature_c": temps[i] if i < len(temps) else None,
                "humidity_pct": humidities[i] if i < len(humidities) else None,
                "pressure_hpa": pressures[i] if i < len(pressures) else None,
                "wind_speed_kmh": wind_speeds[i] if i < len(wind_speeds) else None,
            }
            all_rows.append(row)

    return all_rows


def rows_to_csv_string(rows: list[dict]) -> str:
    """Convert list of dicts to CSV string."""
    if not rows:
        return ""
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def save_local(csv_string: str, filename: str):
    """Save CSV to local file."""
    os.makedirs("sample_data", exist_ok=True)
    filepath = os.path.join("sample_data", filename)
    with open(filepath, "w") as f:
        f.write(csv_string)
    print(f"Saved locally: {filepath}")
    return filepath


def upload_to_s3(csv_string: str, bucket: str, key: str):
    """Upload CSV string to S3."""
    if boto3 is None:
        raise RuntimeError("boto3 is required for S3 upload. Install it with: pip install boto3")
    s3 = boto3.client("s3")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=csv_string.encode("utf-8"),
        ContentType="text/csv",
    )
    print(f"Uploaded to S3: s3://{bucket}/{key}")


def main():
    parser = argparse.ArgumentParser(description="Fetch IoT sensor data and upload to S3")
    parser.add_argument("--bucket", type=str, help="S3 bucket name")
    parser.add_argument("--days", type=int, default=7, help="Number of past days to fetch (default: 7)")
    parser.add_argument("--local-only", action="store_true", help="Save locally only, skip S3 upload")
    args = parser.parse_args()

    if not args.local_only and not args.bucket:
        parser.error("--bucket is required unless --local-only is specified")

    print(f"Fetching {args.days} days of weather data for {len(LOCATIONS)} locations...\n")
    rows = build_csv_rows(LOCATIONS, args.days)
    print(f"\nTotal records: {len(rows)}")

    csv_string = rows_to_csv_string(rows)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    filename = f"iot_sensor_data_{timestamp}.csv"

    # Always save locally
    save_local(csv_string, filename)

    # Upload to S3 if not local-only
    if not args.local_only:
        s3_key = f"raw-data/{filename}"
        upload_to_s3(csv_string, args.bucket, s3_key)
        print(f"\nPipeline triggered! The S3 upload will invoke the Lambda function.")

    print("Done!")


if __name__ == "__main__":
    main()
