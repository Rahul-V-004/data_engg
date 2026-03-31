# IoT Sensor ETL Pipeline — AWS S3 → Lambda → DynamoDB

A serverless ETL pipeline that ingests IoT sensor data from the **Open-Meteo API** (free, no API key), uploads it to **S3**, which triggers an **AWS Lambda** function to extract, transform, and load the data into **DynamoDB**.

## Architecture

```
Open-Meteo API                    AWS Cloud
┌──────────┐      ┌─────────────────────────────────────────────────┐
│  Free     │      │                                                 │
│  Weather  │      │   ┌──────────┐  S3 Event   ┌──────────────┐   │
│  API      │─CSV─▶│   │ S3 Bucket│────────────▶│    Lambda     │   │
│           │      │   │ /raw-data│  (trigger)  │  ETL Handler  │   │
└──────────┘      │   └──────────┘             └──────┬───────┘   │
                   │                                    │           │
  fetch_data.py    │                    ┌───────────────┼──────┐   │
  (local script)   │                    ▼               ▼      │   │
                   │            ┌──────────────┐ ┌───────────┐ │   │
                   │            │  DynamoDB     │ │ DynamoDB  │ │   │
                   │            │  Readings     │ │ Alerts    │ │   │
                   │            └──────────────┘ └───────────┘ │   │
                   │                                            │   │
                   └─────────────────────────────────────────────────┘
```

## What the Pipeline Does

### 1. **Extract** (S3 → Lambda)
- Lambda is triggered when a `.csv` file is uploaded to `s3://<bucket>/raw-data/`
- Reads and parses the CSV file from S3

### 2. **Transform** (Lambda)
- Converts string fields to proper numeric types (Decimal for DynamoDB)
- Adds derived fields:
  - `temperature_f` — Fahrenheit conversion
  - `temperature_category` — FREEZING / COLD / NORMAL / WARM / HOT
- Detects anomalies and generates alerts:
  - `HIGH_TEMPERATURE` (> 40°C)
  - `LOW_TEMPERATURE` (< -10°C)
  - `HIGH_HUMIDITY` (> 85%)
  - `LOW_PRESSURE` (< 1000 hPa)
- Adds processing metadata (`record_id`, `processed_at`)

### 3. **Load** (Lambda → DynamoDB)
- Writes transformed records to `IoTSensorReadings` table
- Writes alert records to `IoTSensorAlerts` table
- Uses DynamoDB batch writes for efficiency

## Data Source

Uses the **[Open-Meteo API](https://open-meteo.com/)** — a free, open-source weather API:
- No API key required
- Fetches real hourly data (temperature, humidity, pressure, wind speed)
- Data from 5 cities simulating IoT sensor locations: San Jose, New York, London, Tokyo, Sydney

## Prerequisites

- An **AWS account** (Free Tier eligible — [sign up](https://aws.amazon.com/))
- **Python 3.11+** with `boto3` installed on your local machine
- **AWS CLI** installed and configured (for uploading data from your machine)

## Project Structure

```
aws-etl-pipeline/
├── fetch_data.py              # Data fetcher: Open-Meteo API → CSV → S3
├── requirements.txt           # Python dependencies (local script)
├── lambda_function/
│   └── etl_handler.py         # Lambda function code (copy-paste into AWS Console)
├── sample_data/               # Generated CSV files (created by fetch_data.py)
└── README.md
```

---

# Step-by-Step Setup (AWS Console)

## Step 1: Create an AWS Account

1. Go to https://aws.amazon.com/ and click **"Create an AWS Account"**
2. Follow the sign-up wizard (email, password, payment method)
3. Select the **Free Tier** plan
4. Once done, sign in to the **AWS Management Console** at https://console.aws.amazon.com/

---

## Step 2: Create the DynamoDB Tables

We need two tables — one for sensor readings, one for alerts.

### Table 1: IoTSensorReadings

1. Go to **AWS Console** → search **"DynamoDB"** → click **DynamoDB**
2. Click **"Create table"**
3. Fill in:
   - **Table name**: `IoTSensorReadings`
   - **Partition key**: `device_id` (String)
   - **Sort key**: `timestamp` (String)
4. Under **Table settings**, select **"Customize settings"**
5. Under **Read/write capacity settings**, select **"On-demand"** (this is free tier friendly and scales automatically)
6. Leave everything else as default
7. Click **"Create table"**
8. Wait until the status shows **"Active"**

### Table 2: IoTSensorAlerts

1. Click **"Create table"** again
2. Fill in:
   - **Table name**: `IoTSensorAlerts`
   - **Partition key**: `alert_id` (String)
   - **Sort key**: `created_at` (String)
3. **Read/write capacity**: **On-demand**
4. Click **"Create table"**
5. Wait until **"Active"**

> You should now see 2 tables in DynamoDB: `IoTSensorReadings` and `IoTSensorAlerts`

---

## Step 3: Create the S3 Bucket

1. Go to **AWS Console** → search **"S3"** → click **S3**
2. Click **"Create bucket"**
3. Fill in:
   - **Bucket name**: `iot-sensor-etl-demo` (must be globally unique — add your name, e.g. `iot-sensor-etl-demo-john`)
   - **AWS Region**: Choose your nearest region (e.g., `us-west-2`)
4. Leave all other settings as default (Block all public access = ON is fine)
5. Click **"Create bucket"**
6. Open the newly created bucket
7. Click **"Create folder"**
   - Folder name: `raw-data`
   - Click **"Create folder"**

> Your bucket now has a `raw-data/` prefix where CSV files will be uploaded

---

## Step 4: Create the IAM Role for Lambda

Lambda needs permission to read from S3 and write to DynamoDB.

1. Go to **AWS Console** → search **"IAM"** → click **IAM**
2. In the left sidebar, click **"Roles"**
3. Click **"Create role"**
4. Select:
   - **Trusted entity type**: AWS service
   - **Use case**: Lambda
   - Click **"Next"**
5. Add these permission policies (search and check each one):
   - `AmazonS3ReadOnlyAccess`
   - `AmazonDynamoDBFullAccess`
   - `CloudWatchLogsFullAccess` (so Lambda can write logs)
6. Click **"Next"**
7. Fill in:
   - **Role name**: `iot-etl-lambda-role`
   - **Description**: "Role for IoT ETL Lambda function"
8. Click **"Create role"**

> Remember this role name — you'll select it when creating the Lambda function

---

## Step 5: Create the Lambda Function

1. Go to **AWS Console** → search **"Lambda"** → click **Lambda**
2. Click **"Create function"**
3. Select **"Author from scratch"**
4. Fill in:
   - **Function name**: `iot-etl-processor`
   - **Runtime**: Python 3.11
   - **Architecture**: x86_64
5. Under **Permissions** → **Change default execution role**:
   - Select **"Use an existing role"**
   - Choose: `iot-etl-lambda-role` (the role you created in Step 4)
6. Click **"Create function"**

### Upload the Code

1. On the Lambda function page, scroll down to the **"Code"** section
2. You'll see a file called `lambda_function.py` — **delete all its contents**
3. Open the file `lambda_function/etl_handler.py` from this project
4. **Copy the entire contents** and paste it into the Lambda code editor
5. **Rename the file**:
   - Right-click `lambda_function.py` in the left panel → Rename → `etl_handler.py`
6. Click **"Deploy"** (the orange button)

### Update the Handler Setting

1. Still on the **"Code"** tab, scroll down to **"Runtime settings"**
2. Click **"Edit"**
3. Change **Handler** from `lambda_function.lambda_handler` to:
   ```
   etl_handler.lambda_handler
   ```
4. Click **"Save"**

> This tells Lambda which file and function to call. The format is `<filename>.<function_name>`.

> **Note on dependencies:** The Lambda code only uses `boto3` and Python standard libraries (`csv`, `json`, `uuid`, `decimal`, etc.). These are **all pre-installed** in the AWS Lambda Python 3.11 runtime — no extra packages or layers needed.

### Configure Environment Variables

1. Go to the **"Configuration"** tab
2. Click **"Environment variables"** in the left sidebar
3. Click **"Edit"** → **"Add environment variable"**
4. Add these two:
   - Key: `DYNAMODB_TABLE` → Value: `IoTSensorReadings`
   - Key: `ALERTS_TABLE` → Value: `IoTSensorAlerts`
5. Click **"Save"**

### Increase Timeout

1. Still on the **"Configuration"** tab
2. Click **"General configuration"** in the left sidebar
3. Click **"Edit"**
4. Change **Timeout** from 3 seconds to **1 minute** (1 min 0 sec)
5. Change **Memory** to **512 MB**
6. Click **"Save"**

---

## Step 6: Add the S3 Trigger

This connects S3 to Lambda — so uploading a CSV automatically runs the ETL.

1. On the Lambda function page, click **"Add trigger"**
2. Select **"S3"** from the dropdown
3. Fill in:
   - **Bucket**: Select your bucket (`iot-sensor-etl-demo-john` or whatever you named it)
   - **Event types**: Select **"All object create events"** (`s3:ObjectCreated:*`)
   - **Prefix**: `raw-data/`
   - **Suffix**: `.csv`
4. Check the **acknowledgment checkbox** at the bottom
5. Click **"Add"**

> Now any `.csv` file uploaded to `raw-data/` in your S3 bucket will trigger the Lambda!

---

## Step 7: Fetch Data and Trigger the Pipeline

Back on your **local machine**:

```bash
# Install boto3
pip install boto3

# Configure AWS CLI with your credentials
aws configure
# Enter: Access Key ID, Secret Access Key, Region, Output format (json)

# Fetch real weather data and upload to S3
python fetch_data.py --bucket <your-bucket-name> --days 3
```

Replace `<your-bucket-name>` with the bucket you created (e.g., `iot-sensor-etl-demo-john`).

This will:
1. Fetch real weather data from Open-Meteo API for 5 cities
2. Save a CSV locally in `sample_data/`
3. Upload the CSV to `s3://<your-bucket>/raw-data/`
4. The S3 upload automatically triggers the Lambda function

### Test Locally First (Optional)

```bash
# Just save CSV locally, no AWS needed
python fetch_data.py --local-only --days 3
```

---

## Step 8: Verify the Results

### Check Lambda Logs

1. Go to **Lambda** → your function → **"Monitor"** tab
2. Click **"View CloudWatch logs"**
3. Click the latest log stream
4. You should see logs like:
   ```
   EXTRACT: Parsed 960 records from CSV
   TRANSFORM: 960 records transformed, 45 alerts generated, 0 skipped
   LOAD: Successfully wrote 960 records to IoTSensorReadings
   LOAD: Successfully wrote 45 records to IoTSensorAlerts
   ```

### Check DynamoDB Data

1. Go to **DynamoDB** → **Tables** → `IoTSensorReadings`
2. Click **"Explore table items"**
3. You should see transformed records with fields like:
   - `device_id`, `timestamp`, `location`
   - `temperature_c`, `temperature_f`, `temperature_category`
   - `humidity_pct`, `pressure_hpa`, `wind_speed_kmh`
   - `processed_at`

4. Go to **DynamoDB** → **Tables** → `IoTSensorAlerts`
5. Click **"Explore table items"**
6. You should see alert records with:
   - `alert_types` (e.g., HIGH_TEMPERATURE, HIGH_HUMIDITY)
   - `severity` (CRITICAL or WARNING)

---

## Cleanup (After Demo)

To avoid any charges, delete everything:

1. **S3**: Open your bucket → select all files → **Delete** → then **Delete bucket**
2. **Lambda**: Go to Lambda → select `iot-etl-processor` → **Actions** → **Delete**
3. **DynamoDB**: Go to DynamoDB → select each table → **Delete table**
4. **IAM Role**: Go to IAM → Roles → select `iot-etl-lambda-role` → **Delete**

## Cost

With AWS Free Tier, this entire demo costs **$0**:
- **S3**: 5 GB free storage
- **Lambda**: 1M free requests/month
- **DynamoDB**: 25 GB free storage
