# Real-Time Stock Market Data Pipeline on AWS

A serverless, event-driven pipeline that streams live stock market data from Yahoo Finance into AWS Kinesis, processes and stores it in DynamoDB and S3, and triggers SNS alerts based on moving average trend detection.

![AWS](https://img.shields.io/badge/AWS-Serverless-orange?style=flat-square&logo=amazonaws)
![Python](https://img.shields.io/badge/Python-3.x-blue?style=flat-square&logo=python)
![Kinesis](https://img.shields.io/badge/Kinesis-Streaming-red?style=flat-square)
![DynamoDB](https://img.shields.io/badge/DynamoDB-NoSQL-blue?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-lightgrey?style=flat-square)

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Features](#features)
3. [Project Structure](#project-structure)
4. [Data Schema](#data-schema)
5. [Components](#components)
   - [Stock Data Producer](#1-stock-data-producer-stream_stock_datapy)
   - [Kinesis Consumer Lambda](#2-kinesis-consumer-lambda-lambda_functionpy)
   - [Trend Analyser Lambda](#3-trend-analyser-lambda-lambda_functionspy)
6. [AWS Infrastructure Setup](#aws-infrastructure-setup)
7. [Installation & Usage](#installation--usage)
8. [Configuration](#configuration)
9. [Computed Metrics](#computed-metrics)
10. [Trend Detection Logic](#trend-detection-logic)
11. [Dependencies](#dependencies)

---

## Architecture Overview

```
Yahoo Finance (yfinance)
        │
        ▼
stream_stock_data.py          ← runs locally or on EC2
        │  PUT record every 30s
        ▼
AWS Kinesis Data Stream
(stock-market-stream)
        │  triggers
        ▼
Lambda: lambda_function.py    ← Kinesis consumer
        │
        ├──► S3 Bucket         (raw JSON per tick)
        │    stock-market-data-bucket-ppk/raw-data/{symbol}/{timestamp}.json
        │
        └──► DynamoDB Table    (processed + enriched records)
             stock-market-data
                    │
                    │  polled every N minutes (EventBridge)
                    ▼
        Lambda: lambda_functions.py   ← trend analyser
                    │
                    ▼
              AWS SNS Topic           ← email / SMS alert
```

---

## Features

- **Live streaming** — fetches OHLCV data from Yahoo Finance every 30 seconds via `yfinance`
- **Kinesis ingestion** — records are partitioned by stock symbol for ordered processing
- **Dual storage** — raw JSON saved to S3; enriched records written to DynamoDB
- **Computed metrics** — price change, % change, simple moving average, anomaly flag
- **Trend detection** — SMA-5 / SMA-20 crossover logic triggers buy/sell SNS alerts
- **Serverless** — all processing runs on AWS Lambda with no servers to manage

---

## Project Structure

```
├── stream_stock_data.py      # Producer: fetches Yahoo Finance data → Kinesis
├── lambda_function.py        # Lambda 1: Kinesis consumer → S3 + DynamoDB
├── lambda_functions.py       # Lambda 2: Trend analyser → SNS alerts
├── schema.json               # Glue / Athena schema for S3 raw data
├── requirements.txt          # Python dependencies
└── README.md                 # This file
```

---

## Data Schema

Defined in `schema.json` for AWS Glue / Athena querying of S3 raw data.

| Field | Type | Description |
|---|---|---|
| `symbol` | `string` | Stock ticker (e.g. `AAPL`) |
| `timestamp` | `string` | UTC timestamp `YYYY-MM-DDTHH:MM:SSZ` |
| `open` | `double` | Opening price |
| `high` | `double` | Session high |
| `low` | `double` | Session low |
| `price` | `double` | Latest close price |
| `previous_close` | `double` | Previous session close |
| `volume` | `bigint` | Trade volume |

DynamoDB records additionally contain:

| Field | Type | Description |
|---|---|---|
| `change` | `Decimal` | Absolute price change from previous close |
| `change_percent` | `Decimal` | Percentage price change |
| `moving_average` | `Decimal` | Simple average of open, high, low, close |
| `anomaly` | `string` | `"Yes"` if `|change_percent|` > 5%, else `"No"` |

---

## Components

### 1. Stock Data Producer (`stream_stock_data.py`)

Runs as a continuous loop (locally or on EC2). Fetches the last 2 trading days from Yahoo Finance, extracts OHLCV fields for the most recent bar, and pushes a JSON record to Kinesis every 30 seconds.

```python
STREAM_NAME  = "stock-market-stream"
STOCK_SYMBOL = "AAPL"
DELAY_TIME   = 30   # seconds between each PUT
```

**Kinesis record structure:**

```json
{
  "symbol": "AAPL",
  "open": 189.45,
  "high": 191.20,
  "low": 188.90,
  "price": 190.30,
  "previous_close": 187.60,
  "change": 2.70,
  "change_percent": 1.44,
  "volume": 54321000,
  "timestamp": "2024-03-15T14:30:00Z"
}
```

---

### 2. Kinesis Consumer Lambda (`lambda_function.py`)

Triggered automatically by Kinesis on each new record batch.

**Processing steps:**

1. Base64-decode and JSON-parse the Kinesis payload
2. Save the raw record to S3 at `raw-data/{symbol}/{timestamp}.json`
3. Compute enriched metrics (change, %, moving average, anomaly flag)
4. Convert all floats to `Decimal` (DynamoDB requirement)
5. Write the enriched record to the `stock-market-data` DynamoDB table

**S3 key format:**

```
raw-data/AAPL/2024-03-15T14-30-00Z.json
```

**DynamoDB key structure:**

| Key | Type | Role |
|---|---|---|
| `symbol` | String | Partition key |
| `timestamp` | String | Sort key |

---

### 3. Trend Analyser Lambda (`lambda_functions.py`)

Scheduled via EventBridge (e.g. every 5 minutes). Queries DynamoDB for the last 5 minutes of data per symbol and applies SMA crossover logic.

**Moving average crossover signals:**

| Condition | Signal | SNS Message |
|---|---|---|
| SMA-5 crosses above SMA-20 | Uptrend | `"AAPL is in an Uptrend! Consider a buy opportunity."` |
| SMA-5 crosses below SMA-20 | Downtrend | `"AAPL is in a Downtrend! Consider selling."` |

Alerts are published to the configured SNS topic and delivered to all subscribers (email, SMS, or downstream Lambda).

---

## AWS Infrastructure Setup

### 1. Kinesis Data Stream

```bash
aws kinesis create-stream \
  --stream-name stock-market-stream \
  --shard-count 1
```

### 2. DynamoDB Table

```bash
aws dynamodb create-table \
  --table-name stock-market-data \
  --attribute-definitions \
      AttributeName=symbol,AttributeType=S \
      AttributeName=timestamp,AttributeType=S \
  --key-schema \
      AttributeName=symbol,KeyType=HASH \
      AttributeName=timestamp,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

### 3. S3 Bucket

```bash
aws s3 mb s3://stock-market-data-bucket-ppk
```

### 4. SNS Topic

```bash
aws sns create-topic --name stock-alerts
# Copy the returned TopicArn into lambda_functions.py → SNS_TOPIC_ARN
```

### 5. Lambda Functions

Deploy both Lambda files with the following IAM permissions:

| Lambda | Required Permissions |
|---|---|
| `lambda_function.py` | `kinesis:GetRecords`, `dynamodb:PutItem`, `s3:PutObject` |
| `lambda_functions.py` | `dynamodb:Query`, `sns:Publish` |

**Kinesis trigger** — attach `lambda_function.py` as a Kinesis event source:

```bash
aws lambda create-event-source-mapping \
  --function-name <KinesisConsumerFunctionName> \
  --event-source-arn <KinesisStreamARN> \
  --starting-position LATEST
```

**EventBridge schedule** — trigger `lambda_functions.py` every 5 minutes:

```
cron(0/5 * * * ? *)
```

---

## Installation & Usage

**1. Clone the repository**

```bash
git clone <repo-url>
cd <repo-folder>
```

**2. Install dependencies**

```bash
pip install -r requirements.txt
```

**3. Configure AWS credentials**

```bash
aws configure
# Enter: AWS Access Key ID, Secret Access Key, region (us-east-1), output format (json)
```

**4. Update all configuration values** — see [Configuration](#configuration) below.

**5. Deploy Lambda functions**

```bash
zip lambda_function.zip lambda_function.py
aws lambda update-function-code \
  --function-name <KinesisConsumerFunctionName> \
  --zip-file fileb://lambda_function.zip

zip lambda_functions.zip lambda_functions.py
aws lambda update-function-code \
  --function-name <TrendAnalyserFunctionName> \
  --zip-file fileb://lambda_functions.zip
```

**6. Start the producer**

```bash
python stream_stock_data.py
```

---

## Configuration

Update these values before deploying:

**`stream_stock_data.py`**

```python
STREAM_NAME  = "stock-market-stream"   # your Kinesis stream name
STOCK_SYMBOL = "AAPL"                  # ticker symbol to track
DELAY_TIME   = 30                      # seconds between each record
```

**`lambda_function.py`**

```python
DYNAMO_TABLE = "stock-market-data"
S3_BUCKET    = "stock-market-data-bucket-ppk"
```

**`lambda_functions.py`**

```python
TABLE_NAME    = "stock-market-data"
SNS_TOPIC_ARN = "<YOUR-SNS-TOPIC-ARN>"   # ← replace with your ARN
```

---

## Computed Metrics

All metrics are computed inside `lambda_function.py` before writing to DynamoDB.

| Metric | Formula |
|---|---|
| `change` | `price − previous_close` |
| `change_percent` | `(change / previous_close) × 100` |
| `moving_average` | `(open + high + low + price) / 4` |
| `anomaly` | `"Yes"` if `|change_percent|` > 5, else `"No"` |

---

## Trend Detection Logic

Implemented in `lambda_functions.py` using a 5-period and 20-period simple moving average over the last 5 minutes of DynamoDB records.

```
SMA-5 (prev) < SMA-20 (prev)  AND  SMA-5 (now) > SMA-20 (now)  →  Uptrend  (Buy signal)
SMA-5 (prev) > SMA-20 (prev)  AND  SMA-5 (now) < SMA-20 (now)  →  Downtrend (Sell signal)
```

A minimum of 20 records is required before any signal is computed to avoid false positives on sparse data.

---

## Dependencies

| Package | Purpose |
|---|---|
| `boto3` | AWS SDK — Kinesis, DynamoDB, S3, SNS clients |
| `yfinance` | Yahoo Finance OHLCV data fetcher |

Install with:

```bash
pip install -r requirements.txt
```

---

*Built as a serverless real-time data engineering project on AWS. For production use, consider adding Dead Letter Queues (DLQ) on Lambda, enabling Kinesis enhanced fan-out, and scoping IAM roles to least-privilege policies.*
