# Backend Crypto Pipeline (Sans S3 Storage)

A real-time cryptocurrency pipeline that streams trades from the Binance WebSocket API, writes ticks to AWS DynamoDB, updates real-time price state in AWS MemoryDB (Redis), computes 1-minute OHLCV candles via a periodic PySpark job, and loads/upserts the results into AWS Redshift.

The pipeline includes a fully functional **Local Mock Mode** that allows end-to-end execution and testing locally without any AWS resources or active databases.

---

## Architecture Flow

```
+------------+       +------------+
|            |       |            |
|  Binance   |------>|  Aurora    |  (Reads active configuration pairs)
| WebSocket  |       |  Database  |
|            |       +------------+
+------+-----+
       |
       v (Parallel writes)
       +--------------------------------------------+
       |                                            |
       v                                            v
+------+------+                              +------+------+
|  MemoryDB   |  (Fast Real-Time Price Cache)|  DynamoDB   |  (Raw trade tick log)
|   (Redis)   |                              |  (Table)    |
+-------------+                              +------+------+
                                                    |
                                                    | (Periodic scheduling)
                                                    v
                                             +------+------+
                                             |  PySpark    |  (Computes OHLCV candles)
                                             |    Job      |
                                             +------+------+
                                                    |
                                                    v
                                             +------+------+
                                             |  Redshift   |  (Aggregated target)
                                             |  Warehouse  |
                                             +-------------+
```

---

## Folder Structure

```
crypto-pipeline/
│
├── config/
│   └── settings.py          # Central configurations & dotenv loading
│
├── ingestion/
│   ├── binance_ws.py        # WebSocket client (combined streams) + reconnect + mock simulator
│   ├── memorydb_writer.py   # MemoryDB writer client with SQLite mock fallback
│   └── dynamo_writer.py     # DynamoDB batch writer client with SQLite mock fallback
│
├── processing/
│   └── ohlcv_spark.py       # PySpark aggregation job: aggregates ticks into OHLCV bars
│
├── storage/
│   ├── redshift_loader.py   # Transaction-safe upsert loader for Redshift
│   └── aurora_client.py     # Active pairs query and management client (Aurora SQL)
│
├── scheduler/
│   └── job_runner.py        # Periodically triggers PySpark job (APScheduler)
│
├── scripts/
│   ├── setup_dynamo.py      # Script to create/initialize DynamoDB Table
│   ├── setup_redshift.py    # Script to create/initialize Redshift schema
│   └── setup_aurora.py      # Script to create/initialize Aurora active pairs table & seed
│
├── requirements.txt         # Project python dependencies
├── .env                     # Configuration file for environment variables
└── README.md                # General system documentation (this file)
```

---

## Configuration (`.env`)

Configurations are managed using environment variables in `.env`. Key parameters:
* `MOCK_MODE`: When `True` (default), the pipeline uses local SQLite databases to simulate DynamoDB, MemoryDB, Aurora, and Redshift. Allows immediate offline run. Set to `False` for real AWS environments.
* `SCHEDULER_INTERVAL_MINUTES`: Frequency (in minutes) at which the PySpark OHLCV computation job runs.

---

## Setup & Running Guide

### 1. Installation
Install the project dependencies using pip:
```bash
pip install -r requirements.txt
```

### 2. Initialize Database & Tables
Run the migration scripts to initialize the database tables:
```bash
# Setup Aurora database schema / mock file
python scripts/setup_aurora.py

# Setup DynamoDB table / mock file
python scripts/setup_dynamo.py

# Setup Redshift tables / mock file
python scripts/setup_redshift.py
```

### 3. Run Ingestion (Binance WebSocket Stream)
Start the WebSocket client to stream trading data from Binance and populate the ticks database:
```bash
python ingestion/binance_ws.py
```
*Note: In `MOCK_MODE=True`, this runs an offline trade simulator that writes realistic ticks into the mock database.*

### 4. Run the Pipeline Scheduler (PySpark Job Executions)
In a separate terminal, start the job runner to periodically compute and load OHLCV candles:
```bash
python scheduler/job_runner.py
```
*Note: This runs the PySpark engine locally, aggregates ticks within the scheduler interval window (plus a 2-minute latency lookback buffer), and upserts them to the database.*

---

## Verification & Output

### Real-Time Prices (MemoryDB / Redis Mock)
To verify that real-time price updates are streaming:
* Run: `python ingestion/memorydb_writer.py` (which prints sample prices stored).

### Raw Trade Ticks (DynamoDB Mock)
To inspect raw trade ticks stored in the system:
* Run: `python ingestion/dynamo_writer.py` (which queries and dumps the latest ticks).

### Aggregated OHLCV Candlesticks (Redshift Mock)
To check computed 1-minute OHLCV candles loaded into Redshift:
* Run: `python storage/redshift_loader.py` (which queries and dumps the latest candles).
* Columns loaded: `symbol`, `bucket_start`, `open_price`, `high_price`, `low_price`, `close_price`, `volume`, `ticks_count`, `updated_at`.
