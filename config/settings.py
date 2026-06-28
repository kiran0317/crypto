import os
from dotenv import load_dotenv

# Load variables from .env file
load_dotenv()

class Settings:
    # Global Configuration
    MOCK_MODE = os.getenv("MOCK_MODE", "True").lower() in ("true", "1", "yes")

    # Binance WebSocket
    BINANCE_WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443")

    # AWS Configuration
    AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "mock_access_key")
    AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "mock_secret_key")
    AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

    # DynamoDB Configuration
    DYNAMODB_TABLE_NAME = os.getenv("DYNAMODB_TABLE_NAME", "crypto_raw_ticks")

    # MemoryDB (Redis-Compatible) Configuration
    MEMORYDB_HOST = os.getenv("MEMORYDB_HOST", "localhost")
    MEMORYDB_PORT = int(os.getenv("MEMORYDB_PORT", "6379"))
    MEMORYDB_PASSWORD = os.getenv("MEMORYDB_PASSWORD", "")

    # Aurora Configuration
    AURORA_HOST = os.getenv("AURORA_HOST", "localhost")
    AURORA_PORT = int(os.getenv("AURORA_PORT", "3306"))
    AURORA_USER = os.getenv("AURORA_USER", "root")
    AURORA_PASSWORD = os.getenv("AURORA_PASSWORD", "password")
    AURORA_DB = os.getenv("AURORA_DB", "crypto_db")

    # Redshift Configuration
    REDSHIFT_HOST = os.getenv("REDSHIFT_HOST", "localhost")
    REDSHIFT_PORT = int(os.getenv("REDSHIFT_PORT", "5439"))
    REDSHIFT_USER = os.getenv("REDSHIFT_USER", "awsuser")
    REDSHIFT_PASSWORD = os.getenv("REDSHIFT_PASSWORD", "password")
    REDSHIFT_DB = os.getenv("REDSHIFT_DB", "dev")

    # Scheduler & Spark Configuration
    SCHEDULER_INTERVAL_MINUTES = int(os.getenv("SCHEDULER_INTERVAL_MINUTES", "1"))
    SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
    SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "CryptoPipelineOHLCV")
