import sys
import os
import sqlite3
import pandas as pd
from datetime import datetime, timedelta
import boto3
from boto3.dynamodb.conditions import Key

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings
from storage.redshift_loader import RedshiftLoader

# Import PySpark modules
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, floor, min as spark_min, max as spark_max, sum as spark_sum, count

class SparkOHLCVProcessor:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName(Settings.SPARK_APP_NAME) \
            .master(Settings.SPARK_MASTER) \
            .getOrCreate()
        
        # Set logging level
        self.spark.sparkContext.setLogLevel("WARN")
        self.loader = RedshiftLoader()

    def fetch_raw_ticks(self, lookback_minutes=5):
        """Fetches raw tick data for the lookback window."""
        now = datetime.utcnow()
        start_time = now - timedelta(minutes=lookback_minutes)
        start_epoch_ms = int(start_time.timestamp() * 1000)
        
        print(f"[Spark Processor] Fetching ticks since {start_time.strftime('%Y-%m-%d %H:%M:%S')} (Epoch MS: {start_epoch_ms})")
        
        ticks_list = []
        
        if Settings.MOCK_MODE:
            # Fetch from SQLite mock_dynamodb
            db_path = os.path.join(
                os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
                "mock_dynamodb.db"
            )
            if not os.path.exists(db_path):
                print(f"[Spark Processor] Mock DynamoDB file not found at {db_path}. No ticks to process.")
                return None
                
            conn = sqlite3.connect(db_path)
            query = "SELECT symbol, timestamp, price, quantity, trade_id FROM crypto_raw_ticks WHERE timestamp >= ?"
            try:
                df_pd = pd.read_sql_query(query, conn, params=(start_epoch_ms,))
                ticks_list = df_pd.to_dict(orient='records')
            except Exception as e:
                print(f"[Spark Processor] Error reading mock SQLite: {e}")
            finally:
                conn.close()
        else:
            # Fetch from DynamoDB using boto3 scan or partition query
            # A full scan is expensive. In a production pipeline you'd query specific active pairs.
            try:
                dynamodb = boto3.resource(
                    'dynamodb',
                    region_name=Settings.AWS_REGION,
                    aws_access_key_id=Settings.AWS_ACCESS_KEY_ID,
                    aws_secret_access_key=Settings.AWS_SECRET_ACCESS_KEY
                )
                table = dynamodb.Table(Settings.DYNAMODB_TABLE_NAME)
                
                # In real life, scan with FilterExpression. Note that scan has a 1MB limit, 
                # so we would need pagination for large volumes.
                response = table.scan(
                    FilterExpression=Key('timestamp').gte(start_epoch_ms)
                )
                items = response.get('Items', [])
                
                # Handle pagination if any
                while 'LastEvaluatedKey' in response:
                    response = table.scan(
                        FilterExpression=Key('timestamp').gte(start_epoch_ms),
                        ExclusiveStartKey=response['LastEvaluatedKey']
                    )
                    items.extend(response.get('Items', []))
                
                ticks_list = [
                    {
                        'symbol': i['symbol'],
                        'timestamp': int(i['timestamp']),
                        'price': float(i['price']),
                        'quantity': float(i['quantity']),
                        'trade_id': int(i['trade_id'])
                    } for i in items
                ]
            except Exception as e:
                print(f"[Spark Processor] Error fetching from AWS DynamoDB: {e}")
                
        print(f"[Spark Processor] Fetched {len(ticks_list)} ticks for processing.")
        
        if not ticks_list:
            return None
            
        # Convert list of dicts to Spark DataFrame
        return self.spark.createDataFrame(ticks_list)

    def run_ohlcv_computation(self, lookback_minutes=5):
        """Runs the PySpark aggregation job and loads Redshift."""
        df = self.fetch_raw_ticks(lookback_minutes)
        if df is None or df.count() == 0:
            print("[Spark Processor] No new ticks to process.")
            return False

        print("[Spark Processor] Starting Spark aggregation...")
        
        # 1. Round timestamp (ms) to start of the minute (seconds)
        # e.g., timestamp 1717838410000 -> 1717838400 (seconds) -> "2026-06-08 12:00:00"
        df_bucketed = df.withColumn("bucket_start_epoch", floor(col("timestamp") / 1000 / 60) * 60)
        df_bucketed = df_bucketed.withColumn("bucket_start", from_unixtime(col("bucket_start_epoch")))
        
        # 2. Compute high, low, volume, count, min/max times grouped by symbol and bucket_start
        agg_df = df_bucketed.groupBy("symbol", "bucket_start").agg(
            spark_max("price").alias("high"),
            spark_min("price").alias("low"),
            spark_sum("quantity").alias("volume"),
            count("price").alias("ticks_count"),
            spark_min("timestamp").alias("min_ts"),
            spark_max("timestamp").alias("max_ts")
        ).alias("agg_df")
        
        # 3. Retrieve Open Price (join on min_ts)
        open_df = df_bucketed.select("symbol", "timestamp", "price").alias("open_source")
        agg_with_open = agg_df.join(
            open_df,
            (col("agg_df.symbol") == col("open_source.symbol")) & (col("agg_df.min_ts") == col("open_source.timestamp")),
            "inner"
        ).select(
            col("agg_df.symbol").alias("symbol"),
            col("agg_df.bucket_start").alias("bucket_start"),
            col("agg_df.high").alias("high"),
            col("agg_df.low").alias("low"),
            col("agg_df.volume").alias("volume"),
            col("agg_df.ticks_count").alias("ticks_count"),
            col("agg_df.max_ts").alias("max_ts"),
            col("open_source.price").alias("open")
        ).dropDuplicates(["symbol", "bucket_start"]).alias("agg_with_open")
        
        # 4. Retrieve Close Price (join on max_ts)
        close_df = df_bucketed.select("symbol", "timestamp", "price").alias("close_source")
        final_df = agg_with_open.join(
            close_df,
            (col("agg_with_open.symbol") == col("close_source.symbol")) & (col("agg_with_open.max_ts") == col("close_source.timestamp")),
            "inner"
        ).select(
            col("agg_with_open.symbol").alias("symbol"),
            col("agg_with_open.bucket_start").alias("bucket_start"),
            col("agg_with_open.open").alias("open"),
            col("agg_with_open.high").alias("high"),
            col("agg_with_open.low").alias("low"),
            col("agg_with_open.close").alias("close"),
            col("agg_with_open.volume").alias("volume"),
            col("agg_with_open.ticks_count").alias("ticks_count")
        ).dropDuplicates(["symbol", "bucket_start"])
        
        # Collect to driver and load
        ohlcv_records = [row.asDict() for row in final_df.collect()]
        print(f"[Spark Processor] Aggregated {len(ohlcv_records)} OHLCV minute bars.")
        
        if ohlcv_records:
            success = self.loader.load_ohlcv_batch(ohlcv_records)
            return success
        return False

    def close(self):
        self.spark.stop()

if __name__ == "__main__":
    processor = SparkOHLCVProcessor()
    # Execute job processing the last 10 minutes of trades
    processor.run_ohlcv_computation(lookback_minutes=10)
    processor.close()
