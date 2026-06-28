import sys
import os
import sqlite3
import psycopg2
from datetime import datetime

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

class RedshiftLoader:
    def __init__(self):
        self.mock_mode = Settings.MOCK_MODE
        self.sqlite_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_redshift.db"
        )
        
        if self.mock_mode:
            print("[Redshift Loader] Running in MOCK mode. Using local SQLite database.")
            self._init_sqlite()
        else:
            print(f"[Redshift Loader] Connecting to Amazon Redshift at {Settings.REDSHIFT_HOST}:{Settings.REDSHIFT_PORT}")

    def _init_sqlite(self):
        """Initializes mock SQLite table for computed OHLCV data."""
        conn = sqlite3.connect(self.sqlite_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS ohlcv_1m (
                symbol VARCHAR(10),
                bucket_start TIMESTAMP,
                open_price REAL,
                high_price REAL,
                low_price REAL,
                close_price REAL,
                volume REAL,
                ticks_count INTEGER,
                updated_at TIMESTAMP,
                PRIMARY KEY (symbol, bucket_start)
            )
        """)
        conn.commit()
        conn.close()

    def _get_connection(self):
        """Returns Redshift (psycopg2) connection or SQLite connection."""
        if self.mock_mode:
            return sqlite3.connect(self.sqlite_path)
        else:
            return psycopg2.connect(
                host=Settings.REDSHIFT_HOST,
                port=Settings.REDSHIFT_PORT,
                user=Settings.REDSHIFT_USER,
                password=Settings.REDSHIFT_PASSWORD,
                database=Settings.REDSHIFT_DB
            )

    def load_ohlcv_batch(self, ohlcv_records):
        """
        Loads a batch of OHLCV records into the database.
        ohlcv_records is a list of dicts/tuples:
        [
            {
                'symbol': 'BTCUSDT', 
                'bucket_start': '2026-06-08 12:00:00', 
                'open': 68000.0, 
                'high': 68100.0, 
                'low': 67950.0, 
                'close': 68050.0, 
                'volume': 15.4, 
                'ticks_count': 120
            },
            ...
        ]
        """
        if not ohlcv_records:
            print("[Redshift Loader] No records received for loading.")
            return True

        conn = self._get_connection()
        try:
            cursor = conn.cursor()
            now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

            if self.mock_mode:
                # SQLite Upsert using ON CONFLICT
                query = """
                    INSERT INTO ohlcv_1m 
                    (symbol, bucket_start, open_price, high_price, low_price, close_price, volume, ticks_count, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(symbol, bucket_start) DO UPDATE SET
                        open_price = excluded.open_price,
                        high_price = excluded.high_price,
                        low_price = excluded.low_price,
                        close_price = excluded.close_price,
                        volume = excluded.volume,
                        ticks_count = excluded.ticks_count,
                        updated_at = excluded.updated_at
                """
                params = [
                    (
                        r['symbol'], 
                        r['bucket_start'], 
                        float(r['open']), 
                        float(r['high']), 
                        float(r['low']), 
                        float(r['close']), 
                        float(r['volume']), 
                        int(r['ticks_count']),
                        now_str
                    ) for r in ohlcv_records
                ]
                cursor.executemany(query, params)
                conn.commit()
                print(f"[Redshift Loader] Successfully upserted {len(ohlcv_records)} records into local SQLite database.")
            else:
                # Redshift staging table upsert pattern:
                # 1. Create a staging table
                # 2. Insert records into staging
                # 3. Delete overlapping rows in target
                # 4. Insert staging to target
                # 5. Commit & drop staging table
                
                # Unique temp table name
                staging_table = f"staging_ohlcv_1m_{int(datetime.utcnow().timestamp())}"
                
                # Create temp table
                cursor.execute(f"CREATE TEMP TABLE {staging_table} (LIKE ohlcv_1m)")
                
                # Bulk insert into staging
                insert_query = f"""
                    INSERT INTO {staging_table} 
                    (symbol, bucket_start, open_price, high_price, low_price, close_price, volume, ticks_count, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                params = [
                    (
                        r['symbol'], 
                        r['bucket_start'], 
                        float(r['open']), 
                        float(r['high']), 
                        float(r['low']), 
                        float(r['close']), 
                        float(r['volume']), 
                        int(r['ticks_count']),
                        now_str
                    ) for r in ohlcv_records
                ]
                cursor.executemany(insert_query, params)
                
                # Run Redshift upsert steps
                # Step 1: Delete matching items from main table
                delete_query = f"""
                    DELETE FROM ohlcv_1m
                    USING {staging_table}
                    WHERE ohlcv_1m.symbol = {staging_table}.symbol
                      AND ohlcv_1m.bucket_start = {staging_table}.bucket_start
                """
                cursor.execute(delete_query)
                
                # Step 2: Insert everything from staging into main table
                load_query = f"""
                    INSERT INTO ohlcv_1m
                    SELECT * FROM {staging_table}
                """
                cursor.execute(load_query)
                
                # Step 3: Commit and drop temp table
                conn.commit()
                print(f"[Redshift Loader] Successfully upserted {len(ohlcv_records)} records into Amazon Redshift.")

            return True
        except Exception as e:
            print(f"[Redshift Loader] Error during load batch: {e}")
            if not self.mock_mode:
                conn.rollback()
            return False
        finally:
            conn.close()

    def get_latest_ohlcv(self, symbol=None, limit=10):
        """Fetches the latest OHLCV records for review/debugging."""
        conn = self._get_connection()
        try:
            cursor = conn.cursor()
            if symbol:
                query = "SELECT * FROM ohlcv_1m WHERE symbol = ? ORDER BY bucket_start DESC LIMIT ?" if self.mock_mode else "SELECT * FROM ohlcv_1m WHERE symbol = %s ORDER BY bucket_start DESC LIMIT %s"
                params = (symbol, limit)
            else:
                query = "SELECT * FROM ohlcv_1m ORDER BY bucket_start DESC LIMIT ?" if self.mock_mode else "SELECT * FROM ohlcv_1m ORDER BY bucket_start DESC LIMIT %s"
                params = (limit,)

            cursor.execute(query, params)
            rows = cursor.fetchall()
            return rows
        except Exception as e:
            print(f"[Redshift Loader] Error fetching latest OHLCV records: {e}")
            return []
        finally:
            conn.close()

if __name__ == "__main__":
    loader = RedshiftLoader()
    sample_data = [
        {
            'symbol': 'BTCUSDT', 
            'bucket_start': '2026-06-08 12:00:00', 
            'open': 68000.0, 
            'high': 68200.0, 
            'low': 67900.0, 
            'close': 68150.0, 
            'volume': 10.5, 
            'ticks_count': 95
        },
        {
            'symbol': 'ETHUSDT', 
            'bucket_start': '2026-06-08 12:00:00', 
            'open': 3800.0, 
            'high': 3810.0, 
            'low': 3790.0, 
            'close': 3805.0, 
            'volume': 150.2, 
            'ticks_count': 180
        }
    ]
    loader.load_ohlcv_batch(sample_data)
    print("Latest Loaded OHLCV rows:", loader.get_latest_ohlcv(limit=5))
