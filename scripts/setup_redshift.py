import sys
import os
import sqlite3
import psycopg2

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

def setup_redshift():
    print("--- Setting up Redshift ---")
    if Settings.MOCK_MODE:
        db_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_redshift.db"
        )
        print(f"[Setup Redshift] Running in MOCK mode. Initializing SQLite database at: {db_path}")
        
        conn = sqlite3.connect(db_path)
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
        print("[Setup Redshift] Mock SQLite table 'ohlcv_1m' created successfully.")
    else:
        print(f"[Setup Redshift] Connecting to Amazon Redshift at {Settings.REDSHIFT_HOST}:{Settings.REDSHIFT_PORT}")
        
        # Connect to Redshift
        try:
            conn = psycopg2.connect(
                host=Settings.REDSHIFT_HOST,
                port=Settings.REDSHIFT_PORT,
                user=Settings.REDSHIFT_USER,
                password=Settings.REDSHIFT_PASSWORD,
                database=Settings.REDSHIFT_DB
            )
            cursor = conn.cursor()
            
            # Redshift Table definition with optimized Sort Key and Dist Key
            ddl_query = """
                CREATE TABLE IF NOT EXISTS ohlcv_1m (
                    symbol VARCHAR(10) NOT NULL,
                    bucket_start TIMESTAMP NOT NULL,
                    open_price NUMERIC(18, 8),
                    high_price NUMERIC(18, 8),
                    low_price NUMERIC(18, 8),
                    close_price NUMERIC(18, 8),
                    volume NUMERIC(24, 8),
                    ticks_count INTEGER,
                    updated_at TIMESTAMP,
                    PRIMARY KEY (symbol, bucket_start)
                )
                DISTSTYLE KEY
                DISTKEY(symbol)
                SORTKEY(bucket_start);
            """
            
            print("[Setup Redshift] Creating ohlcv_1m table...")
            cursor.execute(ddl_query)
            conn.commit()
            print("[Setup Redshift] Redshift table 'ohlcv_1m' setup successfully.")
            
        except Exception as e:
            print(f"[Setup Redshift] Error during table setup: {e}")
            if 'conn' in locals() and conn:
                conn.rollback()
        finally:
            if 'conn' in locals() and conn:
                conn.close()

if __name__ == "__main__":
    setup_redshift()
