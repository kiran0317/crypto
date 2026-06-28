import sys
import os
import sqlite3
import pymysql

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

def setup_aurora():
    print("--- Setting up Aurora ---")
    if Settings.MOCK_MODE:
        db_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_aurora.db"
        )
        print(f"[Setup Aurora] Running in MOCK mode. Initializing SQLite database at: {db_path}")
        
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS active_pairs (
                symbol VARCHAR(10) PRIMARY KEY,
                is_active BOOLEAN DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Seed values
        cursor.execute("SELECT COUNT(*) FROM active_pairs")
        if cursor.fetchone()[0] == 0:
            default_pairs = [("BTCUSDT", 1), ("ETHUSDT", 1), ("SOLUSDT", 1), ("ADAUSDT", 1)]
            cursor.executemany("INSERT INTO active_pairs (symbol, is_active) VALUES (?, ?)", default_pairs)
            conn.commit()
            print("[Setup Aurora] Mock SQLite active_pairs seeded successfully.")
        else:
            print("[Setup Aurora] Active pairs table already has data. Skipping seed.")
        
        conn.close()
    else:
        print(f"[Setup Aurora] Connecting to RDS Aurora at {Settings.AURORA_HOST}:{Settings.AURORA_PORT}")
        
        try:
            conn = pymysql.connect(
                host=Settings.AURORA_HOST,
                port=Settings.AURORA_PORT,
                user=Settings.AURORA_USER,
                password=Settings.AURORA_PASSWORD,
                database=Settings.AURORA_DB
            )
            cursor = conn.cursor()
            
            ddl_query = """
                CREATE TABLE IF NOT EXISTS active_pairs (
                    symbol VARCHAR(10) PRIMARY KEY,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """
            print("[Setup Aurora] Creating active_pairs table...")
            cursor.execute(ddl_query)
            
            # Seed pairs
            cursor.execute("SELECT COUNT(*) FROM active_pairs")
            count = cursor.fetchone()[0]
            if count == 0:
                print("[Setup Aurora] Seeding active pairs...")
                insert_query = "INSERT INTO active_pairs (symbol, is_active) VALUES (%s, TRUE)"
                default_pairs = [("BTCUSDT",), ("ETHUSDT",), ("SOLUSDT",), ("ADAUSDT",)]
                cursor.executemany(insert_query, default_pairs)
                conn.commit()
                print("[Setup Aurora] Placed seed active pairs successfully.")
            else:
                print("[Setup Aurora] Active pairs table already populated. Skipping seed.")
                
        except Exception as e:
            print(f"[Setup Aurora] Error setting up database: {e}")
            if 'conn' in locals() and conn:
                conn.rollback()
        finally:
            if 'conn' in locals() and conn:
                conn.close()

if __name__ == "__main__":
    setup_aurora()
