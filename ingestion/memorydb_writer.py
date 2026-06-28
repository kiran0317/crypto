import sys
import os
import sqlite3
import redis
import json
from datetime import datetime

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

class MemoryDBWriter:
    def __init__(self):
        self.mock_mode = Settings.MOCK_MODE
        self.sqlite_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_memorydb.db"
        )
        
        if self.mock_mode:
            print("[MemoryDB Writer] Running in MOCK mode. Using local SQLite key-value mock.")
            self._init_sqlite()
        else:
            print(f"[MemoryDB Writer] Connecting to Redis/MemoryDB at {Settings.MEMORYDB_HOST}:{Settings.MEMORYDB_PORT}")
            # Try to establish connection
            try:
                self.redis_client = redis.Redis(
                    host=Settings.MEMORYDB_HOST,
                    port=Settings.MEMORYDB_PORT,
                    password=Settings.MEMORYDB_PASSWORD if Settings.MEMORYDB_PASSWORD else None,
                    decode_responses=True
                )
            except Exception as e:
                print(f"[MemoryDB Writer] Warning: Failed to connect to Redis: {e}. Falling back to SQLite.")
                self.mock_mode = True
                self._init_sqlite()

    def _init_sqlite(self):
        """Initializes the mock key-value database."""
        conn = sqlite3.connect(self.sqlite_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS latest_prices (
                symbol VARCHAR(10) PRIMARY KEY,
                price REAL,
                timestamp INTEGER,
                updated_at TIMESTAMP
            )
        """)
        conn.commit()
        conn.close()

    def write_latest_price(self, symbol, price, timestamp):
        """Writes the latest price for a symbol."""
        symbol = symbol.upper().strip()
        now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        if self.mock_mode:
            try:
                conn = sqlite3.connect(self.sqlite_path)
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT OR REPLACE INTO latest_prices (symbol, price, timestamp, updated_at)
                    VALUES (?, ?, ?, ?)
                """, (symbol, float(price), int(timestamp), now_str))
                conn.commit()
                conn.close()
                return True
            except Exception as e:
                print(f"[MemoryDB Writer] Mock SQLite Error: {e}")
                return False
        else:
            try:
                key = f"latest_price:{symbol}"
                data = {
                    "price": str(price),
                    "timestamp": str(timestamp),
                    "updated_at": now_str
                }
                # Write to hash map in Redis
                self.redis_client.hset(key, mapping=data)
                return True
            except Exception as e:
                print(f"[MemoryDB Writer] Redis HSET Error for key {key}: {e}")
                return False

    def get_latest_price(self, symbol):
        """Reads latest price for debugging/verification."""
        symbol = symbol.upper().strip()
        if self.mock_mode:
            try:
                conn = sqlite3.connect(self.sqlite_path)
                cursor = conn.cursor()
                cursor.execute("SELECT price, timestamp, updated_at FROM latest_prices WHERE symbol = ?", (symbol,))
                row = cursor.fetchone()
                conn.close()
                if row:
                    return {"price": row[0], "timestamp": row[1], "updated_at": row[2]}
                return None
            except Exception as e:
                print(f"[MemoryDB Writer] Mock SQLite Read Error: {e}")
                return None
        else:
            try:
                key = f"latest_price:{symbol}"
                data = self.redis_client.hgetall(key)
                if data:
                    return {
                        "price": float(data.get("price", 0)),
                        "timestamp": int(data.get("timestamp", 0)),
                        "updated_at": data.get("updated_at", "")
                    }
                return None
            except Exception as e:
                print(f"[MemoryDB Writer] Redis HGETALL Error for key {key}: {e}")
                return None

if __name__ == "__main__":
    writer = MemoryDBWriter()
    writer.write_latest_price("BTCUSDT", 68500.25, 1717838400)
    writer.write_latest_price("ETHUSDT", 3820.50, 1717838400)
    print("BTCUSDT Latest:", writer.get_latest_price("BTCUSDT"))
    print("ETHUSDT Latest:", writer.get_latest_price("ETHUSDT"))
