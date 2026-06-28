import sys
import os
import sqlite3
import pymysql

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

class AuroraClient:
    def __init__(self):
        self.mock_mode = Settings.MOCK_MODE
        self.sqlite_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_aurora.db"
        )
        
        if self.mock_mode:
            print("[Aurora Client] Running in MOCK mode. Using local SQLite database.")
            self._init_sqlite()
        else:
            print(f"[Aurora Client] Connecting to RDS Aurora at {Settings.AURORA_HOST}:{Settings.AURORA_PORT}")

    def _init_sqlite(self):
        """Initializes mock SQLite database if it does not exist."""
        conn = sqlite3.connect(self.sqlite_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS active_pairs (
                symbol VARCHAR(10) PRIMARY KEY,
                is_active BOOLEAN DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # Insert default seed values if empty
        cursor.execute("SELECT COUNT(*) FROM active_pairs")
        if cursor.fetchone()[0] == 0:
            default_pairs = [("BTCUSDT", 1), ("ETHUSDT", 1), ("SOLUSDT", 1), ("ADAUSDT", 1)]
            cursor.executemany("INSERT INTO active_pairs (symbol, is_active) VALUES (?, ?)", default_pairs)
            conn.commit()
            print("[Aurora Client] Seeded mock active pairs: BTCUSDT, ETHUSDT, SOLUSDT, ADAUSDT")
        conn.close()

    def _get_connection(self):
        """Returns either a PyMySQL connection or a mock SQLite connection."""
        if self.mock_mode:
            return sqlite3.connect(self.sqlite_path)
        else:
            return pymysql.connect(
                host=Settings.AURORA_HOST,
                port=Settings.AURORA_PORT,
                user=Settings.AURORA_USER,
                password=Settings.AURORA_PASSWORD,
                database=Settings.AURORA_DB,
                cursorclass=pymysql.cursors.DictCursor
            )

    def get_active_pairs(self):
        """Returns list of active trading pairs."""
        conn = self._get_connection()
        try:
            cursor = conn.cursor()
            if self.mock_mode:
                cursor.execute("SELECT symbol FROM active_pairs WHERE is_active = 1")
                rows = cursor.fetchall()
                return [row[0] for row in rows]
            else:
                cursor.execute("SELECT symbol FROM active_pairs WHERE is_active = TRUE")
                rows = cursor.fetchall()
                return [row['symbol'] for row in rows]
        except Exception as e:
            print(f"[Aurora Client] Error fetching active pairs: {e}")
            # In case of real RDS error, fall back to safe default list
            return ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        finally:
            conn.close()

    def add_pair(self, symbol):
        """Adds a trading pair to database or sets it active."""
        symbol = symbol.upper().strip()
        conn = self._get_connection()
        try:
            cursor = conn.cursor()
            if self.mock_mode:
                cursor.execute(
                    "INSERT OR REPLACE INTO active_pairs (symbol, is_active) VALUES (?, 1)",
                    (symbol,)
                )
            else:
                query = """
                    INSERT INTO active_pairs (symbol, is_active) 
                    VALUES (%s, TRUE) 
                    ON DUPLICATE KEY UPDATE is_active = TRUE
                """
                cursor.execute(query, (symbol,))
            conn.commit()
            print(f"[Aurora Client] Added/activated pair: {symbol}")
            return True
        except Exception as e:
            print(f"[Aurora Client] Error adding pair {symbol}: {e}")
            return False
        finally:
            conn.close()

    def remove_pair(self, symbol):
        """Deactivates a trading pair by setting is_active to False/0."""
        symbol = symbol.upper().strip()
        conn = self._get_connection()
        try:
            cursor = conn.cursor()
            if self.mock_mode:
                cursor.execute(
                    "UPDATE active_pairs SET is_active = 0 WHERE symbol = ?",
                    (symbol,)
                )
            else:
                cursor.execute(
                    "UPDATE active_pairs SET is_active = FALSE WHERE symbol = %s",
                    (symbol,)
                )
            conn.commit()
            print(f"[Aurora Client] Deactivated pair: {symbol}")
            return True
        except Exception as e:
            print(f"[Aurora Client] Error removing pair {symbol}: {e}")
            return False
        finally:
            conn.close()

if __name__ == "__main__":
    client = AuroraClient()
    print("Active pairs in Aurora:", client.get_active_pairs())
    client.add_pair("DOTUSDT")
    print("Active pairs after adding DOTUSDT:", client.get_active_pairs())
    client.remove_pair("DOTUSDT")
    print("Active pairs after removing DOTUSDT:", client.get_active_pairs())
