import sys
import os
import sqlite3
import boto3
from datetime import datetime

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

class DynamoDBWriter:
    def __init__(self):
        self.mock_mode = Settings.MOCK_MODE
        self.sqlite_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_dynamodb.db"
        )
        
        if self.mock_mode:
            print("[DynamoDB Writer] Running in MOCK mode. Using local SQLite mock.")
            self._init_sqlite()
        else:
            print(f"[DynamoDB Writer] Connecting to AWS DynamoDB. Region: {Settings.AWS_REGION}")
            try:
                self.dynamodb = boto3.resource(
                    'dynamodb',
                    region_name=Settings.AWS_REGION,
                    aws_access_key_id=Settings.AWS_ACCESS_KEY_ID,
                    aws_secret_access_key=Settings.AWS_SECRET_ACCESS_KEY
                )
                self.table = self.dynamodb.Table(Settings.DYNAMODB_TABLE_NAME)
            except Exception as e:
                print(f"[DynamoDB Writer] AWS Error: {e}. Falling back to SQLite.")
                self.mock_mode = True
                self._init_sqlite()

    def _init_sqlite(self):
        """Initializes the mock SQLite table for raw ticks."""
        conn = sqlite3.connect(self.sqlite_path)
        cursor = conn.cursor()
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS crypto_raw_ticks (
                symbol VARCHAR(10),
                timestamp INTEGER,
                price REAL,
                quantity REAL,
                trade_id INTEGER,
                received_at TIMESTAMP,
                PRIMARY KEY (symbol, timestamp, trade_id)
            )
        """)
        conn.commit()
        conn.close()

    def write_ticks_batch(self, ticks):
        """
        Writes a list of trade ticks.
        ticks schema:
        [
            {
                'symbol': 'BTCUSDT',
                'timestamp': 1717838400000, # ms timestamp
                'price': 68500.0,
                'quantity': 0.05,
                'trade_id': 123456789
            },
            ...
        ]
        """
        if not ticks:
            return True

        if self.mock_mode:
            try:
                conn = sqlite3.connect(self.sqlite_path)
                cursor = conn.cursor()
                now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
                
                query = """
                    INSERT OR IGNORE INTO crypto_raw_ticks (symbol, timestamp, price, quantity, trade_id, received_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                """
                params = [
                    (
                        t['symbol'], 
                        int(t['timestamp']), 
                        float(t['price']), 
                        float(t['quantity']), 
                        int(t['trade_id']),
                        now_str
                    ) for t in ticks
                ]
                cursor.executemany(query, params)
                conn.commit()
                conn.close()
                return True
            except Exception as e:
                print(f"[DynamoDB Writer] Mock SQLite batch insert error: {e}")
                return False
        else:
            try:
                # Use DynamoDB table batch_writer for efficient batch loading
                with self.table.batch_writer() as batch:
                    for tick in ticks:
                        item = {
                            'symbol': tick['symbol'],
                            'timestamp': int(tick['timestamp']),
                            'price': str(tick['price']), # Decimal represented as string is safer
                            'quantity': str(tick['quantity']),
                            'trade_id': int(tick['trade_id']),
                            'received_at': datetime.utcnow().isoformat()
                        }
                        batch.put_item(Item=item)
                return True
            except Exception as e:
                print(f"[DynamoDB Writer] DynamoDB batch write error: {e}")
                return False

    def get_latest_ticks(self, symbol=None, limit=10):
        """Retrieves raw ticks for verification."""
        symbol = symbol.upper().strip() if symbol else None
        if self.mock_mode:
            try:
                conn = sqlite3.connect(self.sqlite_path)
                cursor = conn.cursor()
                if symbol:
                    cursor.execute(
                        "SELECT symbol, timestamp, price, quantity, trade_id FROM crypto_raw_ticks WHERE symbol = ? ORDER BY timestamp DESC LIMIT ?",
                        (symbol, limit)
                    )
                else:
                    cursor.execute(
                        "SELECT symbol, timestamp, price, quantity, trade_id FROM crypto_raw_ticks ORDER BY timestamp DESC LIMIT ?",
                        (limit,)
                    )
                rows = cursor.fetchall()
                conn.close()
                return [
                    {
                        "symbol": r[0],
                        "timestamp": r[1],
                        "price": r[2],
                        "quantity": r[3],
                        "trade_id": r[4]
                    } for r in rows
                ]
            except Exception as e:
                print(f"[DynamoDB Writer] SQLite Read Error: {e}")
                return []
        else:
            try:
                # Basic scan for demonstration/debugging
                # In production, scan is expensive, use query or read partitions
                response = self.table.scan(Limit=limit)
                items = response.get('Items', [])
                return [
                    {
                        "symbol": i['symbol'],
                        "timestamp": int(i['timestamp']),
                        "price": float(i['price']),
                        "quantity": float(i['quantity']),
                        "trade_id": int(i['trade_id'])
                    } for i in items
                ]
            except Exception as e:
                print(f"[DynamoDB Writer] DynamoDB read error: {e}")
                return []

if __name__ == "__main__":
    writer = DynamoDBWriter()
    sample_ticks = [
        {'symbol': 'BTCUSDT', 'timestamp': 1717838400000, 'price': 68500.0, 'quantity': 0.05, 'trade_id': 1001},
        {'symbol': 'BTCUSDT', 'timestamp': 1717838410000, 'price': 68510.0, 'quantity': 0.02, 'trade_id': 1002},
        {'symbol': 'ETHUSDT', 'timestamp': 1717838405000, 'price': 3820.0, 'quantity': 1.5, 'trade_id': 5001}
    ]
    writer.write_ticks_batch(sample_ticks)
    print("Latest Loaded Ticks:", writer.get_latest_ticks(limit=5))
