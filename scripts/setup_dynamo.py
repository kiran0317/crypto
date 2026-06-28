import sys
import os
import sqlite3
import boto3

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings

def setup_dynamo():
    print("--- Setting up DynamoDB ---")
    if Settings.MOCK_MODE:
        db_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 
            "mock_dynamodb.db"
        )
        print(f"[Setup DynamoDB] Running in MOCK mode. Initializing SQLite database at: {db_path}")
        
        conn = sqlite3.connect(db_path)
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
        print("[Setup DynamoDB] Mock SQLite table 'crypto_raw_ticks' created successfully.")
    else:
        print(f"[Setup DynamoDB] Connecting to AWS DynamoDB (Region: {Settings.AWS_REGION})")
        dynamodb = boto3.client(
            'dynamodb',
            region_name=Settings.AWS_REGION,
            aws_access_key_id=Settings.AWS_ACCESS_KEY_ID,
            aws_secret_access_key=Settings.AWS_SECRET_ACCESS_KEY
        )
        
        table_name = Settings.DYNAMODB_TABLE_NAME
        
        # Check if table already exists
        try:
            existing_tables = dynamodb.list_tables()
            if table_name in existing_tables.get('TableNames', []):
                print(f"[Setup DynamoDB] Table '{table_name}' already exists. Skipping creation.")
                return
        except Exception as e:
            print(f"[Setup DynamoDB] Error checking existing tables: {e}")
        
        # Create Table
        try:
            print(f"[Setup DynamoDB] Creating table '{table_name}'...")
            dynamodb.create_table(
                TableName=table_name,
                KeySchema=[
                    {'AttributeName': 'symbol', 'KeyType': 'HASH'},      # Partition Key
                    {'AttributeName': 'timestamp', 'KeyType': 'RANGE'}   # Sort Key
                ],
                AttributeDefinitions=[
                    {'AttributeName': 'symbol', 'AttributeType': 'S'},
                    {'AttributeName': 'timestamp', 'AttributeType': 'N'}
                ],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Wait for table to be active
            print(f"[Setup DynamoDB] Waiting for table '{table_name}' to become ACTIVE...")
            waiter = dynamodb.get_waiter('table_exists')
            waiter.wait(TableName=table_name)
            print(f"[Setup DynamoDB] Table '{table_name}' created successfully and is now ACTIVE.")
        except Exception as e:
            print(f"[Setup DynamoDB] Error creating table: {e}")

if __name__ == "__main__":
    setup_dynamo()
