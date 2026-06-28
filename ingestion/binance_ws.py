import sys
import os
import json
import time
import random
import threading
import websocket
from datetime import datetime

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings
from storage.aurora_client import AuroraClient
from ingestion.memorydb_writer import MemoryDBWriter
from ingestion.dynamo_writer import DynamoDBWriter

class BinanceWebSocketClient:
    def __init__(self):
        self.aurora = AuroraClient()
        self.memorydb = MemoryDBWriter()
        self.dynamodb = DynamoDBWriter()
        
        self.active_pairs = []
        self.running = False
        self.ws = None
        self.reconnect_delay = 2
        
        # Buffer for batching writes to DynamoDB
        self.tick_buffer = []
        self.buffer_lock = threading.Lock()
        self.last_flush_time = time.time()
        self.flush_interval = 1.0  # seconds
        self.max_buffer_size = 50

    def load_active_pairs(self):
        """Loads symbols to watch from Aurora."""
        self.active_pairs = self.aurora.get_active_pairs()
        print(f"[Binance WS] Active pairs loaded: {self.active_pairs}")
        return self.active_pairs

    def start(self):
        """Starts the ingestion process."""
        self.running = True
        self.load_active_pairs()
        
        if not self.active_pairs:
            print("[Binance WS] No active pairs configured. Exiting.")
            return

        # Start the buffer flusher thread
        flusher = threading.Thread(target=self._buffer_flusher_loop, daemon=True)
        flusher.start()

        if Settings.MOCK_MODE:
            print("[Binance WS] Running in MOCK mode. Starting local trade simulator...")
            self._run_simulator()
        else:
            print("[Binance WS] Running in LIVE mode. Starting WebSocket listener...")
            self._connect_ws_loop()

    def stop(self):
        """Stops the ingestion process."""
        self.running = False
        if self.ws:
            self.ws.close()
        print("[Binance WS] Ingestion stopped.")

    def _buffer_flusher_loop(self):
        """Periodically flushes tick buffer to DynamoDB."""
        while self.running:
            time.sleep(0.1)
            with self.buffer_lock:
                now = time.time()
                if self.tick_buffer and (len(self.tick_buffer) >= self.max_buffer_size or (now - self.last_flush_time) >= self.flush_interval):
                    batch_to_write = list(self.tick_buffer)
                    self.tick_buffer.clear()
                    self.last_flush_time = now
                    
                    # Write in background thread to avoid blocking WS callbacks
                    threading.Thread(
                        target=self.dynamodb.write_ticks_batch, 
                        args=(batch_to_write,), 
                        daemon=True
                    ).start()

    def _run_simulator(self):
        """Simulates live Binance trade ticks for local testing."""
        prices = {
            "BTCUSDT": 68000.0,
            "ETHUSDT": 3800.0,
            "SOLUSDT": 170.0,
            "ADAUSDT": 0.45,
            "DOTUSDT": 6.80
        }
        
        trade_id = 100000000
        print("[Binance WS] Trade Simulator active. Press Ctrl+C to stop.")
        
        try:
            while self.running:
                # Select a random pair from active pairs
                symbol = random.choice(self.active_pairs)
                base_price = prices.get(symbol, 100.0)
                
                # Apply random walk price change (-0.05% to +0.05%)
                pct_change = random.uniform(-0.0005, 0.0005)
                new_price = round(base_price * (1 + pct_change), 4)
                prices[symbol] = new_price
                
                quantity = round(random.uniform(0.001, 5.0), 4)
                trade_id += 1
                timestamp_ms = int(time.time() * 1000)
                
                # 1. Update MemoryDB (real-time price Cache)
                self.memorydb.write_latest_price(symbol, new_price, timestamp_ms)
                
                # 2. Add to DynamoDB Batch Buffer
                tick = {
                    'symbol': symbol,
                    'timestamp': timestamp_ms,
                    'price': new_price,
                    'quantity': quantity,
                    'trade_id': trade_id
                }
                
                with self.buffer_lock:
                    self.tick_buffer.append(tick)
                
                # Sleep a short random duration (100ms to 500ms)
                time.sleep(random.uniform(0.1, 0.5))
        except KeyboardInterrupt:
            self.stop()

    def _connect_ws_loop(self):
        """Main loop that keeps the WebSocket connection alive."""
        while self.running:
            # Construct combined stream URL
            # Binance combined streams URL format: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
            streams = "/".join([f"{symbol.lower()}@trade" for symbol in self.active_pairs])
            ws_url = f"{Settings.BINANCE_WS_URL}/stream?streams={streams}"
            
            print(f"[Binance WS] Connecting to: {ws_url}")
            
            self.ws = websocket.WebSocketApp(
                ws_url,
                on_open=self._on_open,
                on_message=self._on_message,
                on_error=self._on_error,
                on_close=self._on_close
            )
            
            self.ws.run_forever(ping_interval=30, ping_timeout=10)
            
            if self.running:
                print(f"[Binance WS] Disconnected. Reconnecting in {self.reconnect_delay} seconds...")
                time.sleep(self.reconnect_delay)
                # Exponential backoff up to 60 seconds
                self.reconnect_delay = min(self.reconnect_delay * 2, 60)

    def _on_open(self, ws):
        print("[Binance WS] Connection established successfully.")
        self.reconnect_delay = 2  # Reset reconnect delay on success

    def _on_message(self, ws, message):
        try:
            payload = json.loads(message)
            stream_name = payload.get("stream", "")
            trade_data = payload.get("data", {})
            
            if not trade_data:
                return

            # Extract fields from trade event
            symbol = trade_data.get("s")       # Symbol (e.g. BTCUSDT)
            price = float(trade_data.get("p"))  # Trade Price
            quantity = float(trade_data.get("q")) # Trade Quantity
            trade_time = int(trade_data.get("T")) # Trade Time in ms
            trade_id = int(trade_data.get("t")) # Trade ID
            
            # 1. Update MemoryDB cache
            self.memorydb.write_latest_price(symbol, price, trade_time)
            
            # 2. Append to DynamoDB bulk write buffer
            tick = {
                'symbol': symbol,
                'timestamp': trade_time,
                'price': price,
                'quantity': quantity,
                'trade_id': trade_id
            }
            
            with self.buffer_lock:
                self.tick_buffer.append(tick)
                
        except Exception as e:
            print(f"[Binance WS] Error parsing message: {e}")

    def _on_error(self, ws, error):
        print(f"[Binance WS] WebSocket error occurred: {error}")

    def _on_close(self, ws, close_status_code, close_msg):
        print(f"[Binance WS] WebSocket connection closed. Status: {close_status_code}, Message: {close_msg}")

if __name__ == "__main__":
    client = BinanceWebSocketClient()
    
    # Run the client in a separate thread so we can stop it easily
    client_thread = threading.Thread(target=client.start, daemon=True)
    client_thread.start()
    
    # Let it run for 10 seconds to collect sample ticks
    try:
        time.sleep(10)
    except KeyboardInterrupt:
        pass
    finally:
        client.stop()
        print("Latest Ticks in DynamoDB Mock:", client.dynamodb.get_latest_ticks(limit=5))
