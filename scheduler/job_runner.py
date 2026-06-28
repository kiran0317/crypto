import sys
import os
import time
from datetime import datetime
from apscheduler.schedulers.blocking import BlockingScheduler

# Add root directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.settings import Settings
from processing.ohlcv_spark.py import SparkOHLCVProcessor # Wait, the import path is ohlcv_spark.py -> but python imports file by module name processing.ohlcv_spark

# Let's fix import to processing.ohlcv_spark
from processing.ohlcv_spark import SparkOHLCVProcessor

def run_pyspark_job():
    """Wrapper function executed by APScheduler to run the Spark job."""
    run_id = int(time.time())
    print(f"\n==========================================")
    print(f"[Job Runner] Triggered Spark Job #{run_id} at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"==========================================")
    
    start_time = time.time()
    processor = None
    try:
        # We calculate candles for the scheduler interval, adding a 2-minute overlap buffer 
        # to capture any trade ticks delayed due to ingestion/network buffering.
        lookback = Settings.SCHEDULER_INTERVAL_MINUTES + 2
        
        processor = SparkOHLCVProcessor()
        success = processor.run_ohlcv_computation(lookback_minutes=lookback)
        
        elapsed = time.time() - start_time
        if success:
            print(f"[Job Runner] Spark Job #{run_id} completed SUCCESSFULLY in {elapsed:.2f} seconds.")
        else:
            print(f"[Job Runner] Spark Job #{run_id} finished (no records or minor warning) in {elapsed:.2f} seconds.")
            
    except Exception as e:
        print(f"[Job Runner] ERROR running Spark Job #{run_id}: {e}")
    finally:
        if processor:
            try:
                processor.close()
            except Exception:
                pass
        print(f"==========================================\n")

def main():
    Settings.print_settings()
    
    # Create scheduler
    scheduler = BlockingScheduler()
    
    # Configure the periodic trigger
    interval = Settings.SCHEDULER_INTERVAL_MINUTES
    print(f"[Scheduler] Initializing. Spark job will run every {interval} minute(s).")
    
    # Add job to run immediately on start for testing/verification, and then periodically
    scheduler.add_job(
        run_pyspark_job, 
        'interval', 
        minutes=interval, 
        next_run_time=datetime.now(),
        id="crypto_ohlcv_spark_job"
    )
    
    print("[Scheduler] Scheduler started. Press Ctrl+C to exit.")
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        print("[Scheduler] Scheduler shutdown gracefully.")

if __name__ == "__main__":
    main()
