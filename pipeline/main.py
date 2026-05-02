# Import the metrics server function from our processor module
from pipeline.processor import start_metrics_server

def main():
    """
    Main entry point for the data engineering pipeline.
    Coordinates monitoring and data processing.
    """
    print("Initializing Data Pipeline...")

    # 1. Start the Prometheus metrics server
    # This allows real-time observability as requested in Issue #17
    start_metrics_server()
    
    # 2. Pipeline Execution Logic
    # This section will be integrated with Kafka and DB logic from Mirae and Raul
    print("Pipeline is running and being monitored.")
    
    # Keep the main process alive to maintain the metrics server
    try:
        while True:
            # Placeholder for main pipeline coordination
            import time
            time.sleep(10)
    except KeyboardInterrupt:
        print("Stopping Data Pipeline...")

if __name__ == "__main__":
    main()