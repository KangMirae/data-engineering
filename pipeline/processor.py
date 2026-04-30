from prometheus_client import start_http_server, Counter
import time
import random

# 1. Define metrics as requested in Issue #17
MESSAGES_PROCESED = Counter('messages_processed_total', 'Total number of messages processed by the pipeline')
IDENTITY_RESOLUTION_SUCCESS = Counter('identity_resolution_success_rate', 'Successful identity resolutions')

def process_message(message):
    """
    Simulates message processing logic within the pipeline.
    """
    print(f"Processing message: {message}")
    
    # 2. Increment the counter for every processed message
    MESSAGES_PROCESED.inc()
    
    # Simulate a success rate for identity resolution
    if random.random() > 0.1:
        IDENTITY_RESOLUTION_SUCCESS.inc()

def run_processor():
    """
    Main loop to run the processor and expose the metrics server.
    """
    # 3. Start the metrics exporter on port 8000
    print("Starting Prometheus Metrics Server on port 8000...")
    start_http_server(8000)
    
    # Infinite loop to simulate continuous pipeline activity
    while True:
        sample_data = {"id": 1, "data": "real_time_event"}
        process_message(sample_data)
        time.sleep(2) 

if __name__ == "__main__":
    run_processor()