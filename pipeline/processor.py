from prometheus_client import start_http_server, Counter
import time
import random

# 1. Define metrics as requested in Issue #17
# Track the total number of messages processed by the pipeline
MESSAGES_PROCESED = Counter('messages_processed_total', 'Total number of messages processed by the pipeline')
# Track the success rate of the identity resolution process
IDENTITY_RESOLUTION_SUCCESS = Counter('identity_resolution_success_rate', 'Successful identity resolutions')

def start_metrics_server():
    """
    Starts the Prometheus metrics exporter on port 8000.
    This port must match the configuration in prometheus.yml.
    """
    print("Starting Prometheus Metrics Server on port 8000...")
    start_http_server(8000)

def process_message(message):
    """
    Simulates message processing logic within the pipeline.
    Increments metrics to track pipeline health.
    """
    print(f"Processing message: {message}")
    
    # Increment the counter for every processed message
    MESSAGES_PROCESED.inc()
    
    # Simulate a success rate for identity resolution (10% failure rate)
    if random.random() > 0.1:
        IDENTITY_RESOLUTION_SUCCESS.inc()

def run_processor():
    """
    Main loop for testing the processor and metrics independently.
    """
    start_metrics_server()
    
    # Infinite loop to simulate continuous pipeline activity
    while True:
        sample_data = {"id": 1, "data": "real_time_event"}
        process_message(sample_data)
        time.sleep(2) 

if __name__ == "__main__":
    run_processor()