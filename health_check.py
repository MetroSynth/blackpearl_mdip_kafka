from confluent_kafka.admin import AdminClient
import sys
import time

#ensuring localhost is not used
config = {
    'bootstrap.servers': 'kafka:9092'
}

#primary health check
def check_kafka():
    print(f"Starting health check at {time.ctime()}")
    for attempt in range(3):  # Retry up to 3 times
        try:
            print(f"Attempt {attempt+1}: Connecting to kafka:9092")
            admin = AdminClient(config)
            print("Fetching topic list...")
            topics = admin.list_topics(timeout=10).topics
            print(f"Topics found: {list(topics.keys())}")
            if 'stock-prices' in topics:
                print("Health check: stock-prices topic found")
                return 0  # Healthy
            else:
                print(f"Health check: stock-prices topic not found in {topics}")
                return 1  # Unhealthy
        except Exception as e:
            print(f"Health check attempt {attempt+1} failed: {str(e)}")
            time.sleep(2)  # Wait before retry
    print("Health check: all attempts failed")
    return 1  # Unhealthy

if __name__ == "__main__":
    sys.exit(check_kafka())
