from confluent_kafka import Producer
import requests
import json
import time
import os
from dotenv import load_dotenv

load_dotenv()
API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
SYMBOL = "AAPL"  # Example stock symbol

producer_config = {
    'bootstrap.servers': 'kafka:9092'
}

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

producer = Producer(producer_config)
topic = 'stock-prices'

while True:
    try:
        # Fetch intraday data (1-minute intervals)
        url = f"https://www.alphavantage.co/query?function=TIME_SERIES_INTRADAY&symbol={SYMBOL}&interval=1min&apikey={API_KEY}"
        response = requests.get(url)
        data = response.json().get("Time Series (1min)", {})

        if not data:
            print("No data received from API, waiting...")
        else:
            for timestamp, values in data.items():
                message = {
                    "symbol": SYMBOL,
                    "timestamp": timestamp,
                    "open": float(values["1. open"]),
                    "high": float(values["2. high"]),
                    "low": float(values["3. low"]),
                    "close": float(values["4. close"]),
                    "volume": int(values["5. volume"])
                }
                producer.produce(topic, json.dumps(message).encode('utf-8'), callback=delivery_report)
                producer.flush()
                time.sleep(0.1)  # Simulate real-time streaming
            print(f"Produced {len(data)} messages in this batch.")

    except Exception as e:
        print(f"Error in producer loop: {e}")

    time.sleep(60)  # Wait 60 seconds before next fetch
