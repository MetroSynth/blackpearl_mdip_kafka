# Kafka Financial Data Pipeline

This project demonstrates a real-time financial data pipeline using Apache Kafka to stream stock prices from Alpha Vantage, simulating a hedge fund’s market data processing workflow. It showcases skills in setting up Kafka, producing/consuming streaming data, and handling financial data for a data engineering portfolio.

## Description
This project demonstrates a real-time financial data pipeline using Apache Kafka to stream stock prices from Alpha Vantage, simulating a hedge fund’s market data processing workflow. It showcases skills in setting up Kafka, producing/consuming streaming data, and handling financial data for a data engineering portfolio.

## Key Components
- Local Kafka cluster using Docker and Docker Compose (with ZooKeeper).
- Python producer script that fetches intraday stock prices (e.g., for AAPL) from Alpha Vantage API and sends them as JSON messages to a Kafka topic ('stock-prices').
- Python consumer script that reads messages from the topic and calculates simple metrics (e.g., price change: close - open).
- Uses free tools: Docker, Python 3.8+, Confluent Kafka client, Requests library, python-dotenv.
- No paid services; Alpha Vantage free tier (requires API key).

## Prerequisites
- Docker and Docker Compose installed [](https://docs.docker.com/get-docker/)
- Python 3.8+ installed
- Alpha Vantage API key (free at [https://www.alphavantage.co/support/#api-key](https://www.alphavantage.co/support/#api-key))
- Git installed to push to GitHub

## Setup Instructions
1. Clone the Repository: `git clone https://github.com/your-username/kafka-financial-data-pipeline.git`  
   `cd kafka-financial-data-pipeline`
2. Set Environment Variable: Create `.env` with `ALPHA_VANTAGE_API_KEY=your_api_key_here`
3. Install Python Dependencies: `pip install -r requirements.txt`
4. Start Kafka Cluster: `docker-compose up -d`
5. Run the Producer: `python producer.py`
6. Run the Consumer: In a new terminal, `python consumer.py`
7. Stop the Kafka Cluster: `docker-compose down`
