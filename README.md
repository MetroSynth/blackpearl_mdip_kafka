# Real-Time Financial Data Pipeline

A containerized data engineering project demonstrating a real-time stock price streaming pipeline using Apache Kafka, Python, and Docker. This simulates a hedge fund's market data processing workflow, fetching intraday stock prices from Alpha Vantage and processing them in a scalable, production-ready setup.

## Architecture
- **Producer**: Fetches 1-minute interval stock data (e.g., AAPL) from Alpha Vantage and streams it to a Kafka topic (`stock-prices`).
- **Consumer**: Consumes messages from the Kafka topic, calculates price changes, and logs results.
- **Kafka & Zookeeper**: Bitnami images manage the messaging backbone.
- **Docker Compose**: Orchestrates all services with health checks and network isolation.

## Prerequisites
- Docker and Docker Compose installed.
- Alpha Vantage API key (free tier available at https://www.alphavantage.co).

## Setup Instructions
1. Clone the repository:
   ```bash
   git clone <your-repo-url>
   cd blackpearl_mdip_kafka
   ```
2. Create `producer.env` and `consumer.env` files in the project root with your Alpha Vantage API key:
   ```env
   ALPHA_VANTAGE_API_KEY=your_api_key_here
   ```
3. Build and start the services:
   ```bash
   docker build -f Dockerfile.producer -t stock-producer:latest .
   docker build -f Dockerfile.consumer -t stock-consumer:latest .
   docker-compose up -d
   ```
4. Check container status:
   ```bash
   docker ps
   ```
5. View logs:
   ```bash
   docker-compose logs producer
   docker-compose logs consumer
   ```

## File Structure
- `producer.py`: Fetches and streams stock data to Kafka.
- `consumer.py`: Consumes and processes stock data.
- `health_check.py`: Python-based health check for Kafka connectivity.
- `docker-compose.yml`: Defines services, networks, and health checks.
- `Dockerfile.producer` / `Dockerfile.consumer`: Build lightweight Python images.
- `requirements.txt`: Python dependencies.
- `producer.env` / `consumer.env`: Store API keys.

## Monitoring
- Use `docker ps` to verify all services are healthy.
- Inspect logs for real-time data flow.
- Optionally, consume messages manually:
   ```bash
   docker exec -it blackpearl_mdip_kafka-kafka-1 kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic stock-prices --from-beginning --max-messages 5
   ```

## Notes
- The producer runs in a loop, fetching data every 60 seconds (respects Alpha Vantage free tier rate limits).
- Health checks ensure Kafka and topic availability using `confluent-kafka` library.
- Suitable for portfolio demonstration; extend with monitoring (e.g., Prometheus) or storage (e.g., PostgreSQL) for production use.
