from confluent_kafka import Consumer, KafkaError
import json

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'stock-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
consumer.subscribe(['stock-prices'])

while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            continue
        else:
            print(msg.error())
            break
    data = json.loads(msg.value().decode('utf-8'))
    price_change = data["close"] - data["open"]
    print(f"Consumed: Symbol={data['symbol']}, Timestamp={data['timestamp']}, Price Change={price_change:.2f}")
consumer.close()
