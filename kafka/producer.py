from kafka import KafkaProducer
import pandas as pd
import json
import time

# Load dataset
df = pd.read_csv("data/stocks.csv")

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Starting streaming...")

# Send data row by row
for _, row in df.iterrows():
    data = {
        "date": row["date"],
        "symbol": row["Name"],
        "close": float(row["close"]),
        "volume": int(row["volume"])
    }

    producer.send('stock-data', data)
    print("Sent:", data)

    time.sleep(0.1)