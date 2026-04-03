from kafka import KafkaConsumer
import json
from collections import defaultdict
import mysql.connector

# MySQL connection
conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="pari@0506",
    database="stock_db"
)

cur = conn.cursor()

# Kafka consumer
consumer = KafkaConsumer(
    'stock-data',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Consumer + ETL + MySQL started...")

price_history = defaultdict(list)

for message in consumer:
    data = message.value

    symbol = data['symbol']
    close = float(data['close'])

    price_history[symbol].append(close)

    # ETL
    ma5 = sum(price_history[symbol][-5:]) / min(len(price_history[symbol]), 5)
    ma10 = sum(price_history[symbol][-10:]) / min(len(price_history[symbol]), 10)

    # LOAD into MySQL
    cur.execute(
        "INSERT INTO stocks (symbol, close, ma5, ma10) VALUES (%s, %s, %s, %s)",
        (symbol, close, ma5, ma10)
    )
    conn.commit()

    print(f"Inserted: {symbol} | {close} | MA5: {ma5:.2f}")