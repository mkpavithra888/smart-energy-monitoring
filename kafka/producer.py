import json
import time
import pandas as pd
from kafka import KafkaProducer

# -----------------------------
# Configuration
# -----------------------------

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "energy-readings"

DATA_FILE = "data/energy_clean.csv"

# Number of rows to send during the first test
NUM_ROWS = 100

# Delay between messages
DELAY = 0.2


# -----------------------------
# Create Kafka Producer
# -----------------------------

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

print("Connected to Kafka.")
print(f"Sending data to topic: {TOPIC_NAME}")


# -----------------------------
# Load dataset
# -----------------------------

print("Loading cleaned dataset...")

df = pd.read_csv(
    DATA_FILE,
    nrows=NUM_ROWS
)

print(f"Loaded {len(df)} rows.")


# -----------------------------
# Send records to Kafka
# -----------------------------

for index, row in df.iterrows():

    message = {
        "timestamp": row["Timestamp"],
        "global_active_power": row["Global_active_power"],
        "global_reactive_power": row["Global_reactive_power"],
        "voltage": row["Voltage"],
        "global_intensity": row["Global_intensity"],
        "sub_metering_1": row["Sub_metering_1"],
        "sub_metering_2": row["Sub_metering_2"],
        "sub_metering_3": row["Sub_metering_3"]
    }

    producer.send(
        TOPIC_NAME,
        value=message
    )

    print(f"Sent {index + 1}/{NUM_ROWS}: {message}")

    time.sleep(DELAY)


# -----------------------------
# Make sure all messages sent
# -----------------------------

producer.flush()

print()
print("Finished sending data.")
print(f"Total messages sent: {NUM_ROWS}")

producer.close()