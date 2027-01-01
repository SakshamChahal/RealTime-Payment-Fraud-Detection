
import csv
import json
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError


# Kafka configuration
KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "transactions"

# CSV file location
PROJECT_DIR = Path(__file__).resolve().parent.parent
CSV_FILE = PROJECT_DIR / "data" / "transactions.csv"


def create_producer():

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,

        value_serializer=lambda data: json.dumps(
            data
        ).encode("utf-8"),

        acks="all",

        retries=5
    )

    return producer


def send_transactions():

    producer = create_producer()

    sent_count = 0

    print("Starting Kafka transaction producer...")

    try:

        with open(CSV_FILE, "r", newline="") as file:

            reader = csv.DictReader(file)

            for row in reader:

                # Convert numeric fields
                row["amount"] = float(row["amount"])
                row["avg_amount_30d"] = float(
                    row["avg_amount_30d"]
                )

                row["transactions_last_10min"] = int(
                    row["transactions_last_10min"]
                )

                row["distance_from_home_km"] = float(
                    row["distance_from_home_km"]
                )

                row["is_new_device"] = int(
                    row["is_new_device"]
                )

                row["account_age_days"] = int(
                    row["account_age_days"]
                )

                row["is_fraud"] = int(row["is_fraud"])

                # Send transaction to Kafka
                producer.send(
                    TOPIC_NAME,
                    value=row,
                    key=row["transaction_id"].encode("utf-8")
                )

                sent_count += 1

                if sent_count % 1000 == 0:
                    print(
                        f"Sent {sent_count} transactions"
                    )

                # Simulate a small streaming delay
                time.sleep(0.001)

        producer.flush()

        print("\nAll transactions sent successfully!")
        print(f"Total messages sent: {sent_count}")

    except (OSError, KafkaError) as error:

        print(f"Error sending transactions: {error}")

        raise

    finally:

        producer.close()


if __name__ == "__main__":

    send_transactions()
