
import time
from pathlib import Path
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions"
CSV_PATH = Path(__file__).resolve().parent.parent / "data" / "transactions.csv"


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: value.encode("utf-8")
    )

    with open(CSV_PATH, "r", encoding="utf-8") as file:
        next(file)  # Skip header

        for row in file:
            row = row.strip()

            if not row:
                continue

            metadata = producer.send(TOPIC, value=row).get(timeout=10)

            print(
                f"Sent: {row} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

            time.sleep(0.2)

    producer.close()
    print("All transactions sent!")


if __name__ == "__main__":
    main()
