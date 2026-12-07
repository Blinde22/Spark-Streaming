# Write your kafka consumer debugger code here 
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
TOPIC = "transactions"


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="spark-debug-consumer",
        auto_offset_reset="earliest",
        value_deserializer=lambda value: value.decode("utf-8")
    )

    print("Kafka Consumer started...")

    try:
        for message in consumer:
            print(
                f"Received: {message.value} | "
                f"Partition: {message.partition} | "
                f"Offset: {message.offset}"
            )

    except KeyboardInterrupt:
        print("Consumer stopped.")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()