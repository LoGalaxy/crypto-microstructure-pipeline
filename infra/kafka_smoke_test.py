"""Smoke test: send one message to Kafka from the host and read it back."""
import sys
import uuid

from confluent_kafka import Consumer, Producer

BOOTSTRAP = "localhost:9092"
TOPIC = "smoke-test"


def main() -> int:
    """Produce one unique message, read it back with a new consumer group; 0 if found."""
    payload = f"smoke-{uuid.uuid4()}"

    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    producer.produce(TOPIC, key="TEST", value=payload)
    producer.flush(10)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"smoke-{uuid.uuid4()}",   # new group: reads the topic from the beginning
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])

    found = False
    for _ in range(30):                        # attend au plus ~30 s
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        if msg.value().decode() == payload:
            found = True
            break
    consumer.close()

    print("OK: message round-trip succeeded" if found else "FAIL: message not received")
    return 0 if found else 1


if __name__ == "__main__":
    sys.exit(main())