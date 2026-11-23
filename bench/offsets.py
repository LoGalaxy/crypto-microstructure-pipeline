"""Kafka end offsets per partition of a topic (high watermarks), without consuming."""
from confluent_kafka import Consumer, TopicPartition


class KafkaEndOffsets:
    """Callable returning {partition: end offset} for one topic. The consumer never
    subscribes nor commits: it only reads metadata and watermark offsets."""

    def __init__(self, bootstrap: str, topic: str, timeout_s: float = 10.0) -> None:
        """Create the metadata consumer."""
        self.topic = topic
        self.timeout_s = timeout_s
        self._consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "bench-offsets",
                                   "enable.auto.commit": False})

    def __call__(self) -> dict[int, int]:
        """Current end offset of every partition of the topic."""
        metadata = self._consumer.list_topics(self.topic, timeout=self.timeout_s)
        partitions = sorted(metadata.topics[self.topic].partitions)
        return {p: self._consumer.get_watermark_offsets(TopicPartition(self.topic, p),
                                                        timeout=self.timeout_s)[1]
                for p in partitions}

    def close(self) -> None:
        """Close the consumer."""
        self._consumer.close()
