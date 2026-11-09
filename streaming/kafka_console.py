"""Minimal Spark Structured Streaming job: read a Kafka topic and print it."""
import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    """Read command-line options: --bootstrap (default 'localhost:9092')
    and --topic (default 'smoke-test')."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="smoke-test")
    return parser.parse_args()


def build_spark(app_name: str) -> SparkSession:
    """Create (or reuse) a local SparkSession configured for small local tests."""
    spark = (SparkSession.builder
             .appName(app_name)
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate()
            )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def read_kafka_stream(spark: SparkSession, bootstrap: str, topic: str,
                      starting_offsets: str = "earliest") -> DataFrame:
    """Return a streaming DataFrame with the raw Kafka records of `topic`."""
    q = (spark.readStream.format("kafka")
                         .option("kafka.bootstrap.servers", bootstrap)
                         .option("subscribe", topic)
                         .option("startingOffsets",starting_offsets))
    return q.load()


def to_readable(raw: DataFrame) -> DataFrame:
    """Convert raw Kafka records into human-readable columns:
    key, value, partition, offset, kafka_ts."""
    return raw.select(F.col("value").cast("string").alias("value"),
               F.col("key").cast("string").alias("key"), 
               F.col("partition").alias("partition"), 
               F.col("offset").alias("offset"), 
               F.col("timestamp").alias("kafka_ts")
               )


def main() -> None:
    """Wire everything together, start a console query and wait until Ctrl+C."""
    args = parse_args()
    spark = build_spark("kafka-console")
    (to_readable(
        read_kafka_stream(spark, args.bootstrap, args.topic))
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .trigger(processingTime="2 seconds")
        .start()
        .awaitTermination()
    )
    


if __name__ == "__main__":
    main()