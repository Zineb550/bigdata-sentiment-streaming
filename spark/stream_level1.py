"""Level 1 - Kafka -> Spark Structured Streaming -> mots-clés -> console."""
import os

from pyspark.sql import SparkSession

from common import parse_messages, read_kafka, write_console
from keyword_model import classify


def main():
    spark = SparkSession.builder.appName("sentiment-level1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    raw = read_kafka(
        spark,
        os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        os.getenv("KAFKA_TOPIC", "comments"),
    )
    result = classify(parse_messages(raw))
    write_console(result.select("source", "text", "score", "sentiment")).awaitTermination()


if __name__ == "__main__":
    main()
