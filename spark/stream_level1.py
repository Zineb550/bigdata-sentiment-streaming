"""Level 1 - Kafka -> Spark Structured Streaming -> mots-clés -> console."""
import os

from pyspark.sql import SparkSession

from common import parse_messages, read_kafka
from keyword_model import classify


def main():
    spark = SparkSession.builder.appName("sentiment-level1").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka(
        spark,
        os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        os.getenv("KAFKA_TOPIC", "comments"),
    )
    result = classify(parse_messages(raw))

    query = (
        result.select("source", "text", "score", "sentiment")
        .writeStream.format("console")
        .outputMode("append")                    # affiche seulement les nouvelles lignes
        .option("truncate", "false")
        .option("numRows", 50)
        .trigger(processingTime="5 seconds")     # un micro-batch toutes les 5 secondes
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
