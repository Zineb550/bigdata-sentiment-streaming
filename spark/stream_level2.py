"""Level 2 - Kafka -> Spark Structured Streaming -> modèle MLlib -> console."""
import os
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import parse_messages, read_kafka, write_console
from keyword_model import classify
from ml_model import predict


def main():
    model_path = os.getenv("MODEL_PATH", "/app/models/sentiment")
    if not os.path.isdir(model_path):
        sys.exit("Aucun modèle trouvé. Lance d'abord : docker compose run --rm train")

    spark = SparkSession.builder.appName("sentiment-level2").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    model = PipelineModel.load(model_path)   # chargé une seule fois, au démarrage

    raw = read_kafka(
        spark,
        os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        os.getenv("KAFKA_TOPIC", "comments"),
    )
    # On garde l'avis du level 1 à côté, pour comparer les deux modèles
    messages = classify(parse_messages(raw)).withColumnRenamed("sentiment", "mots_cles")
    result = predict(model, messages).withColumnRenamed("sentiment", "mllib")
    write_console(
        result.select("text", "mots_cles", "mllib", "proba_positif",
                      F.when(F.col("mots_cles") != F.col("mllib"), "<--").otherwise("").alias("diff"))
    ).awaitTermination()


if __name__ == "__main__":
    main()
