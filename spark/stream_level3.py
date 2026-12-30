"""Level 3 - Kafka -> Spark + MLlib -> Elasticsearch (et console)."""
import json
import os
import sys
import urllib.request

from pyspark.ml import PipelineModel
from pyspark.ml.feature import StopWordsRemover
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import parse_messages, read_kafka
from keyword_model import classify
from ml_model import predict

ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


def main_words(stop_words):
    """Mots utiles du message, sans liens, @mentions ni mots vides (the, is, my...)."""
    clean = F.regexp_replace(F.lower("text"), "https?://[^ ]+|www[.][^ ]+|@[^ ]+", " ")
    words = F.split(F.regexp_replace(clean, "’", "'"), "[^a-z']+")
    stop = F.array(*[F.lit(w) for w in stop_words])
    return F.array_distinct(
        F.filter(words, lambda w: (F.length(w) > 2) & ~F.array_contains(stop, w)))


def build_documents(messages, model, stop_words):
    """Une ligne du résultat = un document Elasticsearch."""
    scored = classify(messages).withColumnRenamed("sentiment", "sentiment_mots_cles")
    scored = predict(model, scored)
    return scored.select(
        "id", "source", "text",
        main_words(stop_words).alias("mots"),
        F.date_format("created_at", ISO).alias("created_at"),
        F.date_format(F.current_timestamp(), ISO).alias("processed_at"),
        "sentiment", "sentiment_mots_cles", "proba_positif",
        F.when(F.col("proba_positif").between(0.4, 0.6), "hesitant").otherwise("sur").alias("certitude"),
        (F.col("sentiment") == F.col("sentiment_mots_cles")).alias("modeles_accord"),
    )


def send_bulk(rows, es_url, index):
    """Envoie tous les documents du micro-batch en une seule requête (API _bulk)."""
    lines = []
    for row in rows:
        document = row.asDict()
        # Même id = document remplacé, donc pas de doublon si un message est relu
        lines.append(json.dumps({"index": {"_index": index, "_id": document["id"]}}))
        lines.append(json.dumps(document, ensure_ascii=False))
    request = urllib.request.Request(
        f"{es_url}/_bulk",
        data=("\n".join(lines) + "\n").encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        result = json.load(response)
    if result["errors"]:
        errors = [i["index"]["error"] for i in result["items"] if "error" in i["index"]]
        raise RuntimeError(f"Elasticsearch a refusé {len(errors)} document(s) : {errors[0]}")


def write_elasticsearch(df, es_url, index, checkpoint):
    def save_batch(batch, batch_id):
        """Appelée par Spark à chaque micro-batch."""
        batch.persist()              # évite de recalculer pour l'affichage
        try:
            rows = batch.collect()   # au plus 200 messages, voir read_kafka
            if rows:
                send_bulk(rows, es_url, index)
                print(f"Batch {batch_id} : {len(rows)} documents envoyés dans '{index}'")
                batch.select("text", "sentiment", "proba_positif", "certitude").show(50, False)
        finally:
            batch.unpersist()

    return (
        df.writeStream.foreachBatch(save_batch)
        .option("checkpointLocation", checkpoint)  # mémorise ce qui a déjà été lu dans Kafka
        .trigger(processingTime="5 seconds")
        .start()
    )


def main():
    model_path = os.getenv("MODEL_PATH", "/app/models/sentiment")
    if not os.path.isdir(model_path):
        sys.exit("Aucun modèle trouvé. Lance d'abord : docker compose run --rm train")

    spark = SparkSession.builder.appName("sentiment-level3").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    model = PipelineModel.load(model_path)
    stop_words = StopWordsRemover.loadDefaultStopWords("english")

    raw = read_kafka(
        spark,
        os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        os.getenv("KAFKA_TOPIC", "comments"),
    )
    documents = build_documents(parse_messages(raw), model, stop_words)

    write_elasticsearch(
        documents,
        os.getenv("ES_URL", "http://elasticsearch:9200"),
        os.getenv("ES_INDEX", "comments"),
        "/tmp/checkpoints/elasticsearch",
    ).awaitTermination()


if __name__ == "__main__":
    main()
