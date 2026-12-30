# Une seule image pour le producer et pour Spark
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Télécharge le connecteur Kafka pendant le build : le démarrage est ensuite rapide
ENV KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
RUN python -c "import os; from pyspark.sql import SparkSession; SparkSession.builder.master('local[1]').config('spark.jars.packages', os.environ['KAFKA_PACKAGE']).getOrCreate().stop()"

ENV PYTHONUNBUFFERED=1
