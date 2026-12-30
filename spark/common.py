"""Lecture du topic Kafka : ce code sert à tous les levels."""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

MESSAGE_SCHEMA = StructType([
    StructField("id", StringType()),
    StructField("source", StringType()),
    StructField("text", StringType()),
    StructField("created_at", StringType()),
])


def read_kafka(spark, servers, topic):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")   # relit aussi les anciens messages
        .option("maxOffsetsPerTrigger", 200)     # au plus 200 messages par micro-batch
        .load()
    )


def parse_messages(df):
    """Kafka fournit des octets dans 'value' : on les convertit en colonnes."""
    return (
        df.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
        .select("m.*")
        .where(F.col("text").isNotNull())        # ignore les messages mal formés
        .withColumn("created_at", F.to_timestamp("created_at"))
    )


def write_console(df):
    """Affiche les nouveaux résultats toutes les 5 secondes."""
    return (
        df.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 50)
        .trigger(processingTime="5 seconds")
        .start()
    )
