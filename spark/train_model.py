"""Level 2 - Entraîne le modèle sur Sentiment140 et le compare aux mots-clés."""
import argparse
import json
import sys
import tempfile
import zipfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from keyword_model import classify
from ml_model import build_pipeline, predict

TRAIN_FILE = "training.1600000.processed.noemoticon.csv"
TEST_FILE = "testdata.manual.2009.06.14.csv"
SCHEMA = "polarity INT, tweet_id STRING, date STRING, query STRING, user STRING, text STRING"


def load(spark, path):
    """Sentiment140 : 0 = négatif, 2 = neutre, 4 = positif. On retire les neutres."""
    return (
        spark.read.csv(str(path), schema=SCHEMA, encoding="ISO-8859-1", escape='"')
        .where(F.col("polarity").isin(0, 4) & F.col("text").isNotNull())
        .select("text", (F.col("polarity") == 4).cast("double").alias("label"))
        .dropDuplicates(["text"])
    )


def evaluate(df):
    """Compare la colonne 'sentiment' à la vraie étiquette."""
    pred, real = F.col("sentiment") == "positif", F.col("label") == 1
    r = df.select(
        F.count(F.when(pred & real, 1)).alias("tp"), F.count(F.when(~pred & ~real, 1)).alias("tn"),
        F.count(F.when(pred & ~real, 1)).alias("fp"), F.count(F.when(~pred & real, 1)).alias("fn"),
    ).first()
    total = r.tp + r.tn + r.fp + r.fn
    return {
        "exactitude": round((r.tp + r.tn) / total, 4),
        "f1_positif": round(2 * r.tp / max(2 * r.tp + r.fp + r.fn, 1), 4),
        "vrais_positifs": r.tp, "vrais_negatifs": r.tn,
        "faux_positifs": r.fp, "faux_negatifs": r.fn,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zip", default="/app/data/trainingandtestdata.zip")
    parser.add_argument("--model", default="/app/models/sentiment")
    parser.add_argument("--metrics", default="/app/docs/metrics_level2.json")
    parser.add_argument("--rows", type=int, default=200_000, help="nombre de tweets utilisés")
    args = parser.parse_args()

    if not Path(args.zip).exists():
        sys.exit(f"Fichier introuvable : {args.zip}\nMets trainingandtestdata.zip dans le dossier data/.")

    spark = SparkSession.builder.appName("sentiment-train").config("spark.ui.showConsoleProgress", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    with tempfile.TemporaryDirectory() as tmp:
        print("1/4 Lecture des données...")
        with zipfile.ZipFile(args.zip) as z:
            z.extract(TRAIN_FILE, tmp)
            z.extract(TEST_FILE, tmp)

        data = load(spark, Path(tmp) / TRAIN_FILE).orderBy(F.xxhash64("text")).limit(args.rows).repartition(8).cache()
        # 80 % pour apprendre, 20 % jamais vus pendant l'entraînement
        train, test = data.randomSplit([0.8, 0.2], seed=42)
        train, test = train.cache(), test.cache()
        manual = load(spark, Path(tmp) / TEST_FILE).cache()
        n_train, n_test, n_manual = train.count(), test.count(), manual.count()

        print(f"2/4 Entraînement sur {n_train} tweets (quelques minutes)...")
        model = build_pipeline().fit(train)

        print("3/4 Évaluation...")
        metrics = {"tweets_entrainement": n_train}
        for name, n, df in (("test", n_test, test), ("test_annote_a_la_main", n_manual, manual)):
            metrics[name] = {
                "tweets": n,
                "mots_cles": evaluate(classify(df)),
                "mllib": evaluate(predict(model, df)),
            }

        print("4/4 Sauvegarde...")
        model.write().overwrite().save(args.model)
        Path(args.metrics).parent.mkdir(parents=True, exist_ok=True)
        Path(args.metrics).write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"\n{'':<26}{'tweets':>8}{'mots-clés':>12}{'MLlib':>9}")
    for name in ("test", "test_annote_a_la_main"):
        m = metrics[name]
        print(f"{name:<26}{m['tweets']:>8}{m['mots_cles']['exactitude']:>12.1%}{m['mllib']['exactitude']:>9.1%}")
    print("\nModèle prêt.")
    spark.stop()


if __name__ == "__main__":
    main()
