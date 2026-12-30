"""Level 2 - Modèle MLlib : TF-IDF + régression logistique."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import (
    IDF, HashingTF, NGram, RegexTokenizer, SQLTransformer, VectorAssembler,
)
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

# Le nettoyage fait partie du pipeline : il est donc identique à l'entraînement et en streaming.
# On retire les liens et les @mentions, et on unifie les apostrophes (don’t -> don't).
CLEAN_SQL = """
SELECT *, regexp_replace(
            regexp_replace(lower(text), 'https?://[^ ]+|www[.][^ ]+|@[^ ]+', ' '),
            '’', "'") AS clean
FROM __THIS__
"""


def build_pipeline(features=2 ** 17):
    return Pipeline(stages=[
        SQLTransformer(statement=CLEAN_SQL),
        # Découpe en mots d'au moins 2 lettres, en gardant l'apostrophe
        RegexTokenizer(inputCol="clean", outputCol="words", pattern="[a-z']+",
                       gaps=False, minTokenLength=2),
        # Paires de mots : "not good" devient une information à part entière
        NGram(n=2, inputCol="words", outputCol="pairs"),
        HashingTF(inputCol="words", outputCol="words_tf", numFeatures=features),
        HashingTF(inputCol="pairs", outputCol="pairs_tf", numFeatures=features),
        IDF(inputCol="words_tf", outputCol="words_tfidf", minDocFreq=2),
        IDF(inputCol="pairs_tf", outputCol="pairs_tfidf", minDocFreq=2),
        VectorAssembler(inputCols=["words_tfidf", "pairs_tfidf"], outputCol="features"),
        LogisticRegression(labelCol="label", featuresCol="features", maxIter=50, regParam=0.05),
    ])


def predict(model, df):
    """Ajoute 'sentiment' et 'proba_positif' (entre 0 et 1) à chaque message."""
    return (
        model.transform(df)
        .withColumn("proba_positif", F.round(vector_to_array("probability")[1], 3))
        .withColumn("sentiment", F.when(F.col("prediction") == 1, "positif").otherwise("negatif"))
        .select(*df.columns, "sentiment", "proba_positif")
    )
