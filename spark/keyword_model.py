"""Level 1 - Modèle simple : on compte les mots positifs et négatifs."""
from pyspark.sql import functions as F

POSITIVE = [
    "good", "great", "excellent", "amazing", "awesome", "love", "loved", "like", "best",
    "perfect", "happy", "nice", "fantastic", "wonderful", "helpful", "useful", "easy",
    "fast", "impressive", "recommend", "enjoy", "enjoyed", "beautiful", "thanks", "works",
]
NEGATIVE = [
    "bad", "terrible", "awful", "horrible", "hate", "hated", "worst", "poor", "slow",
    "broken", "useless", "disappointed", "disappointing", "sad", "angry", "boring",
    "annoying", "waste", "bug", "bugs", "crash", "crashes", "fail", "fails", "scary", "ugly",
]


def _count(words):
    keywords = F.array(*[F.lit(w) for w in words])
    return F.size(F.filter("words", lambda w: F.array_contains(keywords, w)))


def classify(df):
    """score = nb mots positifs - nb mots négatifs. Un score nul est classé positif."""
    return (
        df.withColumn("words", F.split(F.lower("text"), "[^a-z]+"))
        .withColumn("score", _count(POSITIVE) - _count(NEGATIVE))
        .withColumn("sentiment", F.when(F.col("score") >= 0, "positif").otherwise("negatif"))
        .drop("words")
    )
