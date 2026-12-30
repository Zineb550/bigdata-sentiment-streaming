import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "spark"), str(ROOT / "producer")]

from common import parse_messages  # noqa: E402
from file_producer import build_message  # noqa: E402
from keyword_model import classify  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = SparkSession.builder.master("local[2]").getOrCreate()
    yield session
    session.stop()


def test_empty_line_is_ignored():
    assert build_message("  \n") is None


@pytest.mark.parametrize("text,score,sentiment", [
    ("I LOVE it, great!", 2, "positif"),
    ("Terrible and slow", -2, "negatif"),
    ("My order arrived", 0, "positif"),
    ("goodness", 0, "positif"),
])
def test_keywords(spark, text, score, sentiment):
    row = classify(spark.createDataFrame([(text,)], ["text"])).first()
    assert (row.score, row.sentiment) == (score, sentiment)


def test_streaming_pipeline(spark, tmp_path):
    """Même traitement que stream_level1, avec des fichiers à la place de Kafka."""
    lines = (ROOT / "data" / "comments_sample.txt").read_text(encoding="utf-8").splitlines()
    messages = [json.dumps(build_message(line)) for line in lines]
    (tmp_path / "in.txt").write_text("\n".join(messages + ["pas du json"]), encoding="utf-8")

    stream = spark.readStream.text(str(tmp_path))
    query = (classify(parse_messages(stream)).writeStream.format("memory")
             .queryName("result").trigger(availableNow=True).start())
    query.awaitTermination()

    rows = spark.table("result").collect()
    assert len(rows) == len(lines)
    assert all(r.created_at is not None for r in rows)
    spark.table("result").select("text", "score", "sentiment").show(50, 70)
