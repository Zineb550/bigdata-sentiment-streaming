import json
import sys
from pathlib import Path

import pytest
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "spark"), str(ROOT / "producer")]

from common import parse_messages, write_console  # noqa: E402
from file_producer import build_message, to_bytes  # noqa: E402
from ml_model import build_pipeline, predict  # noqa: E402

EXAMPLES = [("good product", 1.0), ("very good service", 1.0), ("good and fast", 1.0),
            ("not good product", 0.0), ("not good service", 0.0), ("really not good", 0.0)] * 5


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[2]").getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="module")
def model(spark, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("model") / "m")
    build_pipeline(features=2 ** 12).fit(spark.createDataFrame(EXAMPLES, ["text", "label"])).write().save(path)
    return PipelineModel.load(path)


def test_negation_is_learned(spark, model):
    df = spark.createDataFrame([("good service",), ("not good at all",)], ["text"])
    good, bad = predict(model, df).collect()
    assert (good.sentiment, bad.sentiment) == ("positif", "negatif")
    assert good.proba_positif > 0.5 > bad.proba_positif


def test_link_mention_and_apostrophe(spark, model):
    df = spark.createDataFrame([("@bob don’t see https://x.com/abc now",)], ["text"])
    assert model.transform(df).first().words == ["don't", "see", "now"]


def test_emoji_only_message(spark, model):
    assert predict(model, spark.createDataFrame([("🔥🔥",)], ["text"])).count() == 1


def test_streaming_console(spark, model, tmp_path):
    (tmp_path / "in.txt").write_bytes(to_bytes(build_message("not good")))
    stream = parse_messages(spark.readStream.text(str(tmp_path)))
    query = write_console(predict(model, stream))
    try:
        query.processAllAvailable()
        assert query.exception() is None
        assert query.recentProgress[0]["numInputRows"] == 1
    finally:
        query.stop()
