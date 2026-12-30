import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "spark"), str(ROOT / "producer"), str(ROOT / "elastic")]

import pytest  # noqa: E402
import setup_elastic  # noqa: E402
from common import parse_messages  # noqa: E402
from file_producer import build_message, to_bytes  # noqa: E402
from ml_model import build_pipeline  # noqa: E402
from stream_level3 import build_documents, write_elasticsearch  # noqa: E402


def test_documents_match_mapping(tmp_path):
    spark = SparkSession.builder.master("local[2]").getOrCreate()
    data = spark.createDataFrame([("good app", 1.0), ("bad app", 0.0)] * 5, ["text", "label"])
    model = build_pipeline(features=1024).fit(data)
    (tmp_path / "in.txt").write_bytes(to_bytes(build_message("The app is good https://t.co/x @bob")))
    docs = build_documents(parse_messages(spark.readStream.text(str(tmp_path))), model, ["the", "is"])
    assert set(docs.columns) == set(setup_elastic.MAPPING["mappings"]["properties"])

    query = docs.writeStream.format("memory").queryName("docs").trigger(availableNow=True).start()
    query.awaitTermination()
    row = spark.table("docs").first()
    assert row.mots == ["app", "good"]
    assert row.sentiment == "positif" and row.modeles_accord is True
    assert "T" in row.created_at and "T" in row.processed_at


def test_setup_calls(monkeypatch, capsys):
    calls = []

    class Fake(BaseHTTPRequestHandler):
        def answer(self):
            size = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(size)) if size else None
            calls.append((self.command, self.path, body))
            exists = self.command == "PUT" and sum(c[0] == "PUT" for c in calls) > 1
            self.send_response(400 if exists else 200)
            self.end_headers()
            self.wfile.write(b"resource_already_exists_exception" if exists else b"{}")
        do_GET = do_PUT = do_POST = answer

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Fake)
    Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(setup_elastic, "ES", url)
    monkeypatch.setattr(setup_elastic, "KIBANA", url)
    setup_elastic.create_index()
    setup_elastic.create_index()   # deuxième lancement : l'index existe déjà
    setup_elastic.create_data_view()
    server.shutdown()
    assert "déjà présent" in capsys.readouterr().out
    assert calls[-1][1] == "/api/data_views/data_view"
    assert calls[-1][2]["data_view"]["timeFieldName"] == "created_at"


@pytest.mark.parametrize("refuse", [False, True])
def test_bulk_streaming(tmp_path, refuse):
    """Le flux complet, avec un faux Elasticsearch qui reçoit les documents."""
    received = {}

    class Fake(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.path == "/_bulk"
            body = self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8")
            assert body.endswith("\n")
            lines = [json.loads(line) for line in body.splitlines()]
            for action, document in zip(lines[::2], lines[1::2]):
                assert action["index"]["_index"] == "comments"
                received[action["index"]["_id"]] = document
            items = [{"index": {"error": "mapping"} if refuse else {"status": 201}}]
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"errors": refuse, "items": items}).encode())

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Fake)
    Thread(target=server.serve_forever, daemon=True).start()

    spark = SparkSession.builder.master("local[2]").getOrCreate()
    data = spark.createDataFrame([("good app", 1.0), ("bad app", 0.0)] * 5, ["text", "label"])
    model = build_pipeline(features=1024).fit(data)
    source = tmp_path / "in"
    source.mkdir()
    texts = ["Café is good 🔥", 'He said "bad"\nreally', "ok"]
    (source / "in.txt").write_bytes(b"\n".join(to_bytes(build_message(t)) for t in texts))
    docs = build_documents(parse_messages(spark.readStream.text(str(source))), model, ["is"])
    query = write_elasticsearch(docs, f"http://127.0.0.1:{server.server_port}", "comments", str(tmp_path / "cp"))
    try:
        if refuse:
            with pytest.raises(Exception, match="refus"):
                query.processAllAvailable()
        else:
            query.processAllAvailable()
            assert {d["text"] for d in received.values()} == set(texts)
            assert all(set(d) == set(setup_elastic.MAPPING["mappings"]["properties"]) for d in received.values())
    finally:
        query.stop()
        server.shutdown()
