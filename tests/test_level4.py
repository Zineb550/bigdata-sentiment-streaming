import json
import sys
from pathlib import Path
from threading import Thread

import pytest
from websockets.sync.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "producer")]

from bluesky_producer import stream, to_message  # noqa: E402


def frame(text="AI is great", langs=("en",), operation="create", rkey="1"):
    record = None if operation == "delete" else {"text": text, "langs": list(langs)}
    return json.dumps({"$type": "message", "payload": {
        "did": "did:plc:abc", "time": "2026-12-30T19:00:00.123456Z", "operation": operation,
        "collection": "app.bsky.feed.post", "rkey": rkey, "record": record}})


def test_message():
    message = to_message(frame("AI is\n\ngreat"))
    assert message["text"] == "AI is great" and message["source"] == "bluesky"
    assert message["id"] == to_message(frame())["id"]
    assert "did:plc" not in json.dumps(message)


@pytest.mark.parametrize("text,kept", [
    ("I love ChatGPT", True), ("The A.I. bubble", True), ("AI-generated art", True),
    ("I said hi", False), ("ai ai ai", False), ("PAIN", False), ("New LLMs are out", True),
])
def test_topic(text, kept):
    assert (to_message(frame(text)) is not None) == kept


def test_ignored_events():
    assert to_message(frame(langs=("fr",))) is None
    assert to_message(frame(operation="delete")) is None
    assert to_message(json.dumps({"$type": "error"})) is None


def test_reconnects_with_cursor():
    paths = []

    def handler(ws):
        paths.append(ws.request.path)
        ws.send(frame(rkey=str(len(paths))))   # un post, puis le serveur coupe

    with serve(handler, "127.0.0.1", 0, subprotocols=["xrpc.v1.json"]) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        port = server.socket.getsockname()[1]
        messages = stream([f"ws://127.0.0.1:{port}"], pause=0)
        first, second = next(messages), next(messages)
        messages.close()
        server.shutdown()
    assert first["id"] != second["id"]
    assert "cursor" not in paths[0] and paths[1].endswith("cursor=1798657200123456")
