"""Level 4 - Lit Bluesky en temps réel et envoie dans Kafka les posts anglais sur l'AI."""
import argparse
import json
import os
import re
import time
import uuid
from datetime import datetime
from itertools import cycle

from file_producer import to_bytes

# Flux public "Jetstream" v2 de Bluesky : ni compte ni clé. Deux serveurs, en cas de panne de l'un.
HOSTS = ["wss://jetstream.us-east.bsky.network", "wss://jetstream.us-west.bsky.network"]
PATH = "/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit"

# "AI" doit être en majuscules : cela évite les prénoms et les mots d'autres langues
TOPIC_AI = re.compile(
    r"\bA\.?I\b|(?i:\b(?:artificial intelligence|machine learning|chatgpt|openai|chatbots?|llms?)\b)"
)


def to_message(frame):
    """Transforme un événement Bluesky en message, ou renvoie None s'il ne nous intéresse pas."""
    event = json.loads(frame).get("payload", {})
    record = event.get("record") or {}
    text = " ".join((record.get("text") or "").split())
    if event.get("operation") != "create" or "en" not in (record.get("langs") or []):
        return None
    if not TOPIC_AI.search(text):
        return None
    uri = f"at://{event['did']}/{event['collection']}/{event['rkey']}"
    return {
        # Identifiant stable et anonyme : un post reçu deux fois garde le même id.
        # On n'enregistre pas l'auteur, le projet n'en a pas besoin.
        "id": str(uuid.uuid5(uuid.NAMESPACE_URL, uri)),
        "source": "bluesky",
        "text": text,
        "created_at": event["time"],
    }


def to_cursor(iso_time):
    """Date de l'événement en microsecondes, pour reprendre au même endroit après une coupure."""
    return int(datetime.fromisoformat(iso_time.replace("Z", "+00:00")).timestamp() * 1_000_000)


def stream(hosts=HOSTS, pause=2):
    """Produit les messages en continu et se reconnecte tout seul."""
    from websockets.exceptions import WebSocketException
    from websockets.sync.client import connect

    cursor = None
    for host in cycle(hosts):
        url = host + PATH + (f"&cursor={cursor}" if cursor else "")
        try:
            print(f"Connexion à {host}...")
            with connect(url, subprotocols=["xrpc.v1.json"], open_timeout=15) as ws:
                print("Connecté, en attente de posts sur l'AI (Ctrl+C pour arrêter).")
                while True:
                    frame = ws.recv(timeout=30)
                    seen = json.loads(frame).get("payload", {}).get("time")
                    if seen:
                        cursor = to_cursor(seen)
                    message = to_message(frame)
                    if message:
                        yield message
        except (OSError, WebSocketException) as error:   # TimeoutError est une OSError
            print(f"Connexion perdue ({type(error).__name__}), nouvel essai dans {pause} s.")
            time.sleep(pause)


def main():
    from kafka import KafkaProducer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=0, help="nombre de posts, 0 = sans limite")
    args = parser.parse_args()

    topic = os.getenv("KAFKA_TOPIC", "comments")
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"), acks="all")
    count = 0
    try:
        for message in stream():
            producer.send(topic, key=message["id"].encode("utf-8"), value=to_bytes(message)).get(timeout=15)
            count += 1
            print(f"[{count}] {message['text'][:110]}")
            if args.limit and count >= args.limit:
                break
    except KeyboardInterrupt:
        print("Arrêt demandé.")
    finally:
        producer.close()
    print(f"{count} posts envoyés dans le topic '{topic}'.")


if __name__ == "__main__":
    main()
