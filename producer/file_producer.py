"""Level 1 - Lit un fichier texte ligne par ligne et envoie chaque ligne dans Kafka."""
import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone


def build_message(line, source="file"):
    """Transforme une ligne de texte en message. Renvoie None si la ligne est vide."""
    text = line.strip()
    if not text:
        return None
    return {
        "id": str(uuid.uuid4()),
        "source": source,
        "text": text,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }


def main():
    from kafka import KafkaProducer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", required=True)
    parser.add_argument("--delay", type=float, default=0.5, help="pause entre deux messages (s)")
    args = parser.parse_args()

    topic = os.getenv("KAFKA_TOPIC", "comments")
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        acks="all",  # Kafka confirme que chaque message est bien enregistré
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda msg: json.dumps(msg, ensure_ascii=False).encode("utf-8"),
    )

    count = 0
    try:
        with open(args.file, encoding="utf-8") as f:
            for line in f:
                message = build_message(line)
                if message is None:
                    continue
                meta = producer.send(topic, key=message["id"], value=message).get(timeout=15)
                count += 1
                print(f"[{count}] partition={meta.partition} offset={meta.offset} | {message['text']}")
                time.sleep(args.delay)
    except KeyboardInterrupt:
        print("Arrêt demandé.")
    finally:
        producer.close()
    print(f"{count} messages envoyés dans le topic '{topic}'.")


if __name__ == "__main__":
    main()
