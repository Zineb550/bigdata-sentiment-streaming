"""Level 3 - Prépare l'index Elasticsearch, puis la data view de Kibana."""
import json
import os
import sys
import time
import urllib.error
import urllib.request

ES = os.getenv("ES_URL", "http://elasticsearch:9200")
KIBANA = os.getenv("KIBANA_URL", "http://kibana:5601")
INDEX = os.getenv("ES_INDEX", "comments")

# keyword = valeur exacte, pour compter et filtrer ; text = recherche dans le contenu
MAPPING = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0},
    "mappings": {"properties": {
        "id": {"type": "keyword"},
        "source": {"type": "keyword"},
        "text": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 1000}}},
        "mots": {"type": "keyword"},
        "created_at": {"type": "date"},
        "processed_at": {"type": "date"},
        "sentiment": {"type": "keyword"},
        "sentiment_mots_cles": {"type": "keyword"},
        "proba_positif": {"type": "float"},
        "certitude": {"type": "keyword"},
        "modeles_accord": {"type": "boolean"},
    }},
}


def call(method, url, body=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json", "kbn-xsrf": "true"}
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.status


def wait(url, name, attempts=60, delay=5):
    for _ in range(attempts):
        try:
            if call("GET", url) == 200:
                return
        except OSError:
            pass
        print(f"En attente de {name}...")
        time.sleep(delay)
    sys.exit(f"{name} ne répond pas.")


def create_index():
    wait(f"{ES}/_cluster/health", "Elasticsearch")
    try:
        call("PUT", f"{ES}/{INDEX}", MAPPING)
        print(f"Index '{INDEX}' créé.")
    except urllib.error.HTTPError as error:
        details = error.read().decode("utf-8")
        if "resource_already_exists_exception" not in details:
            sys.exit(f"Erreur Elasticsearch : {details}")
        print(f"Index '{INDEX}' déjà présent.")


def create_data_view():
    wait(f"{KIBANA}/api/status", "Kibana")
    try:
        call("POST", f"{KIBANA}/api/data_views/data_view", {
            "override": True,
            "data_view": {"id": INDEX, "title": INDEX, "name": "Commentaires",
                          "timeFieldName": "created_at"},
        })
    except urllib.error.HTTPError as error:
        sys.exit(f"Erreur Kibana : {error.read().decode('utf-8')}")
    print("Kibana est prêt : http://localhost:5601")


if __name__ == "__main__":
    {"index": create_index, "kibana": create_data_view}[sys.argv[1]]()
