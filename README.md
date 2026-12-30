# Analyse de sentiments en temps réel avec Kafka et Spark

Mini projet Big Data : chaque commentaire envoyé dans Kafka est lu par Spark Structured Streaming, puis classé **positif** ou **négatif**.

**Groupe :** Zineb El Hadi, Hafsa Benabou, Hassan Benelmoudden

## Avancement

- [x] Level 1 : fichier texte, Kafka, Spark, modèle par mots-clés
- [x] Level 2 : classification avec Spark MLlib
- [x] Level 3 : Elasticsearch et Kibana
- [x] Level 4 : lecture en temps réel de Bluesky (sujet : AI)
- [ ] Level 5 : capsule vidéo

## Architecture

```mermaid
flowchart LR
    F[Fichier texte] --> P[Producer fichier] --> K[(Kafka<br/>topic comments)] --> S[Spark Structured Streaming<br/>modèle MLlib] --> E[(Elasticsearch)] --> B[Kibana]
    B1[Bluesky] --> P2[Producer Bluesky] --> K
    D[(Sentiment140)] -.-> T[Entraînement<br/>une seule fois] -.-> M[Modèle sauvegardé] -.-> S
```

## Lancer le projet

Prérequis : Docker Desktop et [Sentiment140](https://cs.stanford.edu/people/alecmgo/trainingandtestdata.zip), à placer dans `data/` sans le dézipper.

```bash
docker compose build                    # construit l'image
docker compose run --rm train           # entraîne le modèle (une seule fois)
docker compose up -d                    # démarre tous les services
docker compose logs -f spark            # terminal 1 : résultats
docker compose run --rm producer        # terminal 2 : envoi des commentaires
docker compose run --rm bluesky         # ou : posts Bluesky en temps réel (Ctrl+C pour arrêter)
docker compose down                     # arrête tout
```

- Kibana : http://localhost:5601
- Elasticsearch : http://localhost:9200/comments/_count
- Spark : http://localhost:4040

## Format d'un message

```json
{"id": "...", "source": "file", "text": "I love this website", "created_at": "2026-12-30T17:00:00.000+00:00"}
```

## Level 1 : modèle par mots-clés

`score = nombre de mots positifs - nombre de mots négatifs`. Le commentaire est négatif si le score est inférieur à 0, sinon positif.

Limites : la négation est ignorée (« not good » est classé positif) et un commentaire sans mot-clé est classé positif par défaut. Le level 2 remplace ces règles par un modèle entraîné.

Pour rejouer un ancien level (PowerShell) : `$env:SPARK_APP="stream_level1.py"` puis `docker compose up -d spark`.

## Level 2 : modèle MLlib

Pipeline : nettoyage, découpage en mots, paires de mots (« not good »), TF-IDF, puis régression logistique. Le modèle est entraîné sur un échantillon de 200 000 tweets de Sentiment140 : 80 % pour l'entraînement, 20 % pour le test.

Les scores des deux modèles, mesurés sur les mêmes tweets, sont dans `docs/metrics_level2.json`.

Limites : les étiquettes de Sentiment140 viennent des émoticônes, donc elles contiennent des erreurs. Les messages neutres sont quand même classés positif ou négatif : `proba_positif` proche de 0,5 indique que le modèle hésite.

## Level 3 : Elasticsearch et Kibana

À chaque micro-batch, `foreachBatch` envoie les messages classés dans l'index `comments` avec l'API `_bulk` d'Elasticsearch. L'identifiant du message sert d'identifiant au document : un message relu remplace l'ancien, sans doublon.

Champs utiles : `sentiment`, `proba_positif`, `certitude` (`hesitant` si la probabilité est entre 0,4 et 0,6), `mots`, `modeles_accord`, `source`, `created_at`.

## Level 4 : Bluesky en temps réel

Le producer se connecte à [Jetstream](https://bsky.network/docs/jetstream), le flux public de Bluesky, sans compte ni clé. Il garde les nouveaux posts en anglais qui parlent d'AI et les envoie dans le même topic. Spark, Elasticsearch et Kibana ne changent pas.

En cas de coupure, il se reconnecte et reprend au dernier instant lu. L'auteur des posts n'est pas enregistré.

Limite : le modèle a été entraîné sur des tweets de 2009, donc il connaît mal le vocabulaire actuel de l'AI.

## Tests

```bash
pip install -r requirements.txt pytest
pytest -s
```
