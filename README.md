# Analyse de sentiments en temps réel avec Kafka et Spark

Mini projet Big Data : chaque commentaire envoyé dans Kafka est lu par Spark Structured Streaming, puis classé **positif** ou **négatif**.

**Groupe :** Zineb El Hadi, Hafsa Benabou, Hassan Benelmoudden

## Avancement

- [x] Level 1 : fichier texte, Kafka, Spark, modèle par mots-clés
- [ ] Level 2 : classification avec Spark MLlib
- [ ] Level 3 : Elasticsearch et Kibana
- [ ] Level 4 : lecture en temps réel de Bluesky (sujet : AI)
- [ ] Level 5 : capsule vidéo

## Architecture du level 1

```mermaid
flowchart LR
    F[Fichier texte] --> P[Producer Python] --> K[(Kafka<br/>topic comments)] --> S[Spark Structured Streaming<br/>mots-clés] --> C[Console]
```

## Lancer le projet

Prérequis : Docker Desktop.

```bash
docker compose up -d --build            # démarre Zookeeper, Kafka et Spark
docker compose logs -f spark            # terminal 1 : résultats
docker compose run --rm producer        # terminal 2 : envoi des commentaires
docker compose down                     # arrête tout
```

L'interface de Spark est sur http://localhost:4040.

## Format d'un message

```json
{"id": "...", "source": "file", "text": "I love this website", "created_at": "2026-12-30T17:00:00.000+00:00"}
```

## Modèle du level 1

`score = nombre de mots positifs - nombre de mots négatifs`. Le commentaire est négatif si le score est inférieur à 0, sinon positif.

Limites : la négation est ignorée (« not good » est classé positif) et un commentaire sans mot-clé est classé positif par défaut. Le level 2 remplace ces règles par un modèle entraîné.

## Tests

```bash
pip install -r requirements.txt pytest
pytest -s
```
