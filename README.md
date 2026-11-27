# Plateforme de détection de fraude bancaire — Big Data & IA

Projet du module *Big Data et IA avec Spark et Hadoop* Vanacker Louis - M2 IA - Ecole Hexagone

Flux complet : **Kafka** (transactions) → **Spark Streaming** → **HDFS** (Parquet) → **MongoDB** (graphe) → **Gephi**
→ **Spark MLlib** (modèle de détection) → **scoring en temps réel** des nouvelles transactions
→ **Agent IA Llama 3.2** qui réagit à chaque fraude détectée (explication + email client).

## Contenu

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Cluster : Kafka + Zookeeper, HDFS, Spark (master + worker), MongoDB, Ollama, interfaces web |
| `producer/producer.py` | Partie 1 — producteur Kafka qui simule des transactions JSON |
| `spark/1_streaming.py` | Partie 1 — Spark Streaming : nettoyage, stockage Parquet sur HDFS, métriques par minute |
| `spark/2_graphe.py` | Partie 2 — HDFS → MongoDB : noeuds (comptes) et arêtes (transactions) |
| `gephi/export_gephi.py` | Partie 2 — MongoDB → CSV pour Gephi |
| `spark/3_modele.py` | Partie 3 — Régression Logistique vs Random Forest (AUC, matrice de confusion, rappel), sauvegarde du meilleur modèle |
| `spark/4_scoring.py` | Partie 3 → 4 — chaque nouvelle transaction Kafka passe dans le modèle ; les fraudes deviennent des alertes MongoDB |
| `agent/agent.py` | Partie 4 — agent IA qui surveille les alertes : explication pour le conseiller et email au client |

## Lancement

```bash
docker compose up -d --build
docker exec namenode hdfs dfsadmin -safemode wait
docker exec ollama ollama pull llama3.2:3b
```

| Étape | Commande |
|---|---|
| Producteur (terminal 1) | `docker exec -it python-app python producer/producer.py` |
| Streaming (terminal 2) | `docker exec -it spark-master spark-submit /opt/jobs/1_streaming.py` |
| Graphe (après ~10 min) | `docker exec -it spark-master spark-submit /opt/jobs/2_graphe.py` |
| Export Gephi | `docker exec -it python-app python gephi/export_gephi.py` |
| Modèle | `docker exec -it spark-master spark-submit /opt/jobs/3_modele.py` |
| Scoring temps réel (terminal 3) | `docker exec -it spark-master spark-submit /opt/jobs/4_scoring.py` |
| Agent IA (terminal 4) | `docker exec -it python-app python agent/agent.py` |

## Interfaces web

| Service | Adresse |
|---|---|
| Spark | http://localhost:8080 |
| HDFS | http://localhost:9870 |
| Kafka UI | http://localhost:8085 |
| Mongo Express | http://localhost:8082 |

Arrêt : `docker compose stop` · Remise à zéro complète : `docker compose down -v`
