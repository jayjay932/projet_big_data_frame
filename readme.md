# Lakehouse IDF Transport — Data Platform

## Réalisé par

**Jason Mampouya** & **Salma Dissi**  
Mastère Data Engineering & Intelligence Artificielle — EFREI Paris 2025-2026

---

## 1. Objectif du projet

Ce projet met en place une plateforme Big Data complète permettant d’analyser les données de transport ferroviaire en Île-de-France.

L’objectif est de répondre à la problématique suivante :

 Comment analyser la fréquentation du réseau ferroviaire en Île-de-France, évaluer la performance des lignes, et anticiper les risques de perturbations selon les conditions météorologiques ?

Pour cela, nous utilisons une architecture Lakehouse basée sur Hadoop, Spark, Hive, PostgreSQL, MySQL, une API Flask sécurisée par JWT, et un dashboard Streamlit.

---

## 2. Architecture globale

Le projet suit une architecture médaillon avec trois couches principales : **Bronze**, **Silver** et **Gold**.

```txt
Sources 
   │
   
feeder.py
   │
   ▼
Couche Bronze — HDFS
Données brutes converties en Parquet partitionné
   │
   
processor.py
   │
   
Couche Silver — HDFS + Hive
Données nettoyées, enrichies et structurées
   │
   
datamart.py
   │
   
Couche Gold — PostgreSQL + MySQL
Tables finales prêtes pour l’analyse
   │
   
api.py
   │
   
API REST Flask sécurisée avec JWT
   │
   
dashboard.py
   │
   
Dashboard Streamlit
```

---

## 3. Stack technique

| Composant | Technologie |
|---|---|
| Stockage distribué | HDFS |
| Traitement distribué | Apache Spark |
| Gestionnaire de ressources | YARN |
| Data Warehouse | Hive |
| Format de stockage | Parquet Snappy |
| Datamarts | PostgreSQL + MySQL |
| API REST | Flask |
| Sécurité API | JWT |
| Visualisation | Streamlit + Plotly |
| Orchestration | Docker / Docker Compose |
| Langage principal | Python |

---

## 4. Structure du projet

```txt
lakehouse_transport/
├── docker-compose.yml
├── hadoop.env
├── hadoop-hive.env
├── pipeline/
│   ├── feeder.py
│   ├── processor.py
│   └── datamart.py
├── source/
│   ├── validations_gares.csv
│   ├── ponctualite_lignes.csv
│   └── meteo_idf.csv
├── api/
│   └── api.py
├── dashboard/
│   └── dashboard.py
├── sql/
│   ├── init_postgres.sql
│   └── init_mysql.sql
└── logs/
    ├── feeder.txt
    ├── processor.txt
    └── datamart.txt
```

---

## 5. Démarrage du projet

### Étape 1 — Lancer le cluster Docker

```bash
docker-compose up -d
```

Vérifier que les conteneurs sont bien démarrés :

```bash
docker ps
```

Les principaux conteneurs attendus sont :

- `namenode`
- `datanode`
- `resourcemanager`
- `nodemanager`
- `spark-master`
- `spark-worker-1`
- `spark-worker-2`
- `hive-server`
- `hive-metastore`
- `hive-metastore-postgresql`
- `mysql`
- `api`
- `streamlit`

---

## 6. Interfaces de monitoring

| Interface | URL | Utilité |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | Vérifier les fichiers stockés dans HDFS |
| YARN ResourceManager | http://localhost:8088 | Suivre les ressources Hadoop |
| Spark Master UI | http://localhost:8080 | Voir les workers Spark et les applications |
| Spark Worker 1 | http://localhost:8081 | Voir l’état du premier worker |
| Spark Worker 2 | http://localhost:8082 | Voir l’état du deuxième worker |
| Spark UI | http://localhost:4040 | Suivre les jobs Spark en cours |
| API Flask | http://localhost:5000/health | Vérifier que l’API fonctionne |
| Dashboard Streamlit | http://localhost:8501 | Visualiser les résultats |

---

## 7. Création des dossiers HDFS

Avant de lancer les traitements, il faut créer les dossiers du Lakehouse dans HDFS.

```bash
docker exec namenode hdfs dfs -mkdir -p /lakehouse/bronze
docker exec namenode hdfs dfs -mkdir -p /lakehouse/silver
docker exec namenode hdfs dfs -mkdir -p /lakehouse/gold
docker exec namenode hdfs dfs -chmod -R 777 /lakehouse
```

Vérification :

```bash
docker exec namenode hdfs dfs -ls /lakehouse
```

Résultat attendu :

```txt
/lakehouse/bronze
/lakehouse/silver
/lakehouse/gold
```

---

## 8. Couche Bronze — feeder.py

Le script `feeder.py` représente la première étape du pipeline.

Il lit les fichiers CSV sources, les convertit en format Parquet, ajoute les colonnes de partitionnement `year`, `month`, `day`, puis écrit les données dans HDFS dans la couche Bronze.

Commande :

```bash
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/pipeline/feeder.py \
  --input-validations file:///source/validations_gares.csv \
  --input-ponctualite file:///source/ponctualite_lignes.csv \
  --input-meteo file:///source/meteo_idf.csv \
  --output-path hdfs://namenode:9000/lakehouse/bronze \
  --log-file /opt/logs/feeder.txt
```

Vérifier l’écriture dans HDFS :

```bash
docker exec namenode hdfs dfs -ls /lakehouse/bronze
```

Exemple de résultat attendu :

```txt
/lakehouse/bronze/validations_gares
/lakehouse/bronze/ponctualite_lignes
/lakehouse/bronze/meteo_idf
```

---

## 9. Couche Silver — processor.py

Le script `processor.py` lit les données Bronze, applique les règles de nettoyage, réalise les jointures entre fréquentation, ponctualité et météo, puis génère une table enrichie dans la couche Silver.

Cette étape permet de produire un dataset propre et exploitable dans Hive.

Le script réalise notamment :

- des règles de validation des données ;
- des jointures entre les datasets ;
- des agrégations ;
- des window functions ;
- du cache et du persist pour optimiser Spark ;
- une écriture Parquet dans HDFS ;
- une table Hive dans la base `silver_db`.

Commande :

```bash
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/pipeline/processor.py \
  --raw-path hdfs://namenode:9000/lakehouse/bronze \
  --silver-path hdfs://namenode:9000/lakehouse/silver \
  --hive-db silver_db \
  --log-file /opt/logs/processor.txt
```

Vérifier la couche Silver dans HDFS :

```bash
docker exec namenode hdfs dfs -ls /lakehouse/silver
```

Vérifier la table Hive :

```bash
docker exec hive-server /opt/hive/bin/hive -e "SHOW TABLES IN silver_db;"
```

Compter les lignes :

```bash
docker exec hive-server /opt/hive/bin/hive -e "SELECT COUNT(*) FROM silver_db.transport_enrichi;"
```

Résultat obtenu dans notre projet :

```txt
COUNT(*) = 100239 lignes
```

Cela confirme que la table Hive `silver_db.transport_enrichi` est bien créée et contient les données enrichies.

---

## 10. Recréation manuelle de la table Hive après redémarrage

Après un `docker-compose down` puis `docker-compose up -d`, il peut être nécessaire de recréer manuellement la table Hive externe.

Créer la base Hive :

```powershell
docker exec hive-server /opt/hive/bin/hive -e "CREATE DATABASE IF NOT EXISTS silver_db;"
```

Créer la table externe :

```powershell
docker exec hive-server /opt/hive/bin/hive -e "CREATE EXTERNAL TABLE IF NOT EXISTS silver_db.transport_enrichi (code_gare STRING, nom_gare STRING, ligne STRING, service STRING, annee INT, mois INT, type_jour STRING, total_validations DOUBLE, pic_validations DOUBLE, avg_ponctualite DOUBLE, temperature_moyenne DOUBLE, pluie_mensuelle DOUBLE, nb_jours BIGINT, rang_gare_ligne INT, moy_mobile_ponctualite DOUBLE, cumul_validations_mois DOUBLE, pct_validations_service DOUBLE) PARTITIONED BY (year INT, month INT, day INT) STORED AS PARQUET LOCATION 'hdfs://namenode:9000/lakehouse/silver/transport_enrichi';"
```

Réparer les partitions :

```powershell
docker exec hive-server /opt/hive/bin/hive -e "MSCK REPAIR TABLE silver_db.transport_enrichi;"
```

Vérifier :

```powershell
docker exec hive-server /opt/hive/bin/hive -e "SELECT COUNT(*) FROM silver_db.transport_enrichi;"
```

---

## 11. Couche Gold — datamart.py

Le script `datamart.py` lit les données de la couche Silver et génère les tables finales utilisées par l’API et le dashboard.

Il produit trois datamarts :

| Datamart | Base | Description |
|---|---|---|
| `dm_frequentation_gare` | PostgreSQL | Fréquentation par gare, ligne et période |
| `dm_performance_reseau` | PostgreSQL | Performance globale du réseau |
| `dm_prediction_retard` | MySQL | Prédiction du risque de retard selon météo et ponctualité |

Télécharger les drivers JDBC :

```bash
docker exec spark-master bash -c "cd /opt/pipeline && \
  curl -O https://jdbc.postgresql.org/download/postgresql-42.2.18.jar && \
  curl -L -O https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.28/mysql-connector-java-8.0.28.jar"
```

Lancer le datamart :

```bash
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --jars /opt/pipeline/postgresql-42.2.18.jar,/opt/pipeline/mysql-connector-java-8.0.28.jar \
  /opt/pipeline/datamart.py \
  --silver-path hdfs://namenode:9000/lakehouse/silver \
  --hive-db silver_db \
  --pg-url jdbc:postgresql://hive-metastore-postgresql:5432/metastore \
  --pg-user hive \
  --pg-password hive \
  --mysql-url jdbc:mysql://mysql:3306/datamarts \
  --mysql-user admin \
  --mysql-password admin2024 \
  --log-file /opt/logs/datamart.txt
```

Vérifier les datamarts PostgreSQL :

```bash
docker exec hive-metastore-postgresql psql -U hive -d metastore -c "SELECT COUNT(*) FROM dm_frequentation_gare;"
```

```bash
docker exec hive-metastore-postgresql psql -U hive -d metastore -c "SELECT COUNT(*) FROM dm_performance_reseau;"
```

Vérifier le datamart MySQL :

```bash
docker exec mysql mysql -u admin -padmin2024 datamarts -e "SELECT COUNT(*) FROM dm_prediction_retard;"
```

---

## 12. API REST Flask

L’API permet d’exposer les datamarts sous forme de endpoints REST.

Elle utilise une authentification JWT. Il faut donc d’abord se connecter pour récupérer un token, puis utiliser ce token pour interroger les endpoints protégés.

### Vérifier que l’API fonctionne

```bash
curl http://localhost:5000/health
```

Résultat attendu :

```json
{
  "service": "IDF Transport API",
  "status": "ok"
}
```

### Se connecter

```bash
curl -X POST http://localhost:5000/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin2024"}'
```

Résultat attendu :

```json
{
  "access_token": "TOKEN_JWT",
  "token_type": "Bearer"
}
```

### Tester un endpoint protégé

```bash
curl "http://localhost:5000/api/v1/frequentation?page=1&per_page=5" \
  -H "Authorization: Bearer TOKEN_JWT"
```

---

## 13. Endpoints disponibles

| Méthode | Endpoint | Description |
|---|---|---|
| GET | `/health` | Vérifie que l’API est active |
| POST | `/auth/login` | Retourne un token JWT |
| GET | `/api/v1/frequentation` | Données de fréquentation des gares |
| GET | `/api/v1/performance-reseau` | Données de performance réseau |
| GET | `/api/v1/prediction-retard` | Données de prédiction de retard |
| GET | `/api/v1/stats/summary` | Résumé global des statistiques |

Exemples :

```txt
http://localhost:5000/api/v1/frequentation?page=1&per_page=10
http://localhost:5000/api/v1/performance-reseau?page=1&per_page=10
http://localhost:5000/api/v1/prediction-retard?page=1&per_page=10
http://localhost:5000/api/v1/stats/summary
```

---

## 14. Test de l’API avec Postman

### Étape 1 — Tester `/health`

Méthode : `GET`

URL :

```txt
http://localhost:5000/health
```

Si la réponse est `status: ok`, l’API fonctionne.

### Étape 2 — Se connecter

Méthode : `POST`

URL :

```txt
http://localhost:5000/auth/login
```

Body → raw → JSON :

```json
{
  "username": "admin",
  "password": "admin2024"
}
```

Copier la valeur du champ `access_token`.

### Étape 3 — Ajouter le token

Dans Postman :

- aller dans l’onglet `Authorization` ;
- choisir `Bearer Token` ;
- coller le token dans le champ `Token`.

### Étape 4 — Tester les endpoints

Méthode : `GET`

```txt
http://localhost:5000/api/v1/stats/summary
```

Puis :

```txt
http://localhost:5000/api/v1/frequentation?page=1&per_page=10
```

```txt
http://localhost:5000/api/v1/performance-reseau?page=1&per_page=10
```

```txt
http://localhost:5000/api/v1/prediction-retard?page=1&per_page=10
```

Si les données JSON s’affichent, cela confirme que l’API fonctionne et lit correctement les datamarts.

---

## 15. Dashboard Streamlit

Le dashboard permet de visualiser les données issues des datamarts.

Ouvrir dans le navigateur :

```txt
http://localhost:8501
```

Identifiants :

```txt
admin / admin2024
```

Le dashboard contient :

- des KPI globaux ;
- un graphique des gares les plus fréquentées ;
- une évolution mensuelle par ligne ;
- une heatmap météo / risque de perturbation ;
- un tableau détaillé des données.

---

## 16. Requêtes Hive pour valider les datasets

Le professeur demande de montrer une ou deux requêtes Hive pour valider que les datasets sont corrects.

### Voir les bases Hive

```bash
docker exec hive-server /opt/hive/bin/hive -e "SHOW DATABASES;"
```

### Voir les tables de la base Silver

```bash
docker exec hive-server /opt/hive/bin/hive -e "SHOW TABLES IN silver_db;"
```

### Vérifier le nombre de lignes

```bash
docker exec hive-server /opt/hive/bin/hive -e "SELECT COUNT(*) FROM silver_db.transport_enrichi;"
```

### Voir un échantillon de données

```bash
docker exec hive-server /opt/hive/bin/hive -e "SELECT code_gare, nom_gare, ligne, annee, mois, total_validations FROM silver_db.transport_enrichi LIMIT 10;"
```

Ces requêtes permettent de prouver que la table Hive existe, qu’elle contient bien des données, et que les colonnes principales sont exploitables.

---

## 17. Vérification HDFS demandée pour la présentation

Afficher les couches générées par le pipeline :

```bash
docker exec namenode hdfs dfs -ls /lakehouse
```

Afficher la couche Bronze :

```bash
docker exec namenode hdfs dfs -ls /lakehouse/bronze
```

Afficher la couche Silver :

```bash
docker exec namenode hdfs dfs -ls /lakehouse/silver
```

Afficher les fichiers de la table enrichie :

```bash
docker exec namenode hdfs dfs -ls /lakehouse/silver/transport_enrichi
```

Phrase à dire pendant la présentation :

> Ici, on vérifie les composants HDFS générés par le pipeline. La couche Bronze contient les données brutes transformées en Parquet. La couche Silver contient les données nettoyées et enrichies. Ensuite, le datamart lit cette couche Silver pour générer les tables finales utilisées par l’API et le dashboard.

---

## 18. Logs

Chaque script écrit un fichier de log dans le dossier `/opt/logs`.

Afficher les logs :

```bash
docker exec spark-master cat /opt/logs/feeder.txt
docker exec spark-master cat /opt/logs/processor.txt
docker exec spark-master cat /opt/logs/datamart.txt
```

Les logs permettent de vérifier :

- le démarrage des traitements ;
- le nombre de lignes traitées ;
- les éventuelles erreurs ;
- la fin correcte des jobs.

---

## 19. Arrêter le projet

Arrêter les conteneurs :

```bash
docker-compose down
```

Arrêter et supprimer les volumes :

```bash
docker-compose down -v
```

Attention : `docker-compose down -v` supprime les données stockées dans les volumes Docker.

---

## 20. Résumé pour la démonstration

Pendant la démonstration, il faut montrer :

1. `docker ps` pour prouver que tous les conteneurs sont actifs ;
2. Spark Master UI pour montrer les workers et les ressources ;
3. HDFS NameNode ou commandes HDFS pour montrer les couches Bronze/Silver ;
4. Hive avec `SHOW TABLES` et `SELECT COUNT(*)` ;
5. Spark UI pendant l’exécution des scripts ;
6. les datamarts PostgreSQL et MySQL ;
7. l’API Flask avec `/health`, `/auth/login` et les endpoints protégés ;
8. le dashboard Streamlit.

Conclusion :

> Ce projet met en place une chaîne Big Data complète : ingestion des données, stockage HDFS, traitement Spark, table Hive, génération de datamarts, exposition via API sécurisée, puis visualisation dans Streamlit.

---

*Document établi pour la démonstration du projet Big Data — EFREI Paris.*
