# BelReg Bronze — pipeline d'ingestion

Pipeline d'ingestion **raw → bronze** pour le registre des entreprises belges (~2M numéros BCE).

Couche bronze locale (Parquet) ou HDFS, catalogue MongoDB, suivi d'état pour éviter les re-téléchargements, orchestration Airflow.

## Vue d'ensemble

```
  KBO Open Data (CSV)          Bronze Parquet              MongoDB
  ───────────────────►  data/bronze/kbo/...  ◄────  enterprises (~2M)
                                    │                      │
                                    └──── ingestion_state ─┘
                                              │
                                    Airflow (delta detection)
                                              │
                              NBB · eJustice · Statuts notaire
```

### Rôle de la State DB

Chaque artefact ingéré possède une clé unique dans `ingestion_state`. Si `status = done`, le pipeline **ne retraite pas** l'artefact.

| Champ | Exemple | Description |
|---|---|---|
| `source` | `kbo`, `nbb`, `ejustice` | Source de données |
| `bce_number` | `0878065378` | Entreprise cible (`null` pour snapshots KBO globaux) |
| `artifact_id` | `activity`, `2024-000123` | Table KBO ou identifiant de dépôt |
| `year` | `2024` | Exercice fiscal (NBB) |
| `status` | `pending` / `done` / `error` | État de traitement |
| `hdfs_path` | `/data/bronze/kbo/activity/...` | Chemin cible sur le cluster |
| `snapshot_id` | `404` | Numéro d'extrait KBO |

## Démarrage rapide

### Installation

```bash
cd ingestion_bronze
pip install -r requirements.txt
```

### MongoDB

```bash
docker run -d -p 27017:27017 --name mongo-belreg mongo:7
```

### Vérifications

```bash
python scripts/test_pipeline.py
python scripts/run_notebook_demo.py
```

### Exécution locale (sans Airflow)

```bash
# Démo — 5 000 entreprises + tables KBO principales
python scripts/run_bronze_ingestion.py --step all --demo 5000

# Ingestion complète (~2M entreprises, long)
python scripts/run_bronze_ingestion.py --step all

# Tables ciblées
python scripts/run_bronze_ingestion.py --step kbo --tables enterprise code
```

### Airflow

```bash
docker compose -f docker-compose.airflow.yml up -d
# ou sous Windows : powershell -File scripts/start_airflow.ps1
```

Interface : **http://localhost:8081** — identifiants `admin` / `admin`

DAG à déclencher : `belreg_bronze_kbo`

Arrêt :

```bash
docker compose -f docker-compose.airflow.yml down
```

Test CLI :

```bash
export AIRFLOW_HOME=./airflow_home
airflow dags test belreg_bronze_kbo 2026-06-29
```

## Structure du projet

```
ingestion_bronze/
├── config/config.yaml       # chemins KBO, MongoDB, bronze
├── dags/                    # DAG Airflow
├── scripts/                 # exécution locale et tests
├── src/
│   ├── kbo_ingestion.py     # CSV KBO → Parquet bronze
│   ├── nbb_ingestion.py     # téléchargements NBB (squelette)
│   ├── runtime.py           # MongoDB ou fallback fichier JSON
│   └── db/                    # State DB + catalogue entreprises
└── data/bronze/             # sortie locale (données générées)
```

## Configuration

Fichier `config/config.yaml` :

| Clé | Rôle |
|---|---|
| `kbo.source_dir` | Dossier `KboOpenData_*_Full` |
| `mongodb.uri` | Connexion MongoDB |
| `bronze.base_path` | Répertoire bronze local |
| `ingestion.demo_limit_enterprises` | `0` = toutes les entreprises |

Variables d'environnement (prioritaires sur le YAML) :

| Variable | Effet |
|---|---|
| `BRONZE_CONFIG_PATH` | Chemin vers un autre fichier de config |
| `BRONZE_MONGODB_URI` | URI MongoDB |
| `BRONZE_KBO_SOURCE_DIR` | Dossier source KBO |
| `BRONZE_DEMO_LIMIT_ENTERPRISES` | Limite entreprises en mode démo |
| `BRONZE_KBO_TABLES` | Tables KBO séparées par des virgules |

## Feuille de route

- [x] Ingestion KBO → bronze Parquet + catalogue MongoDB
- [ ] DAG NBB : PDF/CSV depuis l'API CBSO avec delta detection
- [ ] DAG eJustice + Statuts notaire
- [ ] Couches Silver et Gold
