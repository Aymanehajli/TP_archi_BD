# BelReg — pipelines d'ingestion (Bronze + Silver)

Pipelines d'ingestion pour le registre des entreprises belges (~2M numéros BCE).

| Couche | Rôle |
|---|---|
| **Bronze** | CSV KBO → Parquet local/HDFS + catalogue MongoDB |
| **Silver** | Jointures KBO, nettoyage, labels FR, ciblage hôtellerie |
| **NBB** | Scraping des dépôts financiers CBSO (2021+) pour le secteur hôtelier |

Branche : **`ingestion_silver`**

## Vue d'ensemble

```
  KBO Open Data (CSV)          Bronze Parquet              MongoDB
  ───────────────────►  data/bronze/kbo/...  ◄────  enterprises (~2M)
                                    │                      │
                                    └──── ingestion_state ─┘
                                              │
                         enterprise_finale (jointures KBO)
                                              │
                         enterprise_silver (nettoyage + labels)
                                              │
                         filtre hôtellerie → StateDB pending
                                              │
                         scraping NBB CBSO → bronze/nbb/csvs/
```

### Collections MongoDB

| Collection | Contenu |
|---|---|
| `enterprises` | Catalogue BCE (bronze) |
| `enterprise_finale` | Documents enrichis (enterprise + denomination + address + activity + contact) |
| `enterprise_silver` | Documents nettoyés avec labels FR |
| `ingestion_state` | Suivi des artefacts (delta detection, scraping NBB) |

### State DB — statuts

| Statut | Signification |
|---|---|
| `pending` | À traiter |
| `in_progress` | Scraping NBB en cours |
| `done` | Traité |
| `error` | Échec (reprise possible) |

## Démarrage rapide

### Installation

```bash
cd ingestion
pip install -r requirements.txt
```

### MongoDB (requis pour Silver)

```bash
docker run -d -p 27017:27017 --name mongo-belreg mongo:7
```

### Vérifications

```bash
# Bronze
python scripts/test_pipeline.py
python scripts/run_notebook_demo.py

# Silver
python scripts/test_silver_pipeline.py
python scripts/run_notebook_silver.py
```

## Pipeline Bronze (raw → bronze)

```bash
# Démo — 5 000 entreprises + tables KBO principales
python scripts/run_bronze_ingestion.py --step all --demo 5000

# Ingestion complète (~2M entreprises, long)
python scripts/run_bronze_ingestion.py --step all

# Tables ciblées
python scripts/run_bronze_ingestion.py --step kbo --tables enterprise code
```

Notebook : `belreg_bronze_pipeline.ipynb`

## Pipeline Silver (bronze → silver + hôtellerie + NBB)

```bash
# Pipeline complet (démo 5 000 entreprises)
python scripts/run_silver_pipeline.py --step all --demo 5000

# Étapes individuelles
python scripts/run_silver_pipeline.py --step finale --demo 1000
python scripts/run_silver_pipeline.py --step silver
python scripts/run_silver_pipeline.py --step hotellerie
python scripts/run_silver_pipeline.py --step nbb --limit 20
python scripts/run_silver_pipeline.py --step status
```

Notebook : `belreg_silver_hotellerie.ipynb`

Régénérer le notebook :

```bash
python build_silver_notebook.py
```

### Étapes Silver

| Étape | Script `--step` | Description |
|---|---|---|
| 1 | `finale` | Jointures KBO bronze → `enterprise_finale` |
| 2 | `silver` | Normalisation dates, dédup activités, labels FR → `enterprise_silver` |
| 3 | `hotellerie` | Filtre NACE hôtellerie → StateDB `pending` |
| 4 | `nbb` | Scraping API CBSO (dépôts ≥ 2021) → `data/bronze/nbb/csvs/` |

> L'API `consult.cbso.nbb.be` peut retourner **403** en local. Exécuter le scraping depuis le cluster Jupyter si nécessaire. La StateDB permet de reprendre sans tout relancer.

### Filtre hôtellerie

9 codes NACE : `55100`, `55201`, `55202`, `55203`, `55204`, `55209`, `55300`, `55400`, `55900`

Critères : `Status=AC`, `TypeOfEnterprise=2`, `Classification=MAIN`, formes juridiques publiques exclues (voir `config/config.yaml`).

## Airflow (Bronze)

```bash
docker compose -f docker-compose.airflow.yml up -d
```

Interface : **http://localhost:8081** — `admin` / `admin`

DAG : `belreg_bronze_kbo`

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
ingestion/
├── config/config.yaml              # KBO, MongoDB, bronze, silver, hotellerie
├── dags/                           # DAG Airflow bronze
├── scripts/
│   ├── run_bronze_ingestion.py     # CLI bronze
│   ├── run_silver_pipeline.py      # CLI silver + NBB
│   ├── run_notebook_demo.py        # Démo notebook bronze
│   ├── run_notebook_silver.py      # Démo notebook silver
│   ├── test_pipeline.py            # Tests bronze
│   └── test_silver_pipeline.py     # Tests silver
├── src/
│   ├── kbo_ingestion.py            # CSV KBO → Parquet bronze
│   ├── bronze_reader.py            # Lecture Parquet bronze
│   ├── enterprise_finale.py        # Jointures → enterprise_finale
│   ├── silver_transform.py         # Nettoyage → enterprise_silver
│   ├── code_labels.py              # Labels FR depuis code.csv
│   ├── hotellerie.py               # Filtre hôtellerie → StateDB
│   ├── nbb_ingestion.py            # Scraping NBB CBSO
│   ├── runtime.py                  # Connexions MongoDB
│   └── db/                         # State DB + repositories
├── belreg_bronze_pipeline.ipynb
├── belreg_silver_hotellerie.ipynb
├── build_notebook.py
├── build_silver_notebook.py
└── data/bronze/                    # sortie locale (générée)
```

## Configuration

Fichier `config/config.yaml` :

| Clé | Rôle |
|---|---|
| `kbo.source_dir` | Dossier `KboOpenData_*_Full` |
| `mongodb.uri` | Connexion MongoDB |
| `mongodb.finale_collection` | Collection `enterprise_finale` |
| `mongodb.silver_collection` | Collection `enterprise_silver` |
| `bronze.base_path` | Répertoire bronze local |
| `silver.batch_size` | Taille des lots MongoDB |
| `hotellerie.nace_codes` | Codes NACE secteur hôtelier |
| `nbb.min_year` | Année minimale des dépôts NBB |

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
- [x] Couche Silver : `enterprise_finale` + `enterprise_silver`
- [x] Filtre hôtellerie + scraping NBB CBSO (2021+)
- [ ] DAG NBB Airflow avec delta detection
- [ ] DAG eJustice + Statuts notaire
- [ ] Couche Gold (indicateurs)
