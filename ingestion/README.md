# BelReg — pipelines d'ingestion (Bronze + Silver + Gold) + API + Frontend

Pipelines d'ingestion pour le registre des entreprises belges (~2M numéros BCE), avec couche Gold (ratios financiers), API FastAPI et frontend React.

| Couche | Rôle |
|---|---|
| **Bronze** | CSV KBO → Parquet local/HDFS + catalogue MongoDB |
| **Silver** | Jointures KBO, nettoyage, labels FR, ciblage hôtellerie |
| **NBB** | Scraping des dépôts financiers CBSO (2021+) pour le secteur hôtelier |
| **Gold** | Parsing PCMN, ratios financiers → `hotel_gold` |
| **API** | FastAPI — recherche, fiches entreprise, SSE statuts, dirigeants |
| **Frontend** | React + Vite + Redux — Sankey, tableaux de ratios |

Branche : **`ingestion_gold`**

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
                         scraping NBB CBSO → {bce}/hbb/*.csv
                                              │
                         Spark / driver Gold → hotel_gold
                                              │
                         API FastAPI ◄────────┴────────► Frontend React
```

### Collections MongoDB

| Collection | Contenu |
|---|---|
| `enterprises` | Catalogue BCE (bronze) |
| `enterprise_finale` | Documents enrichis (enterprise + denomination + address + activity + contact) |
| `enterprise_silver` | Documents nettoyés avec labels FR |
| `ingestion_state` | Suivi des artefacts (delta detection, scraping NBB, `filings_done`) |
| `hotel_gold` | Ratios financiers par entreprise (tous exercices dans un document) |
| `enterprise_statuts` | Cache statuts notaire |
| `enterprise_dirigeants` | Cache dirigeants kbopub |

### State DB — statuts

| Statut | Signification |
|---|---|
| `pending` | À traiter |
| `in_progress` | Scraping NBB en cours |
| `done` | Traité |
| `error` | Échec (reprise possible) |

## Démarrage rapide (Docker — recommandé)

À la racine du projet (`TP_archi_BD/`) :

```bash
docker compose up -d --build
```

| Service | URL |
|---|---|
| Frontend | http://localhost:5173 |
| API | http://localhost:8000/api/health |
| MongoDB | `localhost:27017` |

Peupler MongoDB (depuis la machine hôte, KBO requis) :

```bash
cd ingestion
pip install -r requirements.txt
pip install -r ../api/requirements.txt

python scripts/run_bronze_ingestion.py --step all --demo 5000
python scripts/run_silver_pipeline.py --step finale --demo 5000
python scripts/run_silver_pipeline.py --step silver
python scripts/seed_demo_gold.py

python scripts/verify_day.py --day all --api-base http://localhost:8000
```

## Vérification jour par jour

```bash
cd ingestion
python scripts/verify_day.py --day 1    # Bronze
python scripts/verify_day.py --day 2    # Silver + hôtellerie
python scripts/verify_day.py --day 3    # Gold + API + Frontend
python scripts/verify_day.py --day all  # Enchaîne 1 → 2 → 3
```

Affiche `OK JOUR N` si les critères sont remplis.

## Installation locale (sans Docker)

```bash
cd ingestion
pip install -r requirements.txt
pip install -r requirements-spark.txt   # optionnel — job Spark

# MongoDB
docker run -d -p 27017:27017 --name mongo-belreg mongo:7

# API (terminal 1)
cd .. && PYTHONPATH=ingestion:. pip install -r api/requirements.txt
PYTHONPATH=ingestion:. uvicorn api.main:app --reload --port 8000

# Frontend (terminal 2)
cd frontend && npm install && npm run dev
```

### Tests unitaires

```bash
python scripts/test_pipeline.py
python scripts/test_silver_pipeline.py
python scripts/test_gold_pipeline.py
```

## Pipeline Bronze (raw → bronze)

```bash
# Démo — 5 000 entreprises + tables KBO principales
python scripts/run_bronze_ingestion.py --step all --demo 5000

# Ingestion complète (~2M entreprises, long)
python scripts/run_bronze_ingestion.py --step all

# Reprise table en erreur
python scripts/reset_kbo_state.py address --delete-parquet
python scripts/run_bronze_ingestion.py --step kbo --tables address
```

Notebook : `belreg_bronze_pipeline.ipynb`

> Les CSV KBO tronqués (ex. `address.csv`) sont gérés : lignes incomplètes ignorées via `csv.reader`.

## Pipeline Silver (bronze → silver + hôtellerie + NBB)

```bash
python scripts/run_silver_pipeline.py --step finale --demo 5000
python scripts/run_silver_pipeline.py --step silver
python scripts/run_silver_pipeline.py --step hotellerie --demo 5000
python scripts/run_silver_pipeline.py --step nbb --limit 20
python scripts/run_silver_pipeline.py --step status
```

Notebook : `belreg_silver_hotellerie.ipynb`

### Étapes Silver

| Étape | Script `--step` | Description |
|---|---|---|
| 1 | `finale` | Jointures KBO bronze → `enterprise_finale` |
| 2 | `silver` | Normalisation dates, dédup activités, labels FR → `enterprise_silver` |
| 3 | `hotellerie` | Filtre NACE hôtellerie → StateDB `pending` |
| 4 | `nbb` | Scraping API CBSO (dépôts ≥ 2021) → `{bce}/hbb/` |

> L'API `consult.cbso.nbb.be` peut retourner **403** en local. Exécuter le scraping depuis le cluster Jupyter. La StateDB permet de reprendre sans tout relancer.

### Filtre hôtellerie

9 codes NACE : `55100`, `55201`, `55202`, `55203`, `55204`, `55209`, `55300`, `55400`, `55900`

Nécessite `activity.csv` dans le dump KBO.

## Pipeline Gold (NBB → ratios → hotel_gold)

```bash
# Migration CSV legacy vers layout {bce}/hbb/
python scripts/migrate_nbb_to_hbb.py

# Calcul ratios (mode driver local)
python scripts/run_gold_pipeline.py --incremental
python scripts/run_gold_pipeline.py --bce 0878065378

# Mode Spark cluster
python scripts/run_gold_pipeline.py --incremental --spark

# Données démo (sans NBB)
python scripts/seed_demo_gold.py
```

### Ratios calculés par exercice

| Ratio | Formule |
|---|---|
| Marge brute | CA − Achats + Variation stocks |
| Marge nette (%) | Résultat net / CA × 100 |
| ROE (%) | Résultat net / Fonds propres × 100 |
| Ratio de liquidité | Trésorerie / Dettes financières |
| Taux endettement (%) | Dettes financières / Fonds propres × 100 |

### Schema `hotel_gold`

Un document par entreprise, tous les exercices dans `years[]` :

```json
{
  "enterprise_number": "0878065378",
  "years": [{ "year": 2024, "ca": ..., "ratios": { ... } }],
  "schema_type": "full",
  "last_updated": "..."
}
```

## API FastAPI

| Route | Description |
|---|---|
| `GET /api/health` | Santé |
| `GET /api/search?q=` | Recherche par nom ou BCE |
| `GET /api/enterprises/{bce}` | Fiche Silver + Gold |
| `GET /api/enterprises/{bce}/statuts` | SSE — statuts notaire (cache ou scrape) |
| `GET /api/enterprises/{bce}/dirigeants` | Dirigeants kbopub (cache ou scrape) |

Scrapers : `api/scrapers/notaire.py` (Tor), `api/scrapers/kbopub.py`.

## Frontend React

- **Recherche** (`/`) — debounce 300 ms
- **Fiche entreprise** (`/enterprise/:bce`) — infos Silver, Sankey, ratios, statuts SSE, dirigeants

```bash
cd frontend
npm install
npm run dev        # http://localhost:5173
npm run build      # production
```

## Airflow

### Bronze

```bash
docker compose -f docker-compose.airflow.yml up -d
```

Interface : **http://localhost:8081** — `admin` / `admin`  
DAG : `belreg_bronze_kbo`

### Gold (recalcul annuel)

DAG : `belreg_gold_annual` — schedule `@yearly`

1. Lister entreprises `status=done`
2. Détecter nouveaux dépôts NBB
3. Télécharger dépôts manquants
4. Job Spark Gold
5. Marquer `gold_processed`

## Structure du projet

```
TP_archi_BD/
├── docker-compose.yml              # mongo + tor + api + frontend
├── api/                            # FastAPI backend
│   ├── main.py
│   ├── routers/
│   └── scrapers/
├── frontend/                       # React + Vite + Redux
└── ingestion/
    ├── config/config.yaml
    ├── dags/
    │   ├── belreg_bronze_kbo_dag.py
    │   └── belreg_gold_annual_dag.py
    ├── spark/gold_ratios_job.py
    ├── scripts/
    │   ├── run_bronze_ingestion.py
    │   ├── run_silver_pipeline.py
    │   ├── run_gold_pipeline.py
    │   ├── verify_day.py           # Gates J1/J2/J3
    │   ├── migrate_nbb_to_hbb.py
    │   ├── seed_demo_gold.py
    │   └── reset_kbo_state.py
    └── src/
        ├── pcmn_parser.py          # Parsing CSV PCMN NBB
        ├── gold_ratios.py          # Calcul ratios
        ├── hdfs_utils.py           # Upload {bce}/hbb/
        ├── kbo_ingestion.py
        ├── nbb_ingestion.py
        └── db/mongodb.py           # GoldRepository, StateDB
```

## Configuration

Fichier `config/config.yaml` :

| Clé | Rôle |
|---|---|
| `kbo.source_dir` | Dossier `KboOpenData_*_Full` |
| `mongodb.uri` | Connexion MongoDB |
| `gold.collection` | Collection `hotel_gold` |
| `hdfs.base_path` | Chemin HDFS (`/data`) |
| `hdfs.use_local_fallback` | Miroir local si pas de cluster |
| `tor.proxies` | Proxies SOCKS5 pour notaire.be |
| `api.cors_origins` | Origines CORS frontend |

Variables d'environnement :

| Variable | Effet |
|---|---|
| `BRONZE_MONGODB_URI` | URI MongoDB |
| `BRONZE_KBO_SOURCE_DIR` | Dossier source KBO |
| `BRONZE_HDFS_NAMENODE` | Namenode HDFS |
| `TOR_PROXIES` | Proxies Tor (séparés par virgule) |
| `VITE_API_TARGET` | Proxy API frontend (Docker) |

## Feuille de route

- [x] Ingestion KBO → bronze Parquet + catalogue MongoDB
- [x] Couche Silver : `enterprise_finale` + `enterprise_silver`
- [x] Filtre hôtellerie + scraping NBB CBSO (2021+)
- [x] Couche Gold (`hotel_gold`, ratios PCMN, job Spark)
- [x] API FastAPI (recherche, fiche, SSE statuts, dirigeants)
- [x] Frontend React (Sankey, ratios, SSE)
- [x] Docker Compose (mongo, tor, api, frontend)
- [x] DAG Gold annuel (`belreg_gold_annual`)
- [x] Script de vérification jour par jour (`verify_day.py`)
- [ ] DAG NBB Airflow avec delta detection complet
- [ ] Dump KBO complet (`activity.csv`, `contact.csv`)
