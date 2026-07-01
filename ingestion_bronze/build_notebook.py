"""Génère le notebook belreg_bronze_pipeline.ipynb à la racine du projet."""
import json
import uuid
from pathlib import Path


def md(t):
    return {"cell_type": "markdown", "id": uuid.uuid4().hex[:8], "metadata": {}, "source": t.splitlines(keepends=True)}


def code(t):
    return {
        "cell_type": "code",
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": t.splitlines(keepends=True),
        "outputs": [],
        "execution_count": None,
    }


cells = [
    md("""# BelReg Bronze — pipeline d'ingestion

Ingestion **raw → bronze** pour le registre des entreprises belges (~2M numéros BCE).

| Composant | Rôle |
|---|---|
| **MongoDB** `enterprises` | Catalogue de tous les numéros BCE |
| **State DB** `ingestion_state` | Suivi des artefacts, delta detection |
| **Bronze** (local / HDFS) | Parquet KBO, futurs PDF/CSV NBB |
| **Airflow** | DAG `belreg_bronze_kbo` |

Code : `ingestion_bronze/`
"""),
    md("## 1. Architecture"),
    code("""print(\"\"\"
KBO CSV (full)  -->  Bronze Parquet     MongoDB enterprises (~2M)
       |                    |                    |
       +-------- State DB (ingestion_state) ----+
                              |
                    Airflow DAG (delta)
                              |
              NBB / eJustice / Statuts (a venir)
\"\"\")"""),
    md("## 2. Configuration"),
    code("""import sys
from pathlib import Path

ROOT = Path("ingestion_bronze").resolve()
sys.path.insert(0, str(ROOT))

from src.config import load_config
cfg = load_config(ROOT / "config" / "config.yaml")
print("KBO source :", cfg["kbo"]["source_dir"])
print("Bronze     :", cfg["bronze"]["base_path"])
print("MongoDB    :", cfg["mongodb"]["uri"])
print("Tables KBO :", cfg["kbo"]["tables"])"""),
    md("""## 3. State DB — delta detection

Chaque artefact a une clé unique. Si `status=done`, le pipeline ignore l'artefact.
"""),
    code("""from src.db.mongodb import IngestionState, ArtifactStatus

examples = [
    IngestionState("kbo", None, "full_snapshot", "enterprise", snapshot_id="404", status=ArtifactStatus.DONE),
    IngestionState("nbb", "878065378", "pdf", "2024-00001234", year=2024, status=ArtifactStatus.PENDING),
    IngestionState("nbb", "878065378", "csv_nbb", "2024-00001234", year=2024, status=ArtifactStatus.DONE,
                   hdfs_path="/data/bronze/nbb/csvs/878065378/2024.csv"),
]
for s in examples:
    print(s.state_key, "->", s.status.value, "|", s.hdfs_path or s.local_path or "(pending)")"""),
    md("""## 4. Ingestion KBO → Bronze

> Prérequis MongoDB : `docker run -d -p 27017:27017 --name mongo-belreg mongo:7`

Mode `--demo 5000` pour un test rapide. Retirer la limite pour l'ingestion complète.
"""),
    code("""# Execution pipeline (demo 5000 entreprises)
# Decommenter pour lancer :

# !cd ingestion_bronze && python scripts/run_bronze_ingestion.py --step all --demo 5000

bronze = Path(cfg["bronze"]["base_path"])
if bronze.exists():
    for p in sorted(bronze.rglob("*.parquet"))[:5]:
        print(p.relative_to(bronze.parent), "-", p.stat().st_size // 1024, "KB")
else:
    print("Bronze pas encore cree — lancer le script ci-dessus")"""),
    md("## 5. DAG Airflow"),
    code("""dag_path = ROOT / "dags" / "belreg_bronze_kbo_dag.py"
print(dag_path.read_text(encoding="utf-8")[:1200], "...")"""),
    md("""## 6. Prochaines étapes

1. DAG NBB : catalogue MongoDB → API CBSO → PDF/CSV bronze
2. DAG eJustice + Statuts notaire
3. Couches Silver (nettoyage, jointures) et Gold (indicateurs)
"""),
]

nb = {
    "nbformat": 4,
    "nbformat_minor": 5,
    "metadata": {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python"},
    },
    "cells": cells,
}

out = Path(__file__).resolve().parents[1] / "belreg_bronze_pipeline.ipynb"
out.write_text(json.dumps(nb, ensure_ascii=False, indent=1), encoding="utf-8")
print(f"Notebook genere : {out}")
