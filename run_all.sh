#!/usr/bin/env bash
# ==============================================================================
# Pipeline complet automatisé : Wikipedia PageRank & PPR (Dataproc -> Images)
# Usage :
#   chmod +x run_all.sh
#   ./run_all.sh          # Par défaut : instantané 2018 (2, 4, 6 nœuds)
#   ./run_all.sh 2018     # Instantané 2018 (2, 4, 6 nœuds)
#   ./run_all.sh 2008     # Bonus 2008 (4 nœuds)
# ==============================================================================
set -euo pipefail

# --- Sélection de l'instantané (2018 par défaut) ------------------------------
YEAR="${1:-2018}"

PROJECT_ID="pagerank-flo-2026"
BUCKET="gs://pagerank-flo-2026"
REGION="europe-west1"

MACHINE_TYPE="e2-standard-4"
VCPUS_PER_NODE=4
DISK_SIZE="100GB"
MAX_IDLE="15m"
ITERS=20
SEED_ID=67453
SPARK_PROPS="spark.executor.memory=8g,spark.executor.memoryOverhead=2g"

case "${YEAR}" in
  2018)
    RAW_LOCAL="data/enwiki.wikilink_graph.2018-03-01.csv.gz"
    RAW_URL=""
    RAW_GCS="${BUCKET}/raw/enwiki.wikilink_graph.2018-03-01.csv.gz"
    PARQUET_GCS="${BUCKET}/parquet_2018_full"
    PARTITIONS=96
    NODES_LIST=(2 4 6)
    BENCHMARKS_FILE="benchmarks.json"
    OUT_IMAGES="images"
    ;;
  2008)
    RAW_LOCAL="data/enwiki.wikilink_graph.2008-03-01.csv.gz"
    RAW_URL="https://zenodo.org/records/2539424/files/enwiki.wikilink_graph.2008-03-01.csv.gz?download=1"
    RAW_GCS="${BUCKET}/raw/enwiki.wikilink_graph.2008-03-01.csv.gz"
    PARQUET_GCS="${BUCKET}/parquet_2008_full"
    PARTITIONS=64
    NODES_LIST=(4)
    BENCHMARKS_FILE="benchmarks_2008.json"
    OUT_IMAGES="images_2008"
    ;;
  *)
    echo "[ERREUR] Année non supportée : '${YEAR}'. Utilisez : ./run_all.sh [2018|2008]"
    exit 1
    ;;
esac

# Dossiers locaux (relatifs à la racine du projet)
LOG_DIR="logs"
EXPORT_DIR="export_pagerank"

# Détection automatique de l'interpréteur Python (venv prioritaire)
if [[ -x "./venv/bin/python" ]]; then
  PYTHON_BIN="./venv/bin/python"
else
  PYTHON_BIN="python3"
fi

# --- Gestion propre du nettoyage en cas d'interruption (Ctrl+C / erreur) ------
ACTIVE_CLUSTER=""
cleanup() {
  if [[ -n "${ACTIVE_CLUSTER}" ]]; then
    echo ""
    echo "[CLEANUP] Suppression du cluster actif '${ACTIVE_CLUSTER}' pour éviter toute facturation..."
    gcloud dataproc clusters delete "${ACTIVE_CLUSTER}" --region="${REGION}" --quiet || true
    ACTIVE_CLUSTER=""
  fi
}
trap cleanup EXIT INT TERM

mkdir -p "${LOG_DIR}" "${EXPORT_DIR}" "${OUT_IMAGES}"

echo "=============================================================================="
echo " PIPELINE WIKIPEDIA ${YEAR} — Nœuds : ${NODES_LIST[*]} | Partitions : ${PARTITIONS}"
echo "=============================================================================="

echo ""
echo "=============================================================================="
echo " 1/5 - Configuration GCP & upload des scripts vers ${BUCKET}/scripts/"
echo "=============================================================================="
gcloud config set project "${PROJECT_ID}" >/dev/null

for script in src/etl.py src/pagerank.py; do
  if [[ -f "${script}" ]]; then
    gcloud storage cp "${script}" "${BUCKET}/scripts/"
  else
    echo "[INFO] Fichier local '${script}' introuvable, utilisation de la version déjà présente sur GCS."
  fi
done

echo ""
echo "=============================================================================="
echo " 2/5 - Vérification des données brutes (${YEAR}) & Parquet (ETL)"
echo "=============================================================================="
NEED_ETL=false
if gcloud storage ls "${PARQUET_GCS}/edges/_SUCCESS" >/dev/null 2>&1; then
  echo "[OK] Données Parquet déjà présentes dans ${PARQUET_GCS} (ETL ignoré)."
else
  NEED_ETL=true
  if gcloud storage ls "${RAW_GCS}" >/dev/null 2>&1; then
    echo "[OK] Archive brute déjà présente dans ${RAW_GCS}."
  elif [[ -f "${RAW_LOCAL}" ]]; then
    echo "[UP] Envoi de ${RAW_LOCAL} vers ${RAW_GCS}..."
    gcloud storage cp "${RAW_LOCAL}" "${RAW_GCS}"
  elif [[ -n "${RAW_URL}" ]]; then
    echo "[DL] Fichier local absent (${RAW_LOCAL}), téléchargement vers ${RAW_GCS}..."
    curl -fL "${RAW_URL}" | gcloud storage cp - "${RAW_GCS}"
  else
    echo "[ERREUR] Fichier local introuvable : ${RAW_LOCAL}"
    exit 1
  fi
fi

echo ""
echo "=============================================================================="
echo " 3/5 - Exécution des benchmarks ${YEAR} sur ${NODES_LIST[*]} nœuds (${MACHINE_TYPE})"
echo "=============================================================================="
echo "[]" > "${BENCHMARKS_FILE}"

for N in "${NODES_LIST[@]}"; do
  CLUSTER_NAME="cluster-${YEAR}-${N}nodes"
  OUT_GCS="${BUCKET}/results_${YEAR}_${N}nodes"
  LOG_FILE="${LOG_DIR}/run_${YEAR}_${N}nodes.log"

  echo ""
  echo ">>> [${YEAR} | ${N} nœuds] Création du cluster ${CLUSTER_NAME}..."
  ACTIVE_CLUSTER="${CLUSTER_NAME}"
  gcloud dataproc clusters create "${CLUSTER_NAME}" \
    --region="${REGION}" \
    --master-machine-type="${MACHINE_TYPE}" \
    --worker-machine-type="${MACHINE_TYPE}" \
    --master-boot-disk-size="${DISK_SIZE}" \
    --worker-boot-disk-size="${DISK_SIZE}" \
    --num-workers="${N}" \
    --max-idle="${MAX_IDLE}"

  # Exécuter l'ETL une seule fois sur le premier cluster si nécessaire
  if [[ "${NEED_ETL}" == "true" ]]; then
    echo ">>> [${YEAR} | ${N} nœuds] Lancement de l'ETL vers ${PARQUET_GCS}..."
    gcloud dataproc jobs submit pyspark "${BUCKET}/scripts/etl.py" \
      --cluster="${CLUSTER_NAME}" \
      --region="${REGION}" \
      --properties="${SPARK_PROPS}" \
      -- \
      --input "${RAW_GCS}" \
      --output "${PARQUET_GCS}" \
      --partitions "${PARTITIONS}" 2>&1 | tee "${LOG_DIR}/etl_${YEAR}.log"
    NEED_ETL=false
  fi

  echo ">>> [${YEAR} | ${N} nœuds] Lancement de pagerank.py (PR + PPR, ${ITERS} itérations)..."
  gcloud dataproc jobs submit pyspark "${BUCKET}/scripts/pagerank.py" \
    --cluster="${CLUSTER_NAME}" \
    --region="${REGION}" \
    --properties="${SPARK_PROPS}" \
    -- \
    --data "${PARQUET_GCS}" \
    --partitions "${PARTITIONS}" \
    --iters "${ITERS}" \
    --seed-id "${SEED_ID}" \
    --output "${OUT_GCS}" 2>&1 | tee "${LOG_FILE}"

  echo ">>> [${YEAR} | ${N} nœuds] Suppression immédiate de ${CLUSTER_NAME} (libération du quota vCPU)..."
  gcloud dataproc clusters delete "${CLUSTER_NAME}" --region="${REGION}" --quiet
  ACTIVE_CLUSTER=""

  echo ">>> [${YEAR} | ${N} nœuds] Extraction automatique des métriques vers ${BENCHMARKS_FILE}..."
  "${PYTHON_BIN}" - "${LOG_FILE}" "${BENCHMARKS_FILE}" "${N}" "${VCPUS_PER_NODE}" <<'PYEOF'
import json
import re
import sys

log_path, bench_path, nodes, vcpus = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
with open(log_path, "r", encoding="utf-8", errors="replace") as f:
    text = f.read()

def extract(pattern, label):
    m = re.search(pattern, text)
    if not m:
        raise ValueError(f"Métrique introuvable dans {log_path} : {label}")
    return float(m.group(1))

entry = {
    "nodes": nodes,
    "vcpus_per_node": vcpus,
    "prep_time": extract(r"Préparation graphe\s*:\s*([\d.]+)\s*s", "prep_time"),
    "pr_init": extract(r"PR\s*-\s*Init\s*:\s*([\d.]+)\s*s", "pr_init"),
    "pr_iter_total": extract(r"PR\s*-\s*\d+\s*itérations\s*:\s*([\d.]+)\s*s", "pr_iter_total"),
    "pr_iter_avg": extract(r"PR\s*-\s*\d+\s*itérations\s*:.*?\(moy:\s*([\d.]+)\s*s/iter\)", "pr_iter_avg"),
    "ppr_init": extract(r"PPR\s*-\s*Init\s*:\s*([\d.]+)\s*s", "ppr_init"),
    "ppr_iter_total": extract(r"PPR\s*-\s*\d+\s*itérations\s*:\s*([\d.]+)\s*s", "ppr_iter_total"),
    "ppr_iter_avg": extract(r"PPR\s*-\s*\d+\s*itérations\s*:.*?\(moy:\s*([\d.]+)\s*s/iter\)", "ppr_iter_avg"),
}

with open(bench_path, "r", encoding="utf-8") as f:
    data = json.load(f)

data = [r for r in data if r.get("nodes") != nodes]
data.append(entry)
data.sort(key=lambda r: r["nodes"])

with open(bench_path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)

print(f"[OK] Métriques {nodes} nœuds ajoutées à {bench_path}")
PYEOF
done

echo ""
echo "=============================================================================="
echo " 4/5 - Téléchargement des résultats CSV (${YEAR}) depuis ${BUCKET}"
echo "=============================================================================="
for N in "${NODES_LIST[@]}"; do
  gcloud storage cp -r "${BUCKET}/results_${YEAR}_${N}nodes" "${EXPORT_DIR}/"
done

LAST_N="${NODES_LIST[$((${#NODES_LIST[@]} - 1))]}"
TOP20_DIR="${EXPORT_DIR}/results_${YEAR}_${LAST_N}nodes"

echo ""
echo "=============================================================================="
echo " 5/5 - Génération des graphiques (${YEAR}) dans ./${OUT_IMAGES}/"
echo "=============================================================================="
if [[ ! -f "src/generate_graphic.py" ]]; then
  echo "[ERREUR] Le script 'src/generate_graphic.py' est introuvable."
  exit 1
fi

"${PYTHON_BIN}" src/generate_graphic.py \
  --benchmarks "${BENCHMARKS_FILE}" \
  --top20-dir "${TOP20_DIR}" \
  --out-dir "${OUT_IMAGES}"

echo ""
echo "=============================================================================="
echo " PIPELINE ${YEAR} TERMINÉ AVEC SUCCÈS !"
echo "  - Logs        : ./${LOG_DIR}/run_${YEAR}_*nodes.log"
echo "  - Benchmarks  : ./${BENCHMARKS_FILE}"
echo "  - Résultats   : ./${EXPORT_DIR}/results_${YEAR}_*nodes/"
echo "  - Graphiques  : ./${OUT_IMAGES}/"
echo "=============================================================================="
