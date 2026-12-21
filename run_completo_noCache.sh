#!/bin/bash
# ==============================================================================
# Script di orchestrazione end-to-end del Benchmark SUMO
# Esegue in sequenza:
# 1. autoRun.py  (Trigger ed esecuzione pipeline su Airflow)
# 2. extract.py  (Estrazione dati e generazione CSV/MD)
# 3. plot.py     (Generazione grafici individuali per task)
# ==============================================================================

# Per i singoli task (es. download_osm_network):
# Tramite l'endpoint /tries delle API di Airflow, extract.py isola e memorizza solo la durata del tentativo finale andato a buon fine. I tentativi falliti prima del successo (come i timeout con le Overpass API di OSM) vengono scartati e non gonfiano la durata media del task.
# Per il Wall-Clock complessivo (Wall_Clock_Duration_s):
# Viene calcolata la durata grezza (DAG End - DAG Start) e viene sottratto l'intero tempo perso nei tentativi falliti. In questo modo la durata complessiva riflette l'esecuzione realistica e "pulita" del workflow.
# Nei grafici di plot.py:
# I grafici (sia individuali che a barre) leggono direttamente benchmark_stats.csv, che contiene già i valori depurati. Pertanto nessun grafico include il tempo perso nei retry.


set -e  # Interrompe l'esecuzione se uno qualsiasi dei comandi fallisce

# Parametri configurabili da riga di comando
RUNS_PER_MAP=${1:-10}                 # Default: 10 run per mappa (totale 30 run)
BENCHMARK_TAG=${2:-"test"}       # Tag opzionale (es. baseline, test_cache, ecc.)
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")

BASE_DIR="/home/fdelduca/tesi/completo_mono"
OUT_DIR="${BASE_DIR}/${BENCHMARK_TAG}_${RUNS_PER_MAP}runs_${TIMESTAMP}"

mkdir -p "$OUT_DIR"

echo "=============================================================================="
echo "AVVIO BENCHMARK SUITE COMPLETO"
echo "Data e Ora:         $(date +'%Y-%m-%d %H:%M:%S')"
echo "Run per mappa:      $RUNS_PER_MAP (Totale: $(( RUNS_PER_MAP * 3 )))"
echo "Cartella Output:    $OUT_DIR"
echo "=============================================================================="

# 1. Esecuzione Pipeline su Airflow
echo ""
echo ">>> [1/3] Avvio esecuzioni pipeline con autoRun.py..."
python3 /home/fdelduca/tesi/autoRun.py --runs "$RUNS_PER_MAP" --outdir "$OUT_DIR"

# 2. Estrazione Metriche e Generazione CSV / Markdown
echo ""
echo ">>> [2/3] Estrazione statistiche dalle TaskInstances con extract.py..."
python3 /home/fdelduca/tesi/extract.py --runs "$RUNS_PER_MAP" --dir "$OUT_DIR" --outdir "$OUT_DIR"

# 3. Generazione Grafici dei Task
echo ""
echo ">>> [3/3] Generazione grafici per ciascun task con plot.py..."
python3 /home/fdelduca/tesi/plot.py --dir "$OUT_DIR"

echo ""
echo "=============================================================================="
echo "BENCHMARK COMPLETATO CON SUCCESSO!"
echo "Risultati disponibili in: $OUT_DIR"
echo "   ├── benchmark_info.json    (Metadati)"
echo "   ├── benchmark_stats.csv    (Dataset grezzo)"
echo "   ├── benchmark_report.md    (Tabelle riassuntive per la tesi)"
echo "   └── plots/                 (Grafici PNG di tutti i task)"
echo "=============================================================================="
