#!/usr/bin/env python3
"""
Script: autoRun.py
Esegue in modo sequenziale ed automatizzato la pipeline SUMO su Apache Airflow:
lancia N esecuzioni per ciascuna delle 3 mappe (Mappa Piccola, Mappa Media, Mappa Grande).

Uso:
  python3 autoRun.py --runs 5
  python3 autoRun.py --runs 10 --duration 3600 --outdir /home/fdelduca/tesi/benchmarks/run_test
"""

import os
import sys
import time
import math
import json
import argparse
import requests
from datetime import datetime

AIRFLOW_HOST = "localhost"
AIRFLOW_PORT = "8080"
BASE_URL = f"http://{AIRFLOW_HOST}:{AIRFLOW_PORT}/api/v1"
AUTH = ("airflow", "airflow")
DAG_ID = "sumo_workflow"

# Configurazioni delle 3 Mappe di Benchmark
MAP_CONFIGURATIONS = [
    {
        "name": "Bologna Intera",
        "coords": [11.324989975524904, 44.48286923502257, 11.431145371032637, 44.51090701031174],
        "description": "Area metropolitana estesa"
    },
    {
        "name": "Centro Storico",
        "coords": [11.325517834260285, 44.483814571629935, 11.35902613504174, 44.50622323891991],
        "description": "Area Centro storico"
    }
]
def parse_args():
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    default_outdir = f"/home/fdelduca/tesi/benchmarks/benchmark_{timestamp}"
    
    parser = argparse.ArgumentParser(description="AutoRun: Lancia sequenza di run su Airflow (N per mappa)")
    parser.add_argument("--runs", type=int, default=5, help="Numero di esecuzioni per ciascuna mappa (default: 5, totale 15)")
    parser.add_argument("--duration", type=int, default=3600, help="Durata simulazione SUMO in secondi (default: 3600)")
    parser.add_argument("--outdir", type=str, default=default_outdir, help=f"Cartella di destinazione benchmark (default: {default_outdir})")
    parser.add_argument("--use-cache", action="store_true", default=False, help="Abilita la cache di Airflow (default: False)")
    return parser.parse_args()


def calculate_area_km2(coords):
    min_lon, min_lat, max_lon, max_lat = coords
    lat_dist_km = (max_lat - min_lat) * 111.1329
    mean_lat_rad = math.radians((min_lat + max_lat) / 2.0)
    lon_dist_km = (max_lon - min_lon) * 111.320 * math.cos(mean_lat_rad)
    return round(lat_dist_km * lon_dist_km, 2)


def trigger_dag(coords, duration, run_idx, total_runs, map_name, area_km2, use_cache=False):
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns"
    payload = {
        "conf": {
            "coords": coords,
            "use_cache": use_cache,
            "mono": True,
            # "area_per_partition_km2": 100.0,
            # "area_per_partition_m2": 100_000_000,
            "duration": duration,
            "prefix": "osm",
            "gzip": False,
            "carOnlyNetwork": True,
            "polyconvert": False,
            "vclass": "passenger",
            "output_dir": "/opt/airflow/simulation_folder",
            "dua_iterate": False
        }
    }
    
    headers = {"Content-Type": "application/json"}
    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Avvio DAG run ({run_idx}/{total_runs}) - {map_name} ({area_km2} km²)...")
    res = requests.post(url, json=payload, auth=AUTH, headers=headers, timeout=10)
    if res.status_code not in (200, 201):
        print(f"[ERROR] Impossibile avviare il DAG: {res.status_code} - {res.text}")
        sys.exit(1)
        
    dag_run_id = res.json()["dag_run_id"]
    print(f"[OK] DAG Run ID generato: {dag_run_id}")
    return dag_run_id


def wait_for_dag_completion(dag_run_id, poll_interval=5, max_wait=3600):
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}"
    start_time = time.time()
    
    while True:
        elapsed = int(time.time() - start_time)
        if elapsed > max_wait:
            print(f"\n[ERROR] Timeout ({max_wait}s) superato per DAG {dag_run_id}")
            return None, elapsed
            
        try:
            res = requests.get(url, auth=AUTH, timeout=10)
            if res.status_code == 200:
                state = res.json().get("state")
                if state in ("success", "failed"):
                    status_str = "SUCCESSO" if state == "success" else "FALLITO"
                    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] DAG terminato: [{status_str}] in {elapsed}s")
                    return state, elapsed
                else:
                    print(f"\r[{datetime.now().strftime('%H:%M:%S')}] Stato DAG: {state.upper()} (tempo: {elapsed}s)...", end="", flush=True)
        except Exception as e:
            print(f"\n[WARN] Errore durante il polling: {e}")
            
        time.sleep(poll_interval)


def main():
    args = parse_args()
    os.makedirs(args.outdir, exist_ok=True)
    
    # Salva il puntatore alla directory più recente
    latest_file = os.path.join(os.path.dirname(args.outdir), "latest_benchmark_dir.txt")
    with open(latest_file, "w", encoding="utf-8") as f:
        f.write(args.outdir)

    total_runs = len(MAP_CONFIGURATIONS) * args.runs
    
    print("=" * 85)
    print(f"AUTORUN: LANCIO SEQUENZIALE BENCHMARK ({total_runs} RUN TOTALI)")
    print(f"Ripetizioni per mappa: {args.runs}")
    print(f"Mappe configurate:     {len(MAP_CONFIGURATIONS)} (Piccola, Media, Grande)")
    print(f"Durata simulazione:    {args.duration}s")
    print(f"Directory Benchmark:   {args.outdir}")
    print("=" * 85)

    executed_runs = []
    global_idx = 1
    
    for cfg in MAP_CONFIGURATIONS:
        map_name = cfg["name"]
        coords = cfg["coords"]
        area_km2 = calculate_area_km2(coords)
        
        print("\n" + "#" * 85)
        print(f"CONFIGURAZIONE: {map_name.upper()} ({area_km2} km²) - {args.runs} RIPETIZIONI")
        print("#" * 85)
        
        for r in range(1, args.runs + 1):
            dag_run_id = trigger_dag(
                coords=coords,
                duration=args.duration,
                run_idx=global_idx,
                total_runs=total_runs,
                map_name=map_name,
                area_km2=area_km2,
                use_cache=args.use_cache
            )
            
            state, wall_clock = wait_for_dag_completion(dag_run_id)
            executed_runs.append({
                "run_index": global_idx,
                "dag_run_id": dag_run_id,
                "map": map_name,
                "coords": coords,
                "area_km2": area_km2,
                "state": state,
                "wall_clock_seconds": wall_clock
            })
            
            global_idx += 1
            time.sleep(2)

    # Salvataggio metadati della sessione di benchmark
    meta_path = os.path.join(args.outdir, "benchmark_info.json")
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump({
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "runs_per_map": args.runs,
            "total_runs": total_runs,
            "outdir": args.outdir,
            "executed_runs": executed_runs
        }, f, indent=2)

    print("\n" + "=" * 85)
    print(f"[SUCCESS] Tutte le {total_runs} esecuzioni sono state completate!")
    print(f"📁 Directory risultati: {args.outdir}")
    print("=" * 85)
    print("\nPer estrarre i dati e creare i grafici:")
    print(f"  python3 /home/fdelduca/tesi/extract.py --runs {args.runs} --dir {args.outdir} --outdir {args.outdir}")
    print(f"  python3 /home/fdelduca/tesi/plot.py --dir {args.outdir}")


if __name__ == "__main__":
    main()
