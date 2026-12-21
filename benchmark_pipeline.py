import requests
import time
import json
import os

AIRFLOW_API = 'http://localhost:8080/api/v1'
AUTH = ('airflow', 'airflow')
DAG_ID = 'sumo_workflow'
COORDS = [11.320299882778071, 44.474760540731765, 11.423708696254558, 44.50709301318147]
DURATION = 3600
EXECUTIONS_PER_CONFIG = 3

CONFIGS = {
    'mono': {'mono': True, 'use_cache': True, 'coords': COORDS, 'duration': DURATION},
    '4_parts': {'mono': False, 'use_cache': True, 'coords': COORDS, 'duration': DURATION, 'area_per_partition_km2': 8.0},
    '8_parts': {'mono': False, 'use_cache': True, 'coords': COORDS, 'duration': DURATION, 'area_per_partition_km2': 1.0}
}

def trigger_dag(conf):
    resp = requests.post(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns', json={'conf': conf}, auth=AUTH)
    resp.raise_for_status()
    return resp.json()['dag_run_id']

def wait_for_dag(dag_run_id, poll_interval=15):
    print(f"Attesa completamento {dag_run_id}...")
    while True:
        resp = requests.get(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}', auth=AUTH)
        resp.raise_for_status()
        state = resp.json()['state']
        if state in ['success', 'failed']:
            print(f"[{state.upper()}] {dag_run_id}")
            return resp.json()
        time.sleep(poll_interval)

def main():
    os.makedirs("benchmarks", exist_ok=True)
    runs = []
    print("Avvio Pipeline Benchmark (Esecuzione pura)...")
    for cfg_name, conf in CONFIGS.items():
        print(f"\n--- Configurazione: {cfg_name} ---")
        for i in range(EXECUTIONS_PER_CONFIG):
            dag_run_id = trigger_dag(conf)
            run_data = wait_for_dag(dag_run_id)
            runs.append({
                "config": cfg_name,
                "execution": i+1,
                "dag_run_id": dag_run_id,
                "state": run_data['state'],
                "start_date": run_data.get('start_date'),
                "end_date": run_data.get('end_date')
            })
            
    with open("benchmarks/benchmark_runs.json", "w") as f:
        json.dump(runs, f, indent=4)
    print("\nBenchmark completato! Esecuzioni salvate in benchmarks/benchmark_runs.json")
    print("Ora puoi lanciare 'python3 extract_and_plot.py' per estrarre i tempi e generare i grafici.")

if __name__ == '__main__':
    main()
