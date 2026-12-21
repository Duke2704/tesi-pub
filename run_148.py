#!/usr/bin/env python3
import requests
import time
import json
import os
import argparse
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from datetime import datetime

AIRFLOW_API = 'http://localhost:8080/api/v1'
AUTH = ('airflow', 'airflow')
DAG_ID = 'sumo_workflow'
# COORDS_INTERA = [11.31434, 44.47101, 11.46451, 44.51092]
# COORDS_INTERA = [11.320299882778071, 44.474760540731765, 11.423708696254558, 44.50709301318147]
# COORDS_CENTRO = [11.3273, 44.4839, 11.3598, 44.5062]
COORDS_INTERA = [11.324989975524904, 44.48286923502257, 11.431145371032637, 44.51090701031174]
COORDS_CENTRO = [11.325517834260285, 44.483814571629935, 11.35902613504174, 44.50622323891991]


# Definiamo le 6 combinazioni esatte
SCENARIOS = {
    "Intera_Mono": {"map": "Intera", "config": "mono", "conf": {"coords": COORDS_INTERA, "mono": True, "use_cache": True, "duration": 3600}},
    "Intera_4":    {"map": "Intera", "config": "4_parts", "conf": {"coords": COORDS_INTERA, "mono": False, "use_cache": True, "duration": 3600, "area_per_partition_km2": 8.0}},
    "Intera_8":    {"map": "Intera", "config": "8_parts", "conf": {"coords": COORDS_INTERA, "mono": False, "use_cache": True, "duration": 3600, "area_per_partition_km2": 1.0}},
    "Centro_Mono":      {"map": "Centro", "config": "mono", "conf": {"coords": COORDS_CENTRO, "mono": True, "use_cache": True, "duration": 3600}},
    "Centro_4":         {"map": "Centro", "config": "4_parts", "conf": {"coords": COORDS_CENTRO, "mono": False, "use_cache": True, "duration": 3600, "area_per_partition_km2": 2.0}},
    "Centro_8":         {"map": "Centro", "config": "8_parts", "conf": {"coords": COORDS_CENTRO, "mono": False, "use_cache": True, "duration": 3600, "area_per_partition_km2": 0.1}},
}

SCENARIOS_ORDER = ["Intera_Mono", "Intera_4", "Intera_8", "Centro_Mono", "Centro_4", "Centro_8"]
SCENARIOS_LABELS = ["Intera\nMono", "Intera\n4_parts", "Intera\n8_parts", "Centro\nMono", "Centro\n4_parts", "Centro\n8_parts"]
CONFIG_COLORS = {"mono": "#3498DB", "4_parts": "#2ECC71", "8_parts": "#E74C3C"}

# Macro-Fasi per Alternativa 1 (Wall-Clock esatto al 100%)
MACRO_PHASES = [
    {
        "name": "Prep. Rete & Mappa",
        "tasks": [
            "download_osm_network", "compute_partitions", "build_sumo_network",
            "remove_u_turn", "generate_network_grid", "generate_taz_poly", "generate_taz"
        ],
        "color": "#3498DB"  # Blu
    },
    {
        "name": "Domanda & Routing",
        "tasks": [
            "generate_od_matrix", "generate_vtype", "generate_trips", "generate_sumo_configuration"
        ],
        "color": "#F39C12"  # Arancione
    },
    {
        "name": "Simulazione SUMO",
        "tasks": ["run_distributed_simulation"],
        "color": "#E74C3C"  # Rosso
    },
    {
        "name": "Post-Processing & Plot",
        "tasks": [
            "choose_output_task", "merge_outputs", "plot_summary_plot",
            "plot_emission_chart", "plot_traffic_chart"
        ],
        "color": "#2ECC71"  # Verde
    },
    {
        "name": "Overhead Airflow",
        "tasks": [],
        "color": "#95A5A6"  # Grigio
    }
]

def parse_args():
    parser = argparse.ArgumentParser(description="SUMO Distributed Pipeline Benchmark")
    parser.add_argument("--executions", type=int, default=3, help="Numero di esecuzioni per scenario (default: 3)")
    parser.add_argument("--title", type=str, default=None, help="Titolo della cartella di output (default: run_<executions>_<data>)")
    parser.add_argument("--skip-run", action="store_true", help="Salta esecuzione DAG, fai solo extract e plot")
    return parser.parse_args()

# =============================================================================
# RUNNER
# =============================================================================
def trigger_dag(conf):
    resp = requests.post(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns', json={'conf': conf}, auth=AUTH)
    resp.raise_for_status()
    return resp.json()['dag_run_id']

def wait_for_dag(dag_run_id, poll_interval=15):
    print(f"  -> Attesa completamento {dag_run_id}...")
    while True:
        resp = requests.get(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}', auth=AUTH)
        resp.raise_for_status()
        state = resp.json()['state']
        if state in ['success', 'failed']:
            print(f"  -> [{state.upper()}] {dag_run_id}")
            return resp.json()
        time.sleep(poll_interval)

def execute_pipeline(executions, run_dir):
    os.makedirs(run_dir, exist_ok=True)
    runs = []
    print(f"\nAvvio Pipeline Benchmark ({executions} esecuzioni per ognuno dei 6 scenari)...")
    for s_name in SCENARIOS_ORDER:
        s_data = SCENARIOS[s_name]
        print(f"\n======================================")
        print(f"SCENARIO: {s_name}")
        print(f"======================================")
        for i in range(executions):
            print(f"  Esecuzione {i+1}/{executions}")
            dag_run_id = trigger_dag(s_data["conf"])
            run_info = wait_for_dag(dag_run_id)
            runs.append({
                "scenario": s_name,
                "map": s_data["map"],
                "config": s_data["config"],
                "execution": i+1,
                "dag_run_id": dag_run_id,
                "state": run_info['state']
            })
            
    json_path = os.path.join(run_dir, "benchmark_runs.json")
    with open(json_path, "w") as f:
        json.dump(runs, f, indent=4)
    print(f"\n[OK] Esecuzioni registrate in: {json_path}")

# =============================================================================
# ESTRAZIONE
# =============================================================================
def get_task_instances(dag_run_id):
    url = f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances?limit=100'
    resp = requests.get(url, auth=AUTH)
    if resp.status_code != 200:
        return []
    return resp.json()['task_instances']

def extract_data(run_dir):
    json_path = os.path.join(run_dir, "benchmark_runs.json")
    if not os.path.exists(json_path):
        print(f"[ERRORE] {json_path} non trovato.")
        return pd.DataFrame()
        
    with open(json_path, 'r') as f:
        runs = json.load(f)
        
    successful_runs = [r for r in runs if r.get('state') == 'success']
    if not successful_runs:
        print("[ERRORE] Nessuna run completata con successo trovata nel file JSON.")
        return pd.DataFrame()
        
    extracted_rows = []
    for run in successful_runs:
        run_id = run['dag_run_id']
        tasks = get_task_instances(run_id)
        
        task_timings = {}
        first_start, last_end = None, None
        phase_times = {p['name']: [] for p in MACRO_PHASES if p['name'] != "Overhead Airflow"}
        
        for t in tasks:
            if t['state'] == 'success':
                task_id = t['task_id']
                duration = t.get('duration', 0.0)
                task_timings[task_id] = duration
                
                s_date = datetime.fromisoformat(t['start_date'].replace("Z", "+00:00")) if t.get('start_date') else None
                e_date = datetime.fromisoformat(t['end_date'].replace("Z", "+00:00")) if t.get('end_date') else None
                if s_date and (not first_start or s_date < first_start): first_start = s_date
                if e_date and (not last_end or e_date > last_end): last_end = e_date
                
                for p in MACRO_PHASES:
                    if task_id in p['tasks'] and s_date and e_date:
                        phase_times[p['name']].append((s_date, e_date, duration))
        
        wall_clock = (last_end - first_start).total_seconds() if first_start and last_end else 0.0
        
        phase_durations = {}
        sum_phases = 0.0
        for p_name, intervals in phase_times.items():
            if intervals:
                p_s = min(i[0] for i in intervals)
                p_e = max(i[1] for i in intervals)
                dur = max(0.0, (p_e - p_s).total_seconds())
            else:
                dur = 0.0
            phase_durations[f"Phase_{p_name}"] = dur
            sum_phases += dur
            
        overhead = max(0.0, wall_clock - sum_phases)
        phase_durations["Phase_Overhead Airflow"] = overhead
        
        row = {
            "Scenario": run['scenario'],
            "Map": run['map'],
            "Config": run['config'],
            "Execution": run['execution'],
            "DAG_Run_ID": run_id,
            "Wall_Clock_s": wall_clock
        }
        row.update(phase_durations)
        row.update(task_timings)
        extracted_rows.append(row)
        
    df = pd.DataFrame(extracted_rows)
    csv_path = os.path.join(run_dir, "extracted_stats.csv")
    df.to_csv(csv_path, index=False)
    print(f"[OK] Dati estratti e salvati in: {csv_path} ({len(df)} run)")
    return df

# =============================================================================
# PLOTTING
# =============================================================================
def plot_single_tasks(df, output_dir):
    meta_cols = ["Scenario", "Map", "Config", "Execution", "DAG_Run_ID", "Wall_Clock_s"] + [f"Phase_{p['name']}" for p in MACRO_PHASES]
    task_cols = [c for c in df.columns if c not in meta_cols]
    columns_to_plot = task_cols + ["Wall_Clock_s"]
    
    for idx, task_name in enumerate(columns_to_plot, 1):
        means, stds, bar_colors = [], [], []
        
        for s_name in SCENARIOS_ORDER:
            series = df[df['Scenario'] == s_name][task_name].dropna()
            if not series.empty:
                means.append(float(series.mean()))
                stds.append(float(series.std(ddof=1)) if len(series) > 1 else 0.0)
            else:
                means.append(0.0)
                stds.append(0.0)
            
            config_type = SCENARIOS[s_name]["config"]
            bar_colors.append(CONFIG_COLORS.get(config_type, "#999"))
            
        fig, ax = plt.subplots(figsize=(12, 7))
        x_pos = np.arange(len(SCENARIOS_ORDER))
        
        bars = ax.bar(x_pos, means, yerr=stds, capsize=6, color=bar_colors, edgecolor='black', linewidth=1.2, alpha=0.85, width=0.6)
        
        max_val = max([m + s for m, s in zip(means, stds)]) if means else 1.0
        for bar, mean_val, std_val in zip(bars, means, stds):
            if mean_val == 0.0: continue
            label_y = bar.get_height() + (std_val if not np.isnan(std_val) else 0) + (max_val * 0.02)
            std_str = f" ± {std_val:.1f}" if std_val > 0 else ""
            ax.text(bar.get_x() + bar.get_width() / 2.0, label_y, f"{mean_val:.1f}s{std_str}", ha='center', va='bottom', fontsize=10, fontweight='bold')
            
        title_label = "Durata Totale Pipeline" if task_name == "Wall_Clock_s" else task_name
        ax.set_title(f"{title_label} - Confronto Mappe e Partizioni", fontsize=15, fontweight='bold', pad=15)
        ax.set_ylabel("Durata (Secondi)", fontsize=12, fontweight='bold')
        ax.set_xticks(x_pos)
        ax.set_xticklabels(SCENARIOS_LABELS, fontsize=11, fontweight='medium')
        ax.set_ylim(0, max_val * 1.15 if max_val > 0 else 1.0)
        ax.grid(axis='y', linestyle='--', alpha=0.6)
        ax.set_axisbelow(True)
        ax.axvline(x=2.5, color='gray', linestyle='-.', linewidth=1.5, alpha=0.7)
        
        plt.tight_layout()
        plt.savefig(os.path.join(output_dir, f"{idx:02d}_{task_name}.png"), dpi=300)
        plt.close(fig)

def plot_macro_phases_stacked(df, output_dir):
    """ Alternativa 1: Barra a Macro-Fasi con Wall-Clock esatto al 100% """
    phase_cols = [f"Phase_{p['name']}" for p in MACRO_PHASES]
    avg_df = df.groupby('Scenario')[phase_cols].mean()
    avg_df = avg_df.reindex(SCENARIOS_ORDER).fillna(0.0)
    
    fig, ax = plt.subplots(figsize=(13, 8))
    bottom = np.zeros(len(SCENARIOS_ORDER))
    
    for p in MACRO_PHASES:
        p_name = p['name']
        col_name = f"Phase_{p_name}"
        values = avg_df[col_name].values
        
        bars = ax.bar(
            SCENARIOS_ORDER,
            values,
            bottom=bottom,
            label=p_name,
            color=p['color'],
            edgecolor='black',
            linewidth=1.1,
            width=0.6
        )
        
        for i, val in enumerate(values):
            tot = avg_df.loc[SCENARIOS_ORDER[i], phase_cols].sum()
            if tot > 0 and val > 0 and (val / tot) > 0.04:
                y_pos = bottom[i] + val / 2.0
                ax.text(
                    i, y_pos, f"{val:.1f}s",
                    ha='center', va='center',
                    fontsize=9, fontweight='bold',
                    color='white' if p_name != 'Overhead Airflow' else 'black'
                )
                
        bottom += values
        
    ax.set_ylabel('Durata Totale Reale (Secondi)', fontsize=12, fontweight='bold')
    ax.set_title('Ripartizione Durata Totale (Wall-Clock Reale) per Macro-Fasi', fontsize=16, fontweight='bold', pad=15)
    ax.set_xticks(np.arange(len(SCENARIOS_ORDER)))
    ax.set_xticklabels(SCENARIOS_LABELS, fontsize=11, fontweight='medium')
    ax.legend(title='Fasi Pipeline', bbox_to_anchor=(1.02, 1), loc='upper left', frameon=True)
    ax.grid(axis='y', linestyle='--', alpha=0.5)
    ax.set_axisbelow(True)
    
    # Separatore tra Intera e Centro
    ax.axvline(x=2.5, color='gray', linestyle='-.', linewidth=1.5, alpha=0.7)
    
    for i, _ in enumerate(SCENARIOS_ORDER):
        total_val = bottom[i]
        if total_val > 0:
            ax.text(i, total_val + (total_val * 0.015), f'Totale: {total_val:.1f}s', ha='center', va='bottom', fontsize=10, fontweight='bold')
            
    ax.set_ylim(0, max(bottom) * 1.14 if max(bottom) > 0 else 1.0)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "00_Pila_Durate_Totali_Stacked.png"), dpi=300)
    plt.close(fig)
    print(f"[OK] Generato grafico a Macro-Fasi in: {output_dir}/00_Pila_Durate_Totali_Stacked.png")

def main():
    args = parse_args()
    
    # Generazione automatica del nome di default: run_<numero_esecuzioni>_<data>
    current_date = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_title = args.title if args.title else f"run_{args.executions}_{current_date}"
    
    run_dir = os.path.join("benchmarks_full", run_title)
    plots_dir = os.path.join(run_dir, "plots")
    os.makedirs(plots_dir, exist_ok=True)
    
    print("=" * 80)
    print(f"BENCHMARK PIPELINE DISTRIBUITA SUMO")
    print(f"Cartella Output: {run_dir}")
    print(f"Esecuzioni per scenario: {args.executions}")
    print("=" * 80)
    
    if not args.skip_run:
        execute_pipeline(args.executions, run_dir)
        
    print("\nAvvio Estrazione e Generazione Grafici...")
    df = extract_data(run_dir)
    if not df.empty:
        plot_single_tasks(df, plots_dir)
        plot_macro_phases_stacked(df, plots_dir)
        print(f"\n[SUCCESS] Tutti i grafici e le statistiche sono stati salvati in: {run_dir}")

if __name__ == '__main__':
    main()
