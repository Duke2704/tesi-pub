#!/usr/bin/env python3
import sys
import os
import time
import json
import argparse
import warnings
from datetime import datetime

# Ignora warnings non bloccanti (es. avvisi di deprecazione pyarrow/pandas)
warnings.filterwarnings("ignore")

import requests
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

# =============================================================================
# CONFIGURAZIONE GENERALE AIRFLOW
# =============================================================================
AIRFLOW_API = 'http://localhost:8080/api/v1'
AUTH = ('airflow', 'airflow')
DAG_ID = 'sumo_workflow'

COORDS_INTERA = [11.324989975524904, 44.48286923502257, 11.431145371032637, 44.51090701031174]
COORDS_CENTRO = [11.325517834260285, 44.483814571629935, 11.35902613504174, 44.50622323891991]

# =============================================================================
# DEFINIZIONE DEGLI 8 SCENARI
# Ordinamento: Stesso numero di partizioni affiancato (4 parts: NoCache vs Cache, 8 parts: NoCache vs Cache),
# dividendo sempre tra Mappa Intera e Mappa Centro.
# =============================================================================
SCENARIOS = {
    # MAPPA INTERA - 4 PARTIZIONI
    "Intera_NoCache_4": {
        "map": "Intera",
        "cache": "NoCache",
        "parts": "4",
        "config_type": "NoCache_4",
        "conf": {
            "coords": COORDS_INTERA,
            "mono": False,
            "use_cache": False,
            "duration": 3600,
            "area_per_partition_km2": 8.0
        }
    },
    "Intera_Cache_4": {
        "map": "Intera",
        "cache": "Cache",
        "parts": "4",
        "config_type": "Cache_4",
        "conf": {
            "coords": COORDS_INTERA,
            "mono": False,
            "use_cache": True,
            "duration": 3600,
            "area_per_partition_km2": 8.0
        }
    },
    # MAPPA INTERA - 8 PARTIZIONI
    "Intera_NoCache_8": {
        "map": "Intera",
        "cache": "NoCache",
        "parts": "8",
        "config_type": "NoCache_8",
        "conf": {
            "coords": COORDS_INTERA,
            "mono": False,
            "use_cache": False,
            "duration": 3600,
            "area_per_partition_km2": 1.0
        }
    },
    "Intera_Cache_8": {
        "map": "Intera",
        "cache": "Cache",
        "parts": "8",
        "config_type": "Cache_8",
        "conf": {
            "coords": COORDS_INTERA,
            "mono": False,
            "use_cache": True,
            "duration": 3600,
            "area_per_partition_km2": 1.0
        }
    },
    # MAPPA CENTRO - 4 PARTIZIONI
    "Centro_NoCache_4": {
        "map": "Centro",
        "cache": "NoCache",
        "parts": "4",
        "config_type": "NoCache_4",
        "conf": {
            "coords": COORDS_CENTRO,
            "mono": False,
            "use_cache": False,
            "duration": 3600,
            "area_per_partition_km2": 2.0
        }
    },
    "Centro_Cache_4": {
        "map": "Centro",
        "cache": "Cache",
        "parts": "4",
        "config_type": "Cache_4",
        "conf": {
            "coords": COORDS_CENTRO,
            "mono": False,
            "use_cache": True,
            "duration": 3600,
            "area_per_partition_km2": 2.0
        }
    },
    # MAPPA CENTRO - 8 PARTIZIONI
    "Centro_NoCache_8": {
        "map": "Centro",
        "cache": "NoCache",
        "parts": "8",
        "config_type": "NoCache_8",
        "conf": {
            "coords": COORDS_CENTRO,
            "mono": False,
            "use_cache": False,
            "duration": 3600,
            "area_per_partition_km2": 0.1
        }
    },
    "Centro_Cache_8": {
        "map": "Centro",
        "cache": "Cache",
        "parts": "8",
        "config_type": "Cache_8",
        "conf": {
            "coords": COORDS_CENTRO,
            "mono": False,
            "use_cache": True,
            "duration": 3600,
            "area_per_partition_km2": 0.1
        }
    }
}

# Ordine: Stesso numero di partizioni affiancato
SCENARIOS_ORDER = [
    "Intera_NoCache_4", "Intera_Cache_4",
    "Intera_NoCache_8", "Intera_Cache_8",
    "Centro_NoCache_4", "Centro_Cache_4",
    "Centro_NoCache_8", "Centro_Cache_8"
]

SCENARIOS_LABELS = {
    "Intera_NoCache_4": "Intera\n4 parts\nNo Cache",
    "Intera_Cache_4":   "Intera\n4 parts\nCache",
    "Intera_NoCache_8": "Intera\n8 parts\nNo Cache",
    "Intera_Cache_8":   "Intera\n8 parts\nCache",
    "Centro_NoCache_4": "Centro\n4 parts\nNo Cache",
    "Centro_Cache_4":   "Centro\n4 parts\nCache",
    "Centro_NoCache_8": "Centro\n8 parts\nNo Cache",
    "Centro_Cache_8":   "Centro\n8 parts\nCache"
}

# Colori: tonalità blu per 4 partizioni, tonalità calde (arancio/rosso) per 8 partizioni
CONFIG_COLORS = {
    "NoCache_4": "#5DADE2",  # Celeste chiaro (4 parts - No Cache)
    "Cache_4":   "#2874A6",  # Blu scuro (4 parts - Con Cache)
    "NoCache_8": "#F39C12",  # Arancione (8 parts - No Cache)
    "Cache_8":   "#C0392B"   # Rosso mattone (8 parts - Con Cache)
}

# Macro-Fasi per la barra impilata (Wall-Clock esatto)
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
        "color": "#F1C40F"  # Giallo / Ocra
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

TASKS_UNTIL_SIMULATION = [
    "download_osm_network", "compute_partitions", "build_sumo_network",
    "remove_u_turn", "generate_network_grid", "generate_taz_poly", "generate_taz",
    "generate_od_matrix", "generate_vtype", "generate_trips",
    "generate_sumo_configuration", "run_distributed_simulation"
]

# =============================================================================
# LOGGING
# =============================================================================
def log(msg, level="INFO"):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {msg}", flush=True)

def log_separator(char="=", length=90):
    print(char * length, flush=True)

def parse_args():
    parser = argparse.ArgumentParser(description="SUMO Cache & Partitions Benchmark (Ordinato per partizioni affiancate)")
    parser.add_argument("--executions", type=int, default=3, help="Numero di esecuzioni per scenario (default: 3)")
    parser.add_argument("--title", type=str, default=None, help="Titolo della cartella di output (default: run_cache_parts_<executions>_<timestamp>)")
    parser.add_argument("--skip-run", action="store_true", help="Salta esecuzione DAG, esegue solo estrazione e generazione grafici")
    parser.add_argument("--poll-interval", type=int, default=10, help="Intervallo di polling Airflow in secondi (default: 10)")
    parser.add_argument(
        "--filter", "--class", dest="filter_class", type=str, default=None,
        help="Filtra una specifica classe di test: 'intera', 'centro', 'cache', 'nocache', '4', '8', o lista personalizzata."
    )
    # ARGOMENTO --fail RICHIESTO DALL'UTENTE
    parser.add_argument(
        "--fail", "--include-fail", "--with-failed-download", dest="include_fail", action="store_true",
        help="Include anche i tentativi falliti (retries) del task download_osm_network nel calcolo della durata del task, della fase di preparazione e del tempo complessivo."
    )
    return parser.parse_args()

def resolve_scenarios(filter_class):
    """ Filtra la lista di scenari rispettando l'ordine per partizione affiancata """
    if not filter_class:
        return SCENARIOS_ORDER
        
    f = filter_class.lower().strip()
    if f in ["intera", "map_intera"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["map"].lower() == "intera"]
    elif f in ["centro", "map_centro"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["map"].lower() == "centro"]
    elif f in ["cache", "con_cache", "with_cache"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["cache"].lower() == "cache"]
    elif f in ["nocache", "senza_cache", "no_cache", "without_cache"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["cache"].lower() == "nocache"]
    elif f in ["4", "4_parts", "4_partizioni"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["parts"] == "4"]
    elif f in ["8", "8_parts", "8_partizioni"]:
        return [s for s in SCENARIOS_ORDER if SCENARIOS[s]["parts"] == "8"]
    else:
        tokens = [t.strip().lower() for t in filter_class.split(",")]
        matched = [s for s in SCENARIOS_ORDER if s.lower() in tokens]
        if matched:
            return matched
        log(f"Filtro '{filter_class}' non riconosciuto. Scenari ammessi: intera, centro, cache, nocache, 4, 8.", "WARN")
        return SCENARIOS_ORDER

# =============================================================================
# AIRFLOW RUNNER
# =============================================================================
def trigger_dag(conf):
    resp = requests.post(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns', json={'conf': conf}, auth=AUTH)
    resp.raise_for_status()
    return resp.json()['dag_run_id']

def get_task_instances(dag_run_id):
    url = f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances?limit=100'
    try:
        resp = requests.get(url, auth=AUTH)
        if resp.status_code == 200:
            return resp.json().get('task_instances', [])
    except Exception as e:
        log(f"Errore recupero task instances: {e}", "WARN")
    return []

def get_download_task_tries(dag_run_id):
    """
    Interroga l'endpoint REST dei tentativi (tries) per il task download_osm_network.
    Restituisce un dizionario con:
    - num_tries: numero totale di tentativi
    - num_failed: tentativi falliti
    - failed_duration_s: durata cumulativa dei tentativi falliti
    - success_duration_s: durata del tentativo riuscito
    - total_duration_s: durata cumulativa di tutti i tentativi
    - wall_clock_duration_s: tempo effettivo tra inizio del primo tentativo e fine dell'ultimo
    - first_try_start: datetime dell'avvio del primissimo tentativo
    - winning_try_end: datetime della conclusione del tentativo vincente
    """
    url = f"{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances/download_osm_network/tries"
    tries = []
    try:
        resp = requests.get(url, auth=AUTH, timeout=10)
        if resp.status_code == 200:
            tries = resp.json().get('task_instances', [])
    except Exception as e:
        log(f"Avviso recupero tries per download_osm_network ({dag_run_id}): {e}", "WARN")

    if not tries:
        return {
            "num_tries": 1,
            "num_failed": 0,
            "failed_duration_s": 0.0,
            "success_duration_s": 0.0,
            "total_duration_s": 0.0,
            "wall_clock_duration_s": 0.0,
            "first_try_start": None,
            "winning_try_end": None
        }

    num_tries = len(tries)
    failed_duration = 0.0
    success_duration = 0.0
    first_try_start = None
    winning_try_end = None

    for tr in tries:
        state = tr.get("state")
        dur = float(tr.get("duration") or 0.0)

        s_str = tr.get("start_date")
        e_str = tr.get("end_date")
        s_dt = datetime.fromisoformat(s_str.replace("Z", "+00:00")) if s_str else None
        e_dt = datetime.fromisoformat(e_str.replace("Z", "+00:00")) if e_str else None

        if s_dt and (first_try_start is None or s_dt < first_try_start):
            first_try_start = s_dt
        if e_dt and (winning_try_end is None or e_dt > winning_try_end):
            winning_try_end = e_dt

        if state == "success":
            success_duration = dur
        else:
            if dur > 0:
                failed_duration += dur
            elif s_dt and e_dt:
                failed_duration += (e_dt - s_dt).total_seconds()

    num_failed = sum(1 for tr in tries if tr.get("state") != "success")
    total_exec = success_duration + failed_duration
    wall_clock = (winning_try_end - first_try_start).total_seconds() if (first_try_start and winning_try_end) else total_exec

    return {
        "num_tries": num_tries,
        "num_failed": num_failed,
        "failed_duration_s": failed_duration,
        "success_duration_s": success_duration,
        "total_duration_s": total_exec,
        "wall_clock_duration_s": max(wall_clock, total_exec),
        "first_try_start": first_try_start,
        "winning_try_end": winning_try_end
    }

def wait_for_dag_with_live_progress(dag_run_id, scenario_name, exec_num, total_execs, poll_interval=10):
    log(f"DAG Run avviato: {dag_run_id}")
    start_time = time.time()
    last_heartbeat = start_time
    completed_tasks = set()
    failed_tasks = set()
    
    while True:
        try:
            resp = requests.get(f'{AIRFLOW_API}/dags/{DAG_ID}/dagRuns/{dag_run_id}', auth=AUTH)
            resp.raise_for_status()
            dag_info = resp.json()
            dag_state = dag_info['state']
        except Exception as e:
            log(f"Avviso connessione API Airflow: {e}", "WARN")
            time.sleep(poll_interval)
            continue
            
        elapsed_sec = int(time.time() - start_time)
        elapsed_str = f"{elapsed_sec // 60}m {elapsed_sec % 60:02d}s"
        
        tasks = get_task_instances(dag_run_id)
        running_tasks = []
        
        for t in tasks:
            tid = t['task_id']
            tstate = t.get('state')
            duration = t.get('duration') or 0.0
            
            if tstate == 'success' and tid not in completed_tasks:
                completed_tasks.add(tid)
                log(f"  ✓ [OK] Task completato: {tid:<28} | Durata: {duration:6.1f}s | Trascorsi: {elapsed_str}")
            elif tstate == 'failed' and tid not in failed_tasks:
                failed_tasks.add(tid)
                log(f"  ✗ [FAILED] Task fallito: {tid:<25} | Trascorsi: {elapsed_str}", "ERROR")
            elif tstate in ['running', 'queued', 'up_for_retry']:
                running_tasks.append(f"{tid} ({tstate})")
                
        if time.time() - last_heartbeat >= 30:
            last_heartbeat = time.time()
            running_desc = ", ".join(running_tasks) if running_tasks else "in attesa schedulazione"
            log(f"  ⏱ [IN CORSO] Trascorsi: {elapsed_str} | Task attivi: {running_desc}")
            
        if dag_state in ['success', 'failed']:
            status_symbol = "SUCCESS" if dag_state == 'success' else "FAILED"
            log(f"DAG Run {dag_run_id} completato con esito: [{status_symbol}] in {elapsed_str}")
            return dag_info
            
        time.sleep(poll_interval)

def execute_pipeline(executions, run_dir, active_scenarios, poll_interval=10):
    os.makedirs(run_dir, exist_ok=True)
    runs = []
    total_runs = len(active_scenarios) * executions
    
    log_separator("=")
    log(f"AVVIO BENCHMARK (Totale: {total_runs} esecuzioni, {executions} per ciascuno dei {len(active_scenarios)} scenari)")
    log(f"Cartella Output Run: {run_dir}")
    log(f"Scenari attivi: {', '.join(active_scenarios)}")
    log_separator("=")
    
    current_count = 0
    for s_idx, s_name in enumerate(active_scenarios, 1):
        s_data = SCENARIOS[s_name]
        log_separator("-")
        log(f"[{s_idx}/{len(active_scenarios)}] SCENARIO: {s_name}")
        log(f"     Mappa: {s_data['map']} | Cache: {s_data['cache']} | Partizioni: {s_data['parts']}")
        log(f"     Parametri DAG conf: {s_data['conf']}")
        log_separator("-")
        
        for i in range(executions):
            current_count += 1
            log(f">>> ESECUZIONE [{current_count}/{total_runs}] -> {s_name} (#{i+1}/{executions})")
            
            dag_run_id = trigger_dag(s_data["conf"])
            run_info = wait_for_dag_with_live_progress(
                dag_run_id, s_name, i + 1, executions, poll_interval=poll_interval
            )
            
            runs.append({
                "scenario": s_name,
                "map": s_data["map"],
                "cache": s_data["cache"],
                "parts": s_data["parts"],
                "config_type": s_data["config_type"],
                "execution": i + 1,
                "dag_run_id": dag_run_id,
                "state": run_info['state']
            })
            
            json_path = os.path.join(run_dir, "benchmark_runs.json")
            with open(json_path, "w") as f:
                json.dump(runs, f, indent=4)
            log(f"Progresso salvato ({current_count}/{total_runs}) in: {json_path}")
            
    log_separator("=")
    log(f"TUTTE LE {total_runs} ESECUZIONI SONO STATE COMPLETATE!")
    log_separator("=")

# =============================================================================
# ESTRAZIONE DATI CON GESTIONE RETRIES (--fail)
# =============================================================================
def extract_data(run_dir, active_scenarios, include_fail=False):
    json_path = os.path.join(run_dir, "benchmark_runs.json")
    if not os.path.exists(json_path):
        log(f"File {json_path} non trovato.", "ERROR")
        return pd.DataFrame()
        
    with open(json_path, 'r') as f:
        runs = json.load(f)
        
    successful_runs = [r for r in runs if r.get('state') == 'success' and r.get('scenario') in active_scenarios]
    log(f"Trovate {len(runs)} esecuzioni totali nel JSON. Run 'success' per gli scenari selezionati: {len(successful_runs)}.")
    
    if not successful_runs:
        log("Nessuna esecuzione riuscita da elaborare per gli scenari selezionati.", "ERROR")
        return pd.DataFrame()
        
    log(f"Modalità conteggio download: {'INCLUSI TENTATIVI FALLITI (--fail)' if include_fail else 'SOLO TENTATIVO RIUSCITO (standard)'}")
    log("Inizio calcolo metriche dettagliate per ciascuna esecuzione...")
    extracted_rows = []
    
    for r_idx, run in enumerate(successful_runs, 1):
        run_id = run['dag_run_id']
        s_name = run['scenario']
        tasks = get_task_instances(run_id)
        
        task_timings = {}
        first_start, last_end = None, None
        run_dist_end = None
        phase_times = {p['name']: [] for p in MACRO_PHASES if p['name'] != "Overhead Airflow"}
        
        for t in tasks:
            if t.get('state') == 'success':
                task_id = t['task_id']
                duration = t.get('duration', 0.0) or 0.0
                task_timings[task_id] = duration
                
                s_date = datetime.fromisoformat(t['start_date'].replace("Z", "+00:00")) if t.get('start_date') else None
                e_date = datetime.fromisoformat(t['end_date'].replace("Z", "+00:00")) if t.get('end_date') else None
                if s_date and (not first_start or s_date < first_start): first_start = s_date
                if e_date and (not last_end or e_date > last_end): last_end = e_date
                
                if task_id == 'run_distributed_simulation' and e_date:
                    run_dist_end = e_date
                
                for p in MACRO_PHASES:
                    if task_id in p['tasks'] and s_date and e_date:
                        phase_times[p['name']].append((s_date, e_date, duration))
        
        # Estrazione tentativi e retry del task download_osm_network
        d_tries_info = get_download_task_tries(run_id)
        
        # Se include_fail è attivo E ci sono stati tentativi falliti:
        if include_fail:
            if d_tries_info["num_tries"] > 1:
                # 1. Aggiorna la durata del task download_osm_network con quella comprensiva dei fallimenti
                task_timings["download_osm_network"] = d_tries_info["wall_clock_duration_s"]
                
                # 2. Anticipa l'inizio del workflow all'avvio del primo tentativo fallito
                if d_tries_info["first_try_start"]:
                    if not first_start or d_tries_info["first_try_start"] < first_start:
                        first_start = d_tries_info["first_try_start"]
                    
                    # 3. Aggiorna l'intervallo temporale della macro-fase Prep. Rete & Mappa
                    phase_times["Prep. Rete & Mappa"] = [
                        (d_tries_info["first_try_start"], d_tries_info["winning_try_end"], d_tries_info["wall_clock_duration_s"])
                        if item[0] == s_date and item[1] == e_date else item
                        for item in phase_times.get("Prep. Rete & Mappa", [])
                    ]
                
                log(f"  [RETRY INCLUSO] {s_name:<18} (Run #{run['execution']}): {d_tries_info['num_tries']} tentativi | "
                    f"Falliti: {d_tries_info['failed_duration_s']:.1f}s | Successo: {d_tries_info['success_duration_s']:.1f}s | "
                    f"Totale download: {d_tries_info['wall_clock_duration_s']:.1f}s")
        
        # Calcolo Wall-Clock e durata fino a fine simulazione
        wall_clock = (last_end - first_start).total_seconds() if first_start and last_end else 0.0
        
        if first_start and run_dist_end:
            duration_until_run_dist = max(0.0, (run_dist_end - first_start).total_seconds())
        else:
            duration_until_run_dist = sum(task_timings.get(tid, 0.0) for tid in TASKS_UNTIL_SIMULATION)
        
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
            "Scenario": s_name,
            "Map": run['map'],
            "Cache": run.get('cache', SCENARIOS[s_name]['cache']),
            "Parts": run.get('parts', SCENARIOS[s_name]['parts']),
            "Config_Type": run.get('config_type', SCENARIOS[s_name]['config_type']),
            "Execution": run['execution'],
            "DAG_Run_ID": run_id,
            "Duration_Until_Run_Distributed_s": duration_until_run_dist,
            "Wall_Clock_s": wall_clock,
            "Download_Num_Tries": d_tries_info["num_tries"],
            "Download_Failed_Duration_s": d_tries_info["failed_duration_s"],
            "Download_Success_Duration_s": d_tries_info["success_duration_s"],
            "Download_Total_Duration_s": d_tries_info["wall_clock_duration_s"]
        }
        row.update(phase_durations)
        row.update(task_timings)
        extracted_rows.append(row)
        
        log(f"  [{r_idx:02d}/{len(successful_runs):02d}] {s_name:<18} | Fino a run_distributed: {duration_until_run_dist:6.1f}s | Wall-Clock: {wall_clock:6.1f}s")
        
    df = pd.DataFrame(extracted_rows)
    csv_name = "extracted_stats_fail.csv" if include_fail else "extracted_stats.csv"
    csv_path = os.path.join(run_dir, csv_name)
    df.to_csv(csv_path, index=False)
    log(f"Dataset statistiche salvato in: {csv_path} ({len(df)} righe)")
    
    print_summary_table(df, active_scenarios, include_fail=include_fail)
    return df

def print_summary_table(df, active_scenarios, include_fail=False):
    log_separator("=")
    mode_str = "INCLUSI TENTATIVI FALLITI DOWNLOAD (--fail)" if include_fail else "SOLO TENTATIVO RIUSCITO"
    log(f"TABELLA RIEPILOGATIVA MEDIE [{mode_str}] (IN SECONDI)")
    log_separator("-")
    header = f"{'Scenario':<20} | {'Fino a Fine Simulaz.':<22} | {'Wall-Clock Totale':<20} | {'Download OSM':<18} | {'N. Run':<6}"
    log(header)
    log_separator("-")
    
    for s_name in active_scenarios:
        sub = df[df['Scenario'] == s_name]
        if sub.empty:
            log(f"{s_name:<20} | {'N/A':<22} | {'N/A':<20} | {'N/A':<18} | 0")
            continue
        m_sim = sub['Duration_Until_Run_Distributed_s'].mean()
        s_sim = sub['Duration_Until_Run_Distributed_s'].std(ddof=1) if len(sub) > 1 else 0.0
        m_wc = sub['Wall_Clock_s'].mean()
        s_wc = sub['Wall_Clock_s'].std(ddof=1) if len(sub) > 1 else 0.0
        m_dl = sub['download_osm_network'].mean()
        s_dl = sub['download_osm_network'].std(ddof=1) if len(sub) > 1 else 0.0
        n_runs = len(sub)
        
        sim_str = f"{m_sim:.1f}s ± {s_sim:.1f}s"
        wc_str = f"{m_wc:.1f}s ± {s_wc:.1f}s"
        dl_str = f"{m_dl:.1f}s ± {s_dl:.1f}s"
        log(f"{s_name:<20} | {sim_str:<22} | {wc_str:<20} | {dl_str:<18} | {n_runs:<6}")
    log_separator("=")

# =============================================================================
# GENERAZIONE GRAFICI CON PARTIZIONI AFFIANCATE
# =============================================================================
def setup_plot_layout(active_scenarios):
    num_scenarios = len(active_scenarios)
    fig_w = max(8.5, num_scenarios * 1.85)
    labels = [SCENARIOS_LABELS.get(s, s) for s in active_scenarios]
    has_both_maps = ("Intera_NoCache_4" in active_scenarios) and ("Centro_NoCache_4" in active_scenarios)
    return fig_w, labels, has_both_maps

def apply_plot_dividers(ax, max_val, active_scenarios, has_both_maps):
    """ Applica linee divisorie coerenti con il raggruppamento per partizioni """
    if has_both_maps and len(active_scenarios) == 8:
        # Separatore netto principale tra Mappa Intera e Mappa Centro (tra x=3 e x=4)
        ax.axvline(x=3.5, color='black', linestyle='-', linewidth=2.2, alpha=0.85)
        
        # Separatori secondari tra 4 partizioni e 8 partizioni
        ax.axvline(x=1.5, color='gray', linestyle=':', linewidth=1.3, alpha=0.7)
        ax.axvline(x=5.5, color='gray', linestyle=':', linewidth=1.3, alpha=0.7)
        
    elif len(active_scenarios) == 4:
        # Singola mappa (es. solo Centro o solo Intera): separa 4 partizioni e 8 partizioni
        ax.axvline(x=1.5, color='black', linestyle='--', linewidth=1.8, alpha=0.75)
        ax.text(0.5, max_val * 1.11, "4 PARTIZIONI", ha='center', va='center', fontsize=11.5, fontweight='bold',
                bbox=dict(boxstyle="round,pad=0.3", fc="white", ec="gray", lw=1))
        ax.text(2.5, max_val * 1.11, "8 PARTIZIONI", ha='center', va='center', fontsize=11.5, fontweight='bold',
                bbox=dict(boxstyle="round,pad=0.3", fc="white", ec="gray", lw=1))

def plot_duration_until_run_distributed(df, output_dir, active_scenarios, include_fail=False):
    means, stds, bar_colors = [], [], []
    
    for s_name in active_scenarios:
        series = df[df['Scenario'] == s_name]['Duration_Until_Run_Distributed_s'].dropna()
        if not series.empty:
            means.append(float(series.mean()))
            stds.append(float(series.std(ddof=1)) if len(series) > 1 else 0.0)
        else:
            means.append(0.0)
            stds.append(0.0)
        
        cfg_type = SCENARIOS[s_name]["config_type"]
        bar_colors.append(CONFIG_COLORS.get(cfg_type, "#999"))
        
    fig_w, labels, has_both_maps = setup_plot_layout(active_scenarios)
    fig, ax = plt.subplots(figsize=(fig_w, 7.5))
    x_pos = np.arange(len(active_scenarios))
    
    bars = ax.bar(x_pos, means, yerr=stds, capsize=6, color=bar_colors, edgecolor='black', linewidth=1.2, alpha=0.88, width=0.55)
    
    max_val = max([m + (s if not np.isnan(s) else 0.0) for m, s in zip(means, stds)]) if means else 1.0
    for bar, mean_val, std_val in zip(bars, means, stds):
        if mean_val == 0.0: continue
        label_y = bar.get_height() + (std_val if not np.isnan(std_val) else 0.0) + (max_val * 0.02)
        std_str = f" ± {std_val:.1f}" if std_val > 0 else ""
        ax.text(bar.get_x() + bar.get_width() / 2.0, label_y, f"{mean_val:.1f}s{std_str}", ha='center', va='bottom', fontsize=10, fontweight='bold')
        
    sub_title = " (inclusi tentativi falliti download)" if include_fail else ""
    ax.set_title(f"Durata Complessiva Pipeline fino a Fine Simulazione (run_distributed){sub_title}", fontsize=14.5, fontweight='bold', pad=18)
    ax.set_ylabel("Durata (Secondi)", fontsize=12, fontweight='bold')
    ax.set_xticks(x_pos)
    ax.set_xticklabels(labels, fontsize=10.5, fontweight='medium')
    ax.set_ylim(0, max_val * 1.20 if max_val > 0 else 1.0)
    ax.grid(axis='y', linestyle='--', alpha=0.6)
    ax.set_axisbelow(True)
    
    apply_plot_dividers(ax, max_val, active_scenarios, has_both_maps)
    
    legend_elements = [
        Patch(facecolor=CONFIG_COLORS['NoCache_4'], edgecolor='black', label='4 partizioni - No Cache'),
        Patch(facecolor=CONFIG_COLORS['Cache_4'], edgecolor='black', label='4 partizioni - Con Cache'),
        Patch(facecolor=CONFIG_COLORS['NoCache_8'], edgecolor='black', label='8 partizioni - No Cache'),
        Patch(facecolor=CONFIG_COLORS['Cache_8'], edgecolor='black', label='8 partizioni - Con Cache'),
    ]
    ax.legend(handles=legend_elements, bbox_to_anchor=(1.01, 1), loc='upper left', frameon=True, fontsize=10)
    
    plt.tight_layout()
    plot_path = os.path.join(output_dir, "00_Durata_Fino_Run_Distributed.png")
    plt.savefig(plot_path, dpi=300)
    plt.close(fig)
    log(f"  [GRAFICO SALVATO] {plot_path}")

def plot_single_tasks(df, output_dir, active_scenarios, include_fail=False):
    meta_cols = [
        "Scenario", "Map", "Cache", "Parts", "Config_Type", "Execution",
        "DAG_Run_ID", "Duration_Until_Run_Distributed_s", "Wall_Clock_s",
        "Download_Num_Tries", "Download_Failed_Duration_s", "Download_Success_Duration_s", "Download_Total_Duration_s"
    ] + [f"Phase_{p['name']}" for p in MACRO_PHASES]
    task_cols = [c for c in df.columns if c not in meta_cols]
    columns_to_plot = task_cols + ["Duration_Until_Run_Distributed_s", "Wall_Clock_s"]
    
    fig_w, labels, has_both_maps = setup_plot_layout(active_scenarios)
    
    for idx, task_name in enumerate(columns_to_plot, 1):
        means, stds, bar_colors = [], [], []
        
        for s_name in active_scenarios:
            series = df[df['Scenario'] == s_name][task_name].dropna()
            if not series.empty:
                means.append(float(series.mean()))
                stds.append(float(series.std(ddof=1)) if len(series) > 1 else 0.0)
            else:
                means.append(0.0)
                stds.append(0.0)
            
            cfg_type = SCENARIOS[s_name]["config_type"]
            bar_colors.append(CONFIG_COLORS.get(cfg_type, "#999"))
            
        fig, ax = plt.subplots(figsize=(fig_w, 7))
        x_pos = np.arange(len(active_scenarios))
        
        bars = ax.bar(x_pos, means, yerr=stds, capsize=6, color=bar_colors, edgecolor='black', linewidth=1.2, alpha=0.88, width=0.55)
        
        max_val = max([m + (s if not np.isnan(s) else 0.0) for m, s in zip(means, stds)]) if means else 1.0
        for bar, mean_val, std_val in zip(bars, means, stds):
            if mean_val == 0.0: continue
            label_y = bar.get_height() + (std_val if not np.isnan(std_val) else 0.0) + (max_val * 0.02)
            std_str = f" ± {std_val:.1f}" if std_val > 0 else ""
            ax.text(bar.get_x() + bar.get_width() / 2.0, label_y, f"{mean_val:.1f}s{std_str}", ha='center', va='bottom', fontsize=10, fontweight='bold')
            
        if task_name == "Wall_Clock_s":
            title_label = "Durata Wall-Clock Totale Pipeline"
        elif task_name == "Duration_Until_Run_Distributed_s":
            title_label = "Durata complessiva fino a fine simulazione"
        elif task_name == "download_osm_network" and include_fail:
            title_label = "Task: download_osm_network (inclusi tentativi falliti)"
        else:
            title_label = f"Task: {task_name}"
            
        ax.set_title(f"{title_label}", fontsize=14.5, fontweight='bold', pad=15)
        ax.set_ylabel("Durata (Secondi)", fontsize=12, fontweight='bold')
        ax.set_xticks(x_pos)
        ax.set_xticklabels(labels, fontsize=10.5, fontweight='medium')
        ax.set_ylim(0, max_val * 1.20 if max_val > 0 else 1.0)
        ax.grid(axis='y', linestyle='--', alpha=0.6)
        ax.set_axisbelow(True)
        
        apply_plot_dividers(ax, max_val, active_scenarios, has_both_maps)
        
        plt.tight_layout()
        out_file = os.path.join(output_dir, f"{idx:02d}_{task_name}.png")
        plt.savefig(out_file, dpi=300)
        plt.close(fig)
        log(f"  [GRAFICO SALVATO] {out_file}")

def plot_macro_phases_stacked(df, output_dir, active_scenarios, include_fail=False):
    phase_cols = [f"Phase_{p['name']}" for p in MACRO_PHASES]
    avg_df = df.groupby('Scenario')[phase_cols].mean()
    avg_df = avg_df.reindex(active_scenarios).fillna(0.0)
    
    fig_w, labels, has_both_maps = setup_plot_layout(active_scenarios)
    fig, ax = plt.subplots(figsize=(fig_w, 8))
    bottom = np.zeros(len(active_scenarios))
    
    for p in MACRO_PHASES:
        p_name = p['name']
        col_name = f"Phase_{p_name}"
        values = avg_df[col_name].values
        
        bars = ax.bar(
            active_scenarios,
            values,
            bottom=bottom,
            label=p_name,
            color=p['color'],
            edgecolor='black',
            linewidth=1.1,
            width=0.55
        )
        
        for i, val in enumerate(values):
            tot = avg_df.loc[active_scenarios[i], phase_cols].sum()
            if tot > 0 and val > 0 and (val / tot) > 0.035:
                y_pos = bottom[i] + val / 2.0
                ax.text(
                    i, y_pos, f"{val:.1f}s",
                    ha='center', va='center',
                    fontsize=8.5, fontweight='bold',
                    color='white' if p_name != 'Overhead Airflow' else 'black'
                )
                
        bottom += values
        
    ax.set_ylabel('Durata Totale Reale (Secondi)', fontsize=12, fontweight='bold')
    sub_title = " (con tentativi falliti download)" if include_fail else ""
    ax.set_title(f'Ripartizione Durata Totale (Wall-Clock Reale) per Macro-Fasi{sub_title}', fontsize=15.5, fontweight='bold', pad=15)
    ax.set_xticks(np.arange(len(active_scenarios)))
    ax.set_xticklabels(labels, fontsize=10.5, fontweight='medium')
    ax.legend(title='Fasi Pipeline', bbox_to_anchor=(1.02, 1), loc='upper left', frameon=True)
    ax.grid(axis='y', linestyle='--', alpha=0.5)
    ax.set_axisbelow(True)
    
    max_tot = max(bottom) if len(bottom) > 0 else 1.0
    apply_plot_dividers(ax, max_tot, active_scenarios, has_both_maps)
    
    for i, _ in enumerate(active_scenarios):
        total_val = bottom[i]
        if total_val > 0:
            ax.text(i, total_val + (total_val * 0.015), f'Totale: {total_val:.1f}s', ha='center', va='bottom', fontsize=9.5, fontweight='bold')
            
    ax.set_ylim(0, max_tot * 1.18 if max_tot > 0 else 1.0)
    plt.tight_layout()
    plot_path = os.path.join(output_dir, "00_Pila_Durate_Totali_Stacked.png")
    plt.savefig(plot_path, dpi=300)
    plt.close(fig)
    log(f"  [GRAFICO SALVATO] {plot_path}")

# =============================================================================
# MAIN
# =============================================================================
def main():
    args = parse_args()
    active_scenarios = resolve_scenarios(args.filter_class)
    
    current_date = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_title = args.title if args.title else f"run_cache_parts_{args.executions}_{current_date}"
    run_dir = os.path.join("benchmarks_full", run_title)
    
    # Gestione cartella grafici (differenziata per filtro e per modalità --fail)
    subfolder = "plots"
    if args.filter_class:
        filter_tag = args.filter_class.lower().replace(",", "_").replace(" ", "")
        subfolder += f"_{filter_tag}"
    if args.include_fail:
        subfolder += "_fail"
        
    plots_dir = os.path.join(run_dir, subfolder)
    os.makedirs(plots_dir, exist_ok=True)
    
    log_separator("=")
    log("BENCHMARK SUMO (PARTIZIONI AFFIANCATE)")
    log(f"Cartella Benchmark:          {run_dir}")
    log(f"Cartella Grafici:            {plots_dir}")
    log(f"Inclusione Tentativi Falliti: {'SI (--fail ATTIVO)' if args.include_fail else 'NO (solo tentativi riusciti)'}")
    log(f"Filtro:                      {args.filter_class if args.filter_class else 'TUTTI GLI SCENARI'}")
    log(f"Scenari considerati ({len(active_scenarios)}):     {', '.join(active_scenarios)}")
    log(f"Modalità:                    {'SOLO ESTRAZIONE E GRAFICI' if args.skip_run else 'ESECUZIONE + ANALISI'}")
    log_separator("=")
    
    if not args.skip_run:
        execute_pipeline(args.executions, run_dir, active_scenarios, poll_interval=args.poll_interval)
        
    log("\n" + "=" * 50)
    log("AVVIO ESTRAZIONE STATISTICHE E GENERAZIONE GRAFICI")
    log("=" * 50)
    df = extract_data(run_dir, active_scenarios, include_fail=args.include_fail)
    if not df.empty:
        log("\nGenerazione grafici in corso...")
        plot_duration_until_run_distributed(df, plots_dir, active_scenarios, include_fail=args.include_fail)
        plot_macro_phases_stacked(df, plots_dir, active_scenarios, include_fail=args.include_fail)
        plot_single_tasks(df, plots_dir, active_scenarios, include_fail=args.include_fail)
        
        log_separator("=")
        log(f"TUTTO COMPLETATO CON SUCCESSO! Dati e grafici salvati in: {plots_dir}")
        log_separator("=")

if __name__ == '__main__':
    main()
