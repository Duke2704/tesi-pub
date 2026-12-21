#!/usr/bin/env python3
"""
Script: extract.py
Estrae le metriche temporali e statistiche dettagliate per ogni esecuzione di benchmark registrata da autoRun.py.

Calcolo Wall-Clock (Miglior scenario realistico con parallelismo):
- Calcola il tempo totale reale del DAG come (end_date - start_date).
- Rispetta nativamente l'esecuzione in parallelo dei task (senza sommare i tempi dei task paralleli).
- Sottrae esattamente il tempo impiegato dai tentativi falliti (retry), simulando lo scenario ottimale
  in cui ogni task ha successo al tentativo vincente senza penalità di errore.
"""

import os
import sys
import math
import json
import argparse
import requests
import numpy as np
import pandas as pd
from datetime import datetime

AIRFLOW_HOST = "localhost"
AIRFLOW_PORT = "8080"
BASE_URL = f"http://{AIRFLOW_HOST}:{AIRFLOW_PORT}/api/v1"
AUTH = ("airflow", "airflow")
DAG_ID = "sumo_workflow"

# Elenco logico dei task della pipeline
TASK_ORDER = [
    "download_osm_network",
    "compute_partitions",
    "build_sumo_network",
    "remove_u_turn",
    "generate_network_grid",
    "generate_taz_poly",
    "generate_taz",
    "generate_od_matrix",
    "generate_vtype",
    "generate_trips",
    "generate_sumo_configuration",
    "run_distributed_simulation",
    "choose_output_task",
    "plot_summary_plot",
    "plot_emission_chart",
    "plot_traffic_chart"
]

MAP_CONFIGURATIONS = [
    {
        "name": "Bologna Intera",
        "coords": [11.320299882778071, 44.474760540731765, 11.423708696254558, 44.50709301318147],
        "expected_area_km2": 29.51
    },
    {
        "name": "Centro Storico",
        "coords": [11.3273, 44.4839, 11.3598, 44.5062],
        "expected_area_km2": 6.41
    }
]
def parse_args():
    latest_candidates = [
        "/home/fdelduca/tesi/completo_mono/latest_benchmark_dir.txt",
        "/home/fdelduca/tesi/benchmarks/latest_benchmark_dir.txt",
        "/home/fdelduca/tesi/latest_benchmark_dir.txt"
    ]
    default_dir = "/home/fdelduca/tesi/completo_mono"
    for lf in latest_candidates:
        if os.path.exists(lf):
            try:
                with open(lf, "r") as f:
                    c = f.read().strip()
                    if c and os.path.exists(c):
                        default_dir = c
                        break
            except Exception:
                pass

    parser = argparse.ArgumentParser(description="Extract: Estrazione statistiche Airflow da benchmark_info.json")
    parser.add_argument("--dir", type=str, default=None, help=f"Cartella del benchmark contenente benchmark_info.json (default: {default_dir})")
    parser.add_argument("--json", type=str, default=None, help="Percorso diretto al file benchmark_info.json")
    parser.add_argument("--outdir", type=str, default=None, help="Cartella di output per CSV e Report (default: corrisponde alla directory del benchmark)")
    parser.add_argument("--runs", type=int, default=None, help="Override opzionale per numero run per mappa")
    args = parser.parse_args()
    return args, default_dir


def calculate_area_km2(coords):
    if not coords or len(coords) != 4:
        return 0.0
    min_lon, min_lat, max_lon, max_lat = coords
    lat_dist_km = (max_lat - min_lat) * 111.1329
    mean_lat_rad = math.radians((min_lat + max_lat) / 2.0)
    lon_dist_km = (max_lon - min_lon) * 111.320 * math.cos(mean_lat_rad)
    return round(lat_dist_km * lon_dist_km, 2)


def identify_map(coords, area_km2):
    if not coords or len(coords) != 4:
        return "Sconosciuta"
    for cfg in MAP_CONFIGURATIONS:
        cfg_coords = cfg["coords"]
        if all(abs(c1 - c2) < 0.001 for c1, c2 in zip(coords, cfg_coords)):
            return cfg["name"]
    if area_km2 < 2.0:
        return MAP_CONFIGURATIONS[0]["name"]
    elif area_km2 < 15.0:
        return MAP_CONFIGURATIONS[1]["name"]
    else:
        return MAP_CONFIGURATIONS[0]["name"]


def fetch_task_details_with_retry_inspection(dag_run_id):
    """
    Interroga le TaskInstances di una specifica DAG Run.
    Se un task ha try_number > 1 (retry):
    - Calcola la somma del tempo impiegato dai soli tentativi falliti.
    - Prende ESCLUSIVAMENTE la durata del tentativo vincente ('success').
    Restituisce (task_durations, retry_alerts, total_failed_duration).
    """
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances"
    task_durations = {}
    retry_alerts = []
    total_failed_duration = 0.0

    try:
        res = requests.get(url, auth=AUTH, timeout=15)
        if res.status_code != 200:
            return {}, [], 0.0
            
        data = res.json()
        tis = data.get("task_instances", [])

        for ti in tis:
            t_id = ti.get("task_id")
            try_num = ti.get("try_number", 1)
            duration = ti.get("duration")

            # Se ci sono stati più tentativi per questo task
            if try_num > 1:
                tries_url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances/{t_id}/tries"
                tries_res = requests.get(tries_url, auth=AUTH, timeout=10)
                if tries_res.status_code == 200:
                    tries_list = tries_res.json().get("task_instances", [])
                    successful_tries = [t for t in tries_list if t.get("state") == "success"]
                    failed_tries = [t for t in tries_list if t.get("state") in ("failed", "up_for_retry")]
                    
                    # Calcola il tempo perso nei tentativi falliti
                    failed_dur_task = 0.0
                    for ft in failed_tries:
                        f_dur = ft.get("duration")
                        if f_dur is not None:
                            failed_dur_task += f_dur
                        elif ft.get("start_date") and ft.get("end_date"):
                            try:
                                s_ft = datetime.fromisoformat(ft["start_date"].replace("Z", "+00:00"))
                                e_ft = datetime.fromisoformat(ft["end_date"].replace("Z", "+00:00"))
                                failed_dur_task += (e_ft - s_ft).total_seconds()
                            except:
                                pass
                    
                    total_failed_duration += failed_dur_task

                    if successful_tries:
                        succ_try = successful_tries[-1]
                        succ_dur = succ_try.get("duration")
                        if succ_dur is not None:
                            duration = succ_dur
                        elif succ_try.get("start_date") and succ_try.get("end_date"):
                            try:
                                s = datetime.fromisoformat(succ_try["start_date"].replace("Z", "+00:00"))
                                e = datetime.fromisoformat(succ_try["end_date"].replace("Z", "+00:00"))
                                duration = (e - s).total_seconds()
                            except:
                                pass
                                
                    retry_msg = f"{t_id}: {len(failed_tries)} fallimenti prima del successo (tempo perso nei retry: {failed_dur_task:.2f}s, tentativo vincente: {duration:.2f}s)"
                    retry_alerts.append(retry_msg)

            task_durations[t_id] = round(duration, 3) if duration is not None else 0.0

        return task_durations, retry_alerts, total_failed_duration

    except Exception as e:
        print(f"[WARN] Errore nell'ispezione task per {dag_run_id}: {e}")
        return {}, [], 0.0


def format_markdown_table(headers, rows):
    col_widths = [len(h) for h in headers]
    str_rows = []
    for r in rows:
        str_r = [str(cell) for cell in r]
        str_rows.append(str_r)
        for i, val in enumerate(str_r):
            if len(val) > col_widths[i]:
                col_widths[i] = len(val)
                
    header_line = "| " + " | ".join(h.ljust(col_widths[i]) for i, h in enumerate(headers)) + " |"
    sep_line = "| " + " | ".join("-" * col_widths[i] for i in range(len(headers))) + " |"
    
    data_lines = []
    for r in str_rows:
        row_str = "| " + " | ".join(val.ljust(col_widths[i]) for i, val in enumerate(r)) + " |"
        data_lines.append(row_str)
        
    return "\n".join([header_line, sep_line] + data_lines)


def main():
    args, default_dir = parse_args()
    
    # 1. Individuazione file benchmark_info.json
    bench_dir = args.dir
    if not bench_dir and args.outdir and os.path.exists(os.path.join(args.outdir, "benchmark_info.json")):
        bench_dir = args.outdir
    if not bench_dir:
        bench_dir = default_dir

    json_file = args.json
    if not json_file:
        if args.outdir and os.path.exists(os.path.join(args.outdir, "benchmark_info.json")):
            json_file = os.path.join(args.outdir, "benchmark_info.json")
        else:
            json_file = os.path.join(bench_dir, "benchmark_info.json")

    base_outdir = args.outdir if args.outdir else bench_dir
    os.makedirs(base_outdir, exist_ok=True)
    
    csv_output_file = os.path.join(base_outdir, "benchmark_stats.csv")
    md_output_file = os.path.join(base_outdir, "benchmark_report.md")

    print("=" * 95)
    print(f"ESTRAZIONE BENCHMARK DA BENCHMARK_INFO.JSON")
    print(f"File Metadati JSON:    {json_file}")
    print(f"Cartella Destinazione: {base_outdir}")
    print("=" * 95)

    if not os.path.exists(json_file):
        print(f"[ERROR] Impossibile trovare il file {json_file}!")
        print("Assicurati di aver eseguito prima `autoRun.py` o di specificare la cartella con `--dir <path>`.")
        sys.exit(1)

    with open(json_file, "r", encoding="utf-8") as f:
        meta_data = json.load(f)

    executed_runs = meta_data.get("executed_runs", [])
    runs_per_map_expected = meta_data.get("runs_per_map", args.runs if args.runs else 5)

    print(f"[OK] Letti {len(executed_runs)} DAG Run IDs da benchmark_info.json (Attesi: {runs_per_map_expected} per mappa)")

    # 2. Filtraggio e ispezione delle sole run registrate
    successful_runs = []
    failed_runs = []

    for r_entry in executed_runs:
        run_id = r_entry.get("dag_run_id")
        
        # Verifica lo stato reale su Airflow via REST API
        try:
            check_url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{run_id}"
            res = requests.get(check_url, auth=AUTH, timeout=10)
            if res.status_code == 200:
                r_json = res.json()
                live_state = r_json.get("state")
                r_entry["start_date"] = r_json.get("start_date")
                r_entry["end_date"] = r_json.get("end_date")
            else:
                live_state = r_entry.get("state", "unknown")
        except Exception:
            live_state = r_entry.get("state", "unknown")

        if live_state == "success":
            r_entry["state"] = "success"
            successful_runs.append(r_entry)
        else:
            r_entry["state"] = live_state
            failed_runs.append(r_entry)

    print(f"[FILTRO] Run con successo: {len(successful_runs)} / {len(executed_runs)}")
    if failed_runs:
        print(f"[WARN] Rilevate {len(failed_runs)} run fallite/incomplete nel benchmark che verranno ESCLUSE:")
        for fr in failed_runs:
            print(f"       - ID: {fr['dag_run_id']} | Mappa: {fr.get('map')} | Stato: {fr.get('state')}")

    if not successful_runs:
        print("[ERROR] Nessuna run valida/completata con successo nel file JSON.")
        sys.exit(1)

    # 3. Estrazione dati task e calcolo Wall-Clock (End - Start - Retry Penalty)
    extracted_rows = []
    all_retries_detected = []
    samples_per_map = {cfg["name"]: 0 for cfg in MAP_CONFIGURATIONS}

    print("\nEstrazione metriche e analisi tentativi:")
    for idx, run in enumerate(successful_runs, 1):
        run_id = run["dag_run_id"]
        coords = run.get("coords", [])
        area_km2 = run.get("area_km2", calculate_area_km2(coords))
        map_name = run.get("map") or identify_map(coords, area_km2)
        
        if map_name in samples_per_map:
            samples_per_map[map_name] += 1

        # Calcolo durata totale reale (End - Start) del DAG
        raw_wall_clock = 0.0
        start_date_str = run.get("start_date")
        end_date_str = run.get("end_date")
        if start_date_str and end_date_str:
            try:
                s_dt = datetime.fromisoformat(start_date_str.replace("Z", "+00:00"))
                e_dt = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
                raw_wall_clock = (e_dt - s_dt).total_seconds()
            except Exception:
                raw_wall_clock = 0.0

        # Ispezione tentativi (durata vincente dei singoli task + tempo perso nei retry)
        task_timings, retry_alerts, total_failed_duration = fetch_task_details_with_retry_inspection(run_id)
        
        # Calcolo del Wall-Clock nel miglior scenario realistico:
        # (DAG End - DAG Start) - Tempo perso nei tentativi falliti
        # Rispetta il parallelismo effettivo ed elimina le penalità dei retry!
        wall_clock = round(max(0.0, raw_wall_clock - total_failed_duration), 3)
        
        retry_str = "; ".join(retry_alerts) if retry_alerts else "Nessuno"
        if retry_alerts:
            for alert in retry_alerts:
                all_retries_detected.append(f"Run {run_id[:26]}: {alert}")

        row = {
            "Run_Index": idx,
            "DAG_Run_ID": run_id,
            "Mappa": map_name,
            "Area_km2": area_km2,
            "Wall_Clock_Duration_s": wall_clock,
            "Retry_Alerts": retry_str
        }
        for task in TASK_ORDER:
            row[task] = task_timings.get(task, 0.0)
            
        extracted_rows.append(row)
        print(f"  [{idx:02d}/{len(successful_runs)}] {map_name} ({area_km2} km²) | Wall-Clock (End-Start - Retry): {wall_clock:.2f}s (Raw: {raw_wall_clock:.2f}s, Falliti: -{total_failed_duration:.2f}s) | Retry: {retry_str}")

    df = pd.DataFrame(extracted_rows)
    df.to_csv(csv_output_file, index=False)
    print(f"\n[OK] CSV esportato con successo in: {csv_output_file}")

    # 4. Generazione Report Markdown
    report_lines = []
    report_lines.append(f"# Benchmark Report: Statistiche Prestazionali Pipeline SUMO")
    report_lines.append(f"*Data Estrazione:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    report_lines.append(f"*File Metadati:* `{json_file}`")
    report_lines.append(f"*Metodologia Durata Totale:* `(DAG End - DAG Start) - Durata Tentativi Falliti` (Preserva parallelismo e neutralizza retry)")
    report_lines.append(f"*Esecuzioni Registrate:* {len(executed_runs)} | *Valide:* {len(df)} run completate\n")

    # Sezione 1: Conteggio Campioni Usabili per Mappa
    report_lines.append("## 1. Conteggio Campioni Effettivamente Usabili per Mappa")
    headers_samples = ["Mappa", "Campioni Validi (Usabili)", "Run Attese", "Percentuale Validità"]
    rows_samples = []
    for cfg in MAP_CONFIGURATIONS:
        m = cfg["name"]
        valid_cnt = samples_per_map.get(m, 0)
        pct = f"{(valid_cnt / runs_per_map_expected) * 100:.1f}%" if runs_per_map_expected > 0 else "N/A"
        rows_samples.append([m, str(valid_cnt), str(runs_per_map_expected), pct])
    report_lines.append(format_markdown_table(headers_samples, rows_samples))
    report_lines.append("\n")

    # Sezione 2: Segnalazione Retry e Task Ripetuti
    report_lines.append("## 2. Segnalazione Retry e Task Falliti prima del Successo")
    if all_retries_detected:
        report_lines.append("> ⚠️ **Attenzione**: Sono stati rilevati i seguenti tentativi ripetuti (il calcolo statistico tiene conto solo della durata del tentativo finale andato a buon fine, e la durata complessiva sottrae il tempo perso nei retry):\n")
        for r_entry in all_retries_detected:
            report_lines.append(f"- {r_entry}")
    else:
        report_lines.append("✅ **Nessun retry rilevato**: tutti i task sono andati a buon fine al primo tentativo.")
    report_lines.append("\n")

    # Sezione 3: Sintesi Globale per Mappa
    report_lines.append("## 3. Sintesi Durata Totale Pipeline (Wall-Clock)")
    agg_global = df.groupby("Mappa")["Wall_Clock_Duration_s"].agg(
        Run="count",
        Media_s="mean",
        StdDev_s=lambda x: x.std(ddof=1) if len(x) > 1 else 0.0,
        Min_s="min",
        Mediana_s="median",
        Max_s="max"
    ).reset_index()
    
    headers_g = ["Mappa", "N. Run", "Media (s)", "Std Dev (s)", "Min (s)", "Mediana (s)", "Max (s)"]
    rows_g = []
    for _, r in agg_global.iterrows():
        rows_g.append([
            r["Mappa"],
            int(r["Run"]),
            f"{r['Media_s']:.3f}",
            f"{r['StdDev_s']:.3f}",
            f"{r['Min_s']:.3f}",
            f"{r['Mediana_s']:.3f}",
            f"{r['Max_s']:.3f}"
        ])
    report_lines.append(format_markdown_table(headers_g, rows_g))
    report_lines.append("\n")

    # Sezione 4: Dettaglio per Task (Media e Deviazione Standard)
    report_lines.append("## 4. Durata Media e Deviazione Standard per Singolo Task (Secondi)")
    agg_tasks_mean = df.groupby("Mappa")[TASK_ORDER].mean()
    agg_tasks_std = df.groupby("Mappa")[TASK_ORDER].agg(lambda x: x.std(ddof=1) if len(x) > 1 else 0.0)

    headers_t = ["Task"] + [f"{m} (s)" for m in agg_tasks_mean.index]
    rows_t = []
    for task in TASK_ORDER:
        row_t = [task]
        for m in agg_tasks_mean.index:
            mean_val = agg_tasks_mean.loc[m, task]
            std_val = agg_tasks_std.loc[m, task]
            std_str = f" ± {std_val:.2f}" if not np.isnan(std_val) and std_val > 0 else ""
            row_t.append(f"{mean_val:.2f}{std_str}")
        rows_t.append(row_t)
    report_lines.append(format_markdown_table(headers_t, rows_t))
    report_lines.append("\n")

    report_content = "\n".join(report_lines)
    with open(md_output_file, "w", encoding="utf-8") as f:
        f.write(report_content)
    print(f"[OK] Report Markdown esportato con successo in: {md_output_file}")

    print("\n" + "=" * 95)
    print("CAMPIONI USABILI PER STATISTICA:")
    for cfg in MAP_CONFIGURATIONS:
        m = cfg["name"]
        print(f"  • {m}: {samples_per_map.get(m, 0)}/{runs_per_map_expected} run valide")
    if all_retries_detected:
        print(f"\n⚠️  RETRY SEGNALATI: {len(all_retries_detected)} task hanno avuto retry prima del successo.")
    print("=" * 95)


if __name__ == "__main__":
    main()
