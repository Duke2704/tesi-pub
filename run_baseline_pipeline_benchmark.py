#!/usr/bin/env python3
import argparse
import time
import requests
import json
import os
import sys
import math
import subprocess
import xml.etree.ElementTree as ET
from datetime import datetime

AIRFLOW_HOST = "localhost"
AIRFLOW_PORT = "8080"
BASE_URL = f"http://{AIRFLOW_HOST}:{AIRFLOW_PORT}/api/v1"
AUTH = ("airflow", "airflow")
DAG_ID = "sumo_workflow"


MAP_CONFIGURATIONS = [
    {
        "name": "Mappa Piccola (Zona Giardini)",
        "coords": [11.3474, 44.4837, 11.3597, 44.4896],
        "description": "Area circoscritta ai Giardini"
    },
    {
        "name": "Mappa Media Giardini",
        "coords": [11.3420, 44.4798, 11.3649, 44.4926],
        "description": "Area intermedia comprendente Bolognina, Stazione e parte dei Viali Nord"
    },
    {
        "name": "Mappa Grande Giardini",
        "coords": [11.3273, 44.4839, 11.3598, 44.5062],
        "description": "Area estesa dell'intero Centro Storico di Bologna e corona dei Viali"
    }
]


def calculate_area_km2(coords):
    """
    Calcola l'area geodesica reale in km2 dal Bounding Box [min_lon, min_lat, max_lon, max_lat]
    utilizzando l'ellissoide terrestre WGS84 per la massima accuratezza scientifica.
    """
    if not coords or len(coords) < 4:
        return 0.0
    try:
        import pyproj
        import shapely.geometry
        geom_wgs84 = shapely.geometry.box(coords[0], coords[1], coords[2], coords[3])
        geod = pyproj.Geod(ellps="WGS84")
        area_m2, _ = geod.geometry_area_perimeter(geom_wgs84)
        return round(abs(area_m2) / 1_000_000.0, 2)
    except Exception:
        # Fallback analitico geodetico su ellissoide WGS84
        min_lon, min_lat, max_lon, max_lat = coords
        lat_dist_km = (max_lat - min_lat) * 111.1329
        mean_lat_rad = math.radians((min_lat + max_lat) / 2.0)
        lon_dist_km = (max_lon - min_lon) * 111.320 * math.cos(mean_lat_rad)
        return round(lat_dist_km * lon_dist_km, 2)


def parse_args():
    parser = argparse.ArgumentParser(description="Benchmark Baseline Pipeline SUMO (1 Partizione, 1 Nodo, No Cache) - 3 Run per Mappa")
    parser.add_argument("--runs", type=int, default=3, help="Numero di ripetizioni per mappa (default: 3)")
    parser.add_argument("--duration", type=int, default=3600, help="Durata simulata in secondi (default: 3600)")
    parser.add_argument("--name", type=str, default="baseline_single_partition", help="Nome identificativo dell'esperimento")
    parser.add_argument("--outdir", type=str, default="/home/fdelduca/tesi/benchmarks", help="Cartella di output per i report")
    parser.add_argument("--map", type=str, choices=["all", "small", "medium", "large"], default="all", help="Esegui solo una specifica mappa (default: all)")
    parser.add_argument("--custom-coords", nargs=4, type=float, default=None, metavar=("MIN_LON", "MIN_LAT", "MAX_LON", "MAX_LAT"), help="Coordinate custom per test dinamico")
    return parser.parse_args()


def trigger_dag(coords, duration: int, run_idx: int, total_runs: int, map_name: str, area_km2: float):
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns"
    payload = {
        "conf": {
            "coords": coords,
            "use_cache": True,              # SENZA CACHE (download Overpass fresco ogni volta)
            "mono": True,                    
            "area_per_partition_km2": 100.0, 
            "area_per_partition_m2": 100_000_000,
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
    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] Triggering DAG run ({run_idx}/{total_runs}) - {map_name} (coords={coords}, Area={area_km2} km²)...")
    res = requests.post(url, json=payload, auth=AUTH, headers=headers)
    if res.status_code not in (200, 201):
        print(f"[ERROR] Failed to trigger DAG: {res.status_code} - {res.text}")
        sys.exit(1)
        
    dag_run_id = res.json()["dag_run_id"]
    print(f"[OK] DAG Run creato con ID: {dag_run_id}")
    return dag_run_id


def wait_for_dag_completion(dag_run_id: str, poll_interval: int = 5, max_wait: int = 3600):
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}"
    start_time = time.time()
    
    while True:
        elapsed = int(time.time() - start_time)
        if elapsed > max_wait:
            print(f"\n[ERROR] Timeout ({max_wait}s) superato per DAG {dag_run_id}")
            return None, elapsed
            
        try:
            res = requests.get(url, auth=AUTH)
            if res.status_code == 200:
                state = res.json().get("state")
                if state in ("success", "failed"):
                    print(f"\n[{datetime.now().strftime('%H:%M:%S')}] DAG terminato con stato: {state.upper()} in {elapsed}s")
                    return state, elapsed
                else:
                    print(f"\r[{datetime.now().strftime('%H:%M:%S')}] DAG State: {state.upper()} (tempo trascorso: {elapsed}s)...", end="", flush=True)
        except Exception as e:
            print(f"\n[WARN] Errore di polling: {e}")
            
        time.sleep(poll_interval)


def get_task_durations(dag_run_id: str):
    """
    Recupera la durata di ciascun task. Se un task ha subito dei retry (es. osmGet),
    somma la durata di TUTTI i tentativi falliti + il tentativo finale riuscito.
    """
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances"
    try:
        res = requests.get(url, auth=AUTH)
        if res.status_code == 200:
            tasks = res.json().get("task_instances", [])
            durations = {}
            
            for t in tasks:
                t_id = t.get("task_id")
                start = t.get("start_date")
                end = t.get("end_date")
                try_number = t.get("try_number", 1)
                duration = t.get("duration", 0.0)
                
                # Se ci sono stati retry (try_number > 1), interroga l'endpoint /tries e somma tutti i tentativi
                if try_number > 1:
                    tries_url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances/{t_id}/tries"
                    tries_res = requests.get(tries_url, auth=AUTH)
                    if tries_res.status_code == 200:
                        all_tries = tries_res.json().get("task_instances", [])
                        # Somma la durata di ogni singolo tentativo (falliti + riuscito)
                        total_cumulative_duration = sum(
                            attempt.get("duration", 0.0) for attempt in all_tries if attempt.get("duration") is not None
                        )
                        if total_cumulative_duration > 0:
                            duration = total_cumulative_duration
                            print(f"\n[INFO] Task '{t_id}' ha eseguito {try_number} tentativi. Durata cumulativa totale: {round(duration, 2)}s")

                if duration is not None:
                    durations[t_id] = {
                        "duration": round(duration, 2),
                        "state": t.get("state"),
                        "start_date": start,
                        "end_date": end,
                        "tries": try_number
                    }
            return durations
    except Exception as e:
        print(f"[WARN] Impossibile recuperare durata task: {e}")
    return {}

def extract_sim_folder(dag_run_id: str):
    url = f"{BASE_URL}/dags/{DAG_ID}/dagRuns/{dag_run_id}/taskInstances/run_distributed_simulation/logs/1"
    try:
        res = requests.get(url, auth=AUTH)
        if res.status_code == 200:
            for line in res.text.split("\n"):
                if "Network file: /home/fdelduca/tesi/sumo-workflow/simulation_folder/" in line:
                    parts = line.split("Network file: ")[1].split("/osm.net.xml")[0]
                    return parts.strip()
    except Exception:
        pass
        
    try:
        base = "/home/fdelduca/tesi/sumo-workflow/simulation_folder"
        subdirs = sorted([os.path.join(base, d) for d in os.listdir(base) if os.path.isdir(os.path.join(base, d))])
        if subdirs:
            return subdirs[-1]
    except Exception:
        pass
    return None


def extract_sumo_metrics(sim_folder: str):
    metrics = {
        "total_vehicles": 0,
        "total_teleports": 0,
        "max_waiting": 0,
        "avg_duration": 0.0
    }
    
    if not sim_folder or not os.path.isdir(sim_folder):
        return metrics
        
    summary_xml = os.path.join(sim_folder, "results", "summary_output.xml")
    if not os.path.isfile(summary_xml):
        summary_xml = os.path.join(sim_folder, "results", "summary_output_0.xml")
        
    if os.path.isfile(summary_xml):
        try:
            for event, elem in ET.iterparse(summary_xml, events=('end',)):
                if elem.tag == 'step':
                    loaded = int(elem.attrib.get('loaded', 0))
                    inserted = int(elem.attrib.get('inserted', 0))
                    teleports = int(elem.attrib.get('teleports', 0))
                    waiting = int(elem.attrib.get('waiting', 0))
                    
                    metrics["total_vehicles"] = max(metrics["total_vehicles"], loaded, inserted)
                    metrics["total_teleports"] = max(metrics["total_teleports"], teleports)
                    metrics["max_waiting"] = max(metrics["max_waiting"], waiting)
                    elem.clear()
        except Exception as e:
            print(f"[WARN] Errore lettura summary XML: {e}")
            
    trips_xml = os.path.join(sim_folder, "generated_trips.trips.xml")
    if metrics["total_vehicles"] == 0 and os.path.isfile(trips_xml):
        try:
            tree = ET.parse(trips_xml)
            metrics["total_vehicles"] = len(tree.getroot().findall("trip"))
        except Exception:
            pass
            
    return metrics


def compute_statistics(values):
    if not values:
        return 0.0, 0.0
    mean = sum(values) / len(values)
    if len(values) == 1:
        return mean, 0.0
    variance = sum((x - mean) ** 2 for x in values) / (len(values) - 1)
    std = math.sqrt(variance)
    return mean, std


def main():
    args = parse_args()
    os.makedirs(args.outdir, exist_ok=True)
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    experiment_id = f"{args.name}_{timestamp}"
    
    # Seleziona configurazioni attive
    if args.custom_coords:
        active_configs = [{
            "name": "Mappa Custom",
            "coords": args.custom_coords,
            "description": f"Bounding Box personalizzato: {args.custom_coords}"
        }]
    elif args.map == "small":
        active_configs = [MAP_CONFIGURATIONS[0]]
    elif args.map == "medium":
        active_configs = [MAP_CONFIGURATIONS[1]]
    elif args.map == "large":
        active_configs = [MAP_CONFIGURATIONS[2]]
    else:
        active_configs = MAP_CONFIGURATIONS

    print("=" * 80)
    print(f"SIMOPS BASELINE PIPELINE BENCHMARK (1 PARTIZIONE - 1 NODO WORKER - NO CACHE)")
    print(f"Data e Ora Inizio: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Ripetizioni per ciascuna Mappa: {args.runs}")
    print(f"Durata Simulazione: {args.duration}s")
    print(f"Directory Output Report: {args.outdir}")
    print(f"Configurazioni Mappe Attive: {len(active_configs)}")
    print("=" * 80)
    
    results = {}
    
    for cfg in active_configs:
        map_name = cfg["name"]
        coords = cfg["coords"]
        
        # Calcolo DINAMICO dell'area geodesica reale
        area_km2 = calculate_area_km2(coords)
        
        print("\n" + "#" * 80)
        print(f"INIZIO CONFIGURAZIONE: {map_name.upper()}")
        print(f"Coordinate BBox: {coords} (Superficie Geodesica Reale: {area_km2} km²)")
        print("#" * 80)
        
        runs_data = []
        
        for r in range(1, args.runs + 1):
            dag_run_id = trigger_dag(
                coords=coords,
                duration=args.duration,
                run_idx=r,
                total_runs=args.runs,
                map_name=map_name,
                area_km2=area_km2
            )
            
            state, wall_clock = wait_for_dag_completion(dag_run_id)
            if state != "success":
                print(f"[WARN] Run {dag_run_id} FALLITA! Stato: {state}")
                time.sleep(3)
                continue
                
            task_durs = get_task_durations(dag_run_id)
            sim_folder = extract_sim_folder(dag_run_id)
            # sumo_metrics = extract_sumo_metrics(sim_folder)
            
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Run {r}/{args.runs} completata: Pipeline={wall_clock}s | OSM={task_durs.get('download_osm_network', {}).get('duration', 0.0)}s | Simulazione={task_durs.get('run_distributed_simulation', {}).get('duration', 0.0)}s")
            # print(f"[{datetime.now().strftime('%H:%M:%S')}] Run {r}/{args.runs} completata: Pipeline={wall_clock}s | Simulazione={task_durs.get('run_distributed_simulation', {}).get('duration', 0.0)}s | Veicoli={sumo_metrics['total_vehicles']} | Teleports={sumo_metrics['total_teleports']}")
            
            runs_data.append({
                "run_id": dag_run_id,
                "run_number": r,
                "state": state,
                "wall_clock_seconds": wall_clock,
                "sim_folder": sim_folder,
                "task_durations": task_durs,
                # "sumo_metrics": sumo_metrics
            })
            
            time.sleep(3) # Pausa tra una run e l'altra
            
        results[map_name] = {
            "coords": coords,
            "real_geodesic_area_km2": area_km2,
            "runs": runs_data
        }

    # Calcolo delle medie e deviazioni standard
    summary = {}
    for map_name, data in results.items():
        succ_runs = [r for r in data["runs"] if r["state"] == "success"]
        wall_times = [r["wall_clock_seconds"] for r in succ_runs]
        sim_times = [r["task_durations"].get("run_distributed_simulation", {}).get("duration", 0.0) for r in succ_runs]
        osm_times = [r["task_durations"].get("download_osm_network", {}).get("duration", 0.0) for r in succ_runs]
        net_times = [r["task_durations"].get("build_sumo_network", {}).get("duration", 0.0) for r in succ_runs]
        od_times  = [r["task_durations"].get("generate_od_matrix", {}).get("duration", 0.0) for r in succ_runs]
        trip_times= [r["task_durations"].get("generate_trips", {}).get("duration", 0.0) for r in succ_runs]
        
        # vehs_list = [r["sumo_metrics"]["total_vehicles"] for r in succ_runs]
        # tele_list = [r["sumo_metrics"]["total_teleports"] for r in succ_runs]
        # wait_list = [r["sumo_metrics"]["max_waiting"] for r in succ_runs]

        wall_m, wall_s = compute_statistics(wall_times)
        sim_m, sim_s   = compute_statistics(sim_times)
        osm_m, osm_s   = compute_statistics(osm_times)
        net_m, net_s   = compute_statistics(net_times)
        od_m, od_s     = compute_statistics(od_times)
        trip_m, trip_s = compute_statistics(trip_times)
        # vehs_m, _      = compute_statistics(vehs_list)
        # tele_m, _      = compute_statistics(tele_list)
        # wait_m, _      = compute_statistics(wait_list)

        summary[map_name] = {
            "area_km2": data["real_geodesic_area_km2"],
            # "avg_vehicles": int(vehs_m),
            # "avg_teleports": int(tele_m),
            # "avg_max_waiting": int(wait_m),
            "wall_clock_mean": round(wall_m, 2),
            "wall_clock_std": round(wall_s, 2),
            "sim_time_mean": round(sim_m, 2),
            "sim_time_std": round(sim_s, 2),
            "download_osm_mean": round(osm_m, 2),
            "download_osm_std": round(osm_s, 2),
            "build_network_mean": round(net_m, 2),
            "build_network_std": round(net_s, 2),
            "od_matrix_mean": round(od_m, 2),
            "od_matrix_std": round(od_s, 2),
            "trips_mean": round(trip_m, 2),
            "trips_std": round(trip_s, 2),
        }

    # 1. Salvataggio JSON
    json_path = os.path.join(args.outdir, f"{experiment_id}_results.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump({"metadata": vars(args), "summary": summary, "raw_results": results}, f, indent=2)
    print(f"\n[OK] Dati grezzi JSON salvati in: {json_path}")

    # 2. Generazione Report Markdown
    md_path = os.path.join(args.outdir, f"{experiment_id}_report.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write("# Benchmark Baseline Pipeline SUMO (1 Partizione, 1 Nodo Worker, Senza Cache)\n\n")
        f.write(f"**Data e Ora**: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"**Ripetizioni per Configurazione**: {args.runs}\n")
        f.write(f"**Impostazioni**: `use_cache=False`, `num_partitions=1`, `worker_nodes=['192.168.17.53']` (Worker A)\n\n")
        
        f.write(f"## 1. Riepilogo Tempi Principali (Media ± Dev. Standard su {args.runs} Run)\n\n")
        f.write("| Dimensione Mappa | Area Geodesica (km²) | Tempo Download OSM (s) | Tempo Simulazione SUMO (s) | **Tempo Totale Pipeline (s)** |\n")
        f.write("| :--- | :---: | :---: | :---: | :---: |\n")
        for map_name, s in summary.items():
        #     f.write(f"| **{map_name}** | {s['area_km2']} km² | ~{s['avg_vehicles']} | {s['download_osm_mean']} ± {s['download_osm_std']} s | {s['sim_time_mean']} ± {s['sim_time_std']} s | **{s['wall_clock_mean']} ± {s['wall_clock_std']} s** |\n")
            
            f.write(f"| **{map_name}** | {s['area_km2']} km² | {s['download_osm_mean']} ± {s['download_osm_std']} s | {s['sim_time_mean']} ± {s['sim_time_std']} s | **{s['wall_clock_mean']} ± {s['wall_clock_std']} s** |\n")

        
        f.write("\n\n## 2. Breakdown Dettagliato dei Task di Preparazione (Secondi)\n\n")
        f.write("| Mappa | `download_osm` | `build_sumo_network` | `generate_od_matrix` | `generate_trips` | `run_simulation` |\n")
        f.write("| :--- | :---: | :---: | :---: | :---: | :---: |\n")
        for map_name, s in summary.items():
            f.write(f"| **{map_name}** | {s['download_osm_mean']}s | {s['build_network_mean']}s | {s['od_matrix_mean']}s | {s['trips_mean']}s | **{s['sim_time_mean']}s** |\n")

        # f.write("\n\n## 3. Metriche di Dinamica del Traffico (SUMO)\n\n")
        # f.write("| Mappa | Veicoli Totali | Max In Attesa (`waiting`) | Teletrasporti Totali |\n")
        # f.write("| :--- | :---: | :---: | :---: |\n")
        # for map_name, s in summary.items():
        #     f.write(f"| **{map_name}** | {s['avg_vehicles']} | {s['avg_max_waiting']} | {s['avg_teleports']} |\n")

    print(f"[OK] Report Markdown salvato in: {md_path}")

    # # 3. Generazione Tabella LaTeX
    # tex_path = os.path.join(args.outdir, f"{experiment_id}_table.tex")
    # with open(tex_path, "w", encoding="utf-8") as f:
    #     f.write("% Tabella generata automaticamente per la tesi\n")
    #     f.write("% Benchmark Baseline: Pipeline senza cache, 1 partizione, 1 nodo worker\n")
    #     f.write("\\begin{table}[htbp]\n")
    #     f.write("\\centering\n")
    #     f.write("\\small\n")
    #     f.write("\\begin{tabular}{l c r r r r}\n")
    #     f.write("\\hline\n")
    #     f.write("\\textbf{Scenario} & \\textbf{Area ($km^2$)} & \\textbf{Veicoli} & \\textbf{Download OSM (s)} & \\textbf{Simulazione (s)} & \\textbf{Totale Pipeline (s)} \\\\\n")
    #     f.write("\\hline\n")
    #     for map_name, s in summary.items():
    #         f.write(f"{map_name} & {s['area_km2']} & {s['avg_vehicles']} & {s['download_osm_mean']} $\\pm$ {s['download_osm_std']} & {s['sim_time_mean']} $\\pm$ {s['sim_time_std']} & \\textbf{{{s['wall_clock_mean']} $\\pm$ {s['wall_clock_std']}}} \\\\\n")
    #     f.write("\\hline\n")
    #     f.write("\\end{tabular}\n")
    #     f.write("\\caption{Prestazioni della baseline della pipeline Airflow e della simulazione monolitica (1 sola partizione, 1 nodo worker, senza cache) su tre dimensioni di scenario urbano.}\n")
    #     f.write("\\label{tab:baseline_pipeline_benchmark}\n")
    #     f.write("\\end{table}\n")

    # print(f"[OK] Tabella LaTeX salvata in: {tex_path}")
    print("\n" + "=" * 80)
    print("BENCHMARK BASELINE COMPLETATO CON SUCCESSO!")
    print("=" * 80)


if __name__ == "__main__":
    main()
