import os
import shutil
import subprocess
import logging
from airflow.decorators import task
from task.utils import sumolib, SUMO_HOME

def _run_duarouter(output_dir, network_file, taz_file, trips_file, target_route_file, vtype_file):
    """Routing classico con duarouter"""
    duarouter = sumolib.checkBinary('duarouter', None)
    opts = [
        duarouter,
        "-n", network_file,
        "-r", trips_file,
        "-o", target_route_file,
        "--ignore-errors",
        "--repair",                     # Ripara partenze/arrivi imperfetti invece di eliminarli
        "--remove-loops",              # Rimuove cappi e anelli inutili nelle intersezioni
        "--weights.random-factor", "1.15", # Disperde realisticamente il traffico su strade parallele
        "--routing-algorithm", "astar" # Algoritmo di calcolo cammini minimi più veloce
    ]
    if os.path.exists(taz_file) and os.path.exists(vtype_file):
        additional_files = f"{taz_file},{vtype_file}"
        opts += ["--additional-files", additional_files, "--with-taz"]

    logging.info(f"[ROUTING] Esecuzione classica duarouter: {' '.join(opts)}")
    subprocess.check_call(opts, cwd=output_dir)


def _run_dua_iterate(output_dir, network_file, taz_file, trips_file, vtype_file, target_route_file, iterations=30, duration=3600):
    """Routing iterativo dinamico"""
    dua_iterate_script = os.path.join(SUMO_HOME, "tools", "assign", "duaIterate.py")
    last_step = max(0, iterations - 1)
    
    opts = [
        "python3", dua_iterate_script,
        "-n", network_file,
        "-t", trips_file,
        "-+", vtype_file,
        "-e", str(duration),
        "-l", str(last_step),
        "--continue-on-unbuild",
        "--clean-alt",                          # Evita di saturare il disco
        "--convergence-iterations", "3",        # Stop anticipato se converge 
        "--max-convergence-deviation", "0.01",
        "--time-to-teleport", "60"             # Velocizza gli sblocchi in coda
    ]

    if os.path.exists(taz_file):
        opts += ["-D", taz_file]

    logging.info(f"[ROUTING] Esecuzione duaIterate ({iterations} iterazioni, duration {duration}s): {' '.join(opts)}")
    subprocess.check_call(opts, cwd=output_dir)
    
    # Individua dinamicamente la cartella numerica più alta generata (es. '003' o '004')
    iter_dirs = sorted([d for d in os.listdir(output_dir) if d.isdigit() and len(d) == 3])
    
    if iter_dirs:
        last_iter = iter_dirs[-1]
        last_dir = os.path.join(output_dir, last_iter)
        
        # Cerca il file .rou.xml (escludendo .rou.alt.xml) nell'ultima iterazione
        rou_files = [f for f in os.listdir(last_dir) if f.endswith(".rou.xml") and not f.endswith(".rou.alt.xml")]
        if rou_files:
            source_dua_file = os.path.join(last_dir, rou_files[0])
            shutil.copyfile(source_dua_file, target_route_file)
            logging.info(f"[ROUTING] Successo DUA: copiato {source_dua_file} -> {target_route_file}")

            for d in iter_dirs:
                shutil.rmtree(os.path.join(output_dir, d), ignore_errors=True)

            return

    
    # Fallback su duarouter se non è stato possibile individuare il file generato
    logging.warning("[ROUTING] Output DUA non trovato tra le iterazioni, fallback su duarouter")
    _run_duarouter(output_dir, network_file, taz_file, trips_file, target_route_file)


@task(task_id="generate_trips", multiple_outputs=True, params={"random": True, "scale": 1.0})
def generate_trips(output_dir=None, network_files=None, traffic_files=None, **kwargs):
    """
    Questo task genera i viaggi (trips) e le rotte (routes) per la simulazione.
    """
    logging.info("##################################################")
    logging.info("Task GENERATE TRIPS")
    logging.info("Params: {}".format(kwargs.get("params", {})))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")

    if traffic_files is None:
        traffic_files = {}

    # ==============================================================================
    # [PATCH/AGGIUNTA]: Risoluzione Flessibile dei Percorsi File (od e taz)
    # A COSA SERVE:
    #   Evita il crash `RuntimeError: OD matrix or TAZ file missing in traffic_files`
    #   supportando sia "od" che "od_matrix" e controllando l'esistenza dei file su disco.
    # ==============================================================================
    od_file = traffic_files.get("od") or traffic_files.get("od_matrix") or os.path.join(output_dir, "od_matrix.xml")
    taz_file = traffic_files.get("taz") or os.path.join(output_dir, "osm_district.taz.xml")
    trips_output_path = os.path.join(output_dir, "generated_trips.trips.xml")

    # 1. Generazione Trips da matrice OD
    has_trips = False
    if os.path.exists(od_file) and os.path.exists(taz_file):
        od2trips = sumolib.checkBinary('od2trips', None)
        od2tripsOpts = [
            od2trips,
            "--tazrelation-files", od_file,
            "--taz-files", taz_file,
            "--output-file", trips_output_path,
            "--different-source-sink"
        ]
        if kwargs.get("params", {}).get("random", True):
            od2tripsOpts += ["--random"]
        od2tripsOpts += ["--scale", str(kwargs.get("params", {}).get("scale", 1.0))]

        logging.info("Running od2trips with options: {}".format(od2tripsOpts))
        try:
            subprocess.call(od2tripsOpts, cwd=output_dir)
            if os.path.exists(trips_output_path):
                with open(trips_output_path, "r", encoding="utf-8") as f:
                    content = f.read()
                    if "<trip " in content:
                        has_trips = True
                        logging.info("[OK] Generated trips successfully from OD matrix.")
        except Exception as e:
            logging.warning(f"[WARN] Error running od2trips: {e}")

    # ==============================================================================
    # Fallback su randomTrips.py se la matrice OD non ha prodotto viaggi
    # A COSA SERVE:
    #   Se per la città corrente (o intervallo orario) i dati FCD contengono 0 viaggi
    #   nella finestra di simulazione, evita che duaIterate / duarouter falliscano con errore.
    # COSA FA:
    #   Genera una domanda di traffico casuale e realistica direttamente sulla rete con randomTrips.py.
    # ==============================================================================
    if not has_trips:
        logging.warning("[FALLBACK / PATCH] No trips generated from OD matrix. Generating fallback traffic with randomTrips.py...")
        random_trips_script = os.path.join(SUMO_HOME, "tools", "randomTrips.py")
        sim_duration = int(kwargs.get("params", {}).get("duration", 3600))
        rt_opts = [
            "python3", random_trips_script,
            "-n", network_files["network"],
            "-o", trips_output_path,
            "-e", str(sim_duration),
            "-p", "2.0",
            "--random"
        ]
        logging.info(f"Running randomTrips fallback: {' '.join(rt_opts)}")
        subprocess.check_call(rt_opts, cwd=output_dir)

    traffic_files["trips"] = trips_output_path

    route_output_path = os.path.join(output_dir, "fixed_routes.rou.xml")
    iterate = kwargs.get("params", {}).get("use_dua_iterate", False)
    dua_iters = int(kwargs.get("params", {}).get("dua_iterations", 30))
    sim_duration = int(kwargs.get("params", {}).get("duration", 3600))
    vtype_file = traffic_files.get("vtype", os.path.join(output_dir, "vtype.add.xml"))
    traffic_files["vtype"] = vtype_file
    # 2. Scelta della funzione di routing (duaIterate vs duarouter)
    if iterate:
        logging.info("[ROUTING] Modalità selezionata: duaIterate")
        _run_dua_iterate(
            output_dir=output_dir,
            network_file=network_files["network"],
            taz_file=taz_file,
            trips_file=traffic_files["trips"],
            vtype_file=vtype_file,
            target_route_file=route_output_path,
            iterations=dua_iters,
            duration=sim_duration
        )
    else:
        logging.info("[ROUTING] Modalità selezionata: standard duarouter")
        _run_duarouter(
            output_dir=output_dir,
            network_file=network_files["network"],
            taz_file=taz_file,
            trips_file=traffic_files["trips"],
            target_route_file=route_output_path,
            vtype_file=vtype_file
        )

    traffic_files["route"] = route_output_path
    return {"output_dir": output_dir, "traffic_files": traffic_files}
