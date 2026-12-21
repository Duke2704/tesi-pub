import sys
import time
import os
import ast
import uuid 
import json
import socket
import pickle 
import select 
import shutil
import sumolib
import subprocess
import multiprocessing as mp 

from pathlib import Path
from config import MANAGEMENT_FOLDER, SIMULATION_FOLDER, CONFIGURATION_FILE, ROUTE_FILE, PREFIX
from config import SUMO, SUMO_GUI, NETCONVERT
from config import NUM_PARTITIONS, SIMULATION_TIME, CHECK, HOST_IP
from config import BALANCING, BALANCING_THRESHOLD, BALANCER_UPDATE_PACE, VISUALIZATION
from log.logger import logger

from partitioning.partition_manager import PartitionManager
from balancing.load_balancer import LoadBalancer
from utils import send_big_data_to_socket, receive_msgs

# ==============================================================================
# CONFIGURAZIONE INIZIALE (Tramite Variabili d'Ambiente)
# ==============================================================================
"""
Questo script funge da Coordinatore / Master node.
Invece di usare file config .ini o .yaml, parametrichiave vengono letti tramite os.getenv()
che permette di iniettarli al volo durante il run (es. tramite script bash o Docker).
"""

# Flag e parametri di controllo simulazione
MONITORING = os.getenv("MONITORING", False)
# Informazioni relative all'interfaccia utente (visualizzatore live)
DEBUG = os.getenv("DEBUG", False)
DEBUG_IP = os.getenv("DEBUG_IP", HOST_IP) # non usata
DEBUG_PORT = os.getenv("DEBUG_PORT", 6666) # non usata
PIPE_PATH = os.getenv("NAMED_PIPE", '/tmp/parallelumo') #non usata

# Registry: modulo centrale che traccia i worker (spawner) attivi sulla rete locale
REGISTRY_IP = os.getenv("REGISTRYIP", "192.168.17.113")
REGISTRY_PORT = int(os.getenv("REGISTRYPORT", 1111))

handled_vehicles = []

def clean_management_folder():
    """Svuota file temporanei generati dalle simulazioni precedenti."""
    logger.info("Cleaning management folder ...")
    for file in os.listdir(MANAGEMENT_FOLDER):
        if os.path.isdir(os.path.join(MANAGEMENT_FOLDER, file)):
            shutil.rmtree(os.path.join(MANAGEMENT_FOLDER, file))
        else:
            os.remove(os.path.join(MANAGEMENT_FOLDER, file))

def print_spawners(spawners):
    """Utility per listare in log i nodi worker trovati dal registry."""
    msg = "\nSpawners:\n--------------------------------\n"
    for spawner in spawners:
        msg += "{}:{}\n--------------------------------\n".format(spawner[0], spawner[1])
    logger.info(msg)


def distribute_files_to_workers(spawners, simulation_folder, user=None):
    """
    Sincronizza fisicamente la cartella che contiene la rete (.net.xml) e 
    le definizioni del traffico (.rou.xml) su tutti i server remoti individuati.
    Questo evita di dover montare un file system di rete (NFS).
    
    Args:
        spawners: Lista di tuple [(ip, port), ...] identificanti i nodi worker
        simulation_folder: Percorso assoluto della directory locale da trasferire
        user: Account SSH con chiavi pre-configurate
    """
    unique_ips = list(set([spawner[0] for spawner in spawners]))
    
    logger.info(f"Inizio distribuzione file a {len(unique_ips)} worker...")
    
    target_base_dir = os.path.dirname(simulation_folder) 
    
    # Elenco degli IP che corrispondono alla macchina corrente, su cui non ha senso eseguire rsync
    local_hosts = {"127.0.0.1", "0.0.0.0", "localhost", "fdelduca-master.mmwunibo.it", os.getenv("HOST_IP", ""), socket.gethostname(), "192.168.17.113"}
    try:
        import socket as _sock
        local_hosts.update([a for a in _sock.gethostbyname_ex(_sock.gethostname())[2]]) # serve per rilvare tutti gli ip del master
        # _sock.gethostbyname_ex restituisce una tupla con 3 elemnti, a noi serve il terzo, in cui c'è la lista degli ip
    except Exception:
        pass

    user = user or os.getenv("WORKER_USER", "fdelduca")

    for ip in unique_ips:
        if ip in local_hosts:
            logger.info(f"Worker {ip} is local, skipping rsync.")
            continue


        # Auto-Pulizia Preventiva del Disco sul Worker

        logger.info(f"[CLEANUP] Controllo e pulizia preventiva spazio disco su {ip}...")
        cleanup_cmd = [
            "ssh", "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=5",
            f"{user}@{ip}",
            f"ls -dt {target_base_dir}/20* 2>/dev/null | tail -n +3 | xargs -r rm -rf"
        ]
        try:
            subprocess.run(cleanup_cmd, check=False, capture_output=True, timeout=10)
            logger.info(f"[CLEANUP] Spazio disco pulito con successo su {ip}")
        except Exception as e:
            logger.warning(f"[CLEANUP] Warning durante pulizia su {ip}: {e}")

        # Sincronizza i file in modo incrementale ignorando i vecchi output (*.out)
        logger.info(f"Sincronizzazione dati verso {ip}...")
        cmd = [
            "rsync", "-avz", 
            "--exclude", "*.out", 
            simulation_folder, 
            f"{user}@{ip}:{target_base_dir}/"
        ]
        
        try:
            subprocess.run(cmd, check=True, capture_output=True, text=True)
            logger.info(f"Dati copiati con successo su {ip}")
        except subprocess.CalledProcessError as e:
            logger.error(f"Errore durante la copia su {ip}: {e.stderr}")
            raise Exception(f"Impossibile sincronizzare i dati su {ip}")

    logger.info("Distribuzione file completata su tutti i worker.")


def run_simulation(simulation_folder, num_partitions, route_file, simulation_time=3600, visualization=False, partition_check=False, flags=0, balancer_update_pace=BALANCER_UPDATE_PACE): 
    """
    Workflow centrale del Master node.
    1. Richiede l'elenco dei worker al Registry.
    2. Sincronizza i file stradali verso i worker.
    3. Partiziona la rete geograficamente (es. algoritmo METIS).
    4. Manda direttive agli Spawner remoti di avviare `partition.py`
    5. Coordina (Load Balancer) e attende il completamento, scaricando alla fine le statistiche.
    """
    logger.info("Starting Simulation...")

    # ==============================================================================
    # CONNESSIONE INTERFACCIA GRAFICA (Opzionale)
    # ==============================================================================
    client_socket = None
    if DEBUG: # non utilizzato, utilizziamo novnc invece per vedere la simulazione
        NET2GEOJSON = os.path.join(os.getenv('SUMO_HOME', '/usr/share/sumo'), "tools", "net/net2geojson.py")
        try:
            logger.info("Connecting to debug server...")
            client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM) 
            client_socket.connect((DEBUG_IP, DEBUG_PORT))
            logger.info("Connected to debug server at {}:{}".format(DEBUG_IP, DEBUG_PORT))
        except FileNotFoundError:
            logger.info(f"Error: Named pipe {PIPE_PATH} not found")
        except Exception as e:
            logger.info(f"An error occurred: {e}")

        # Estrae e invia la topologia (mappa geografica 2D stradale) per la GUI web
        net2geo_options = [sys.executable, NET2GEOJSON]
        net2geo_options += ["-n", os.path.join(simulation_folder, "{}.net.xml".format(PREFIX))] 
        net2geo_options += ["-o", os.path.join(simulation_folder, "net.geojson")] 
        net2geo_options += ["--internal"] 

        try:
            logger.info("Calling net2geojson.py with options: {}".format(net2geo_options))
            subprocess.run(net2geo_options, check=True, capture_output=True)
        except subprocess.CalledProcessError as e:
            logger.error("Error while running net2geojson.py: {}".format(e.stderr))

        with open(os.path.join(simulation_folder, "net.geojson"), "r") as f:
            geojson = f.read()
            data = {"type": "network", "content": json.loads(geojson)}
            payload = json.dumps(data)
            payload_len = len(bytes(payload, 'utf-8'))
            client_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8')) 

    run_id = uuid.uuid4() 
    logger.info(f"run_id= {run_id}")
    # Pipe locale utile per ricevere le statistiche prodotte dal LoadBalancer
    rcv, snd = mp.Pipe(duplex=False) 
    global_stats = {}

    # DISCOVERY: REPERIMENTO NODI WORKER
    sock_out = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Rimuoviamo il bind("0.0.0.0", 1222) fisso per permettere al sistema operativo 
    # di assegnare una porta effimera casuale. Questo evita conflitti e bug di 
    # load-balancing (SO_REUSEPORT) nel caso ci siano processi 'zombie' appesi 
    # dalle run precedenti.

    # Interroga il server "Registry" centrale per scoprire gli IP dei server dipendenti che eseguono lo "Spawner"
    sock_out.sendto(pickle.dumps({"type": "get", "data": {}}), (REGISTRY_IP, REGISTRY_PORT)) 
    spawners = pickle.loads(sock_out.recv(1024 * 60)) 
    
    # Pulizia deduplicazione per evitare doppie chiamate sulla stessa istanza worker
    spawners = list(dict.fromkeys([tuple(s) for s in spawners]))
    spawners = [tuple(s) for s in spawners]  

    # Sincronizzazione Mirata solo sui Worker Attivi
    # Se num_partitions=1, usa solo il primo spawner ed evita di toccare il secondo!

    if num_partitions < len(spawners):
        logger.info(f"[DISCOVERY] Richieste {num_partitions} partizioni. Limitazione agli spawner attivi: {spawners[:num_partitions]}")
        spawners = spawners[:num_partitions]  

    # Server locale master (porta 2233) su cui aspetterà l'invio delle statistiche post-run
    control_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    control_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # Rimosso SO_REUSEPORT: se ci sono processi zombie, fallirà il bind invece di restare appeso 
    # ricevendo solo una parte dei pacchetti a causa del load balancing del kernel
    control_socket.bind(("0.0.0.0", 2233))


    distribute_files_to_workers(spawners, simulation_folder)
    
    print_spawners(spawners)
    for idx, spawner in enumerate(spawners):
        logger.info("{}Sending control config to spawner at {}:{}".format(idx, spawner[0], spawner[1]))
        send_big_data_to_socket(sock_out, spawner, {"type": "control_info", "data": {"main_endpoint": (HOST_IP, 2233), "balancer_endpoint": (HOST_IP, 2222), "partition_manager_endpoint": (HOST_IP, 2233), "debugger_endpoint": ("192.168.17.60", 6666) if DEBUG else None}}, idx)


    # ==============================================================================
    # PARTIZIONAMENTO (Rete -> Grafi -> Sottoreti per i Worker)
    # ==============================================================================
    partition_manager = PartitionManager(os.path.join(simulation_folder, "{}.net.xml".format(PREFIX)), route_file, client_socket, spawners)
    
    # Generazione statica della topologia (METIS). Il parametro "notmanaged_edges" tornerà utile 
    # per identificare strade isolate.
    partitions, communication_info, _, edge_sets, notmanaged_edges = partition_manager.create_partitions(num_partitions, check=partition_check)

    logger.info(communication_info.keys())
    
    # Smista a ciascun worker il dict completo della propria mappa (es. ID Archi per tracciare il percorso)
    for partition_id in partitions.keys():
        # distribuzione round robin
        spawner = spawners[partition_id % len(spawners)]
        spawn_data = {}
        spawn_data["id"] = partition_id
        spawn_data["partition_structure"] = partitions[partition_id]
        spawn_data["communication_info"] = communication_info
        spawn_data["simulation_folder"] = simulation_folder
        spawn_data["route_file"] = route_file
        spawn_data["simulation_time"] = simulation_time
        spawn_data["flags"] = flags
        spawn_data["balancer_update_pace"] = balancer_update_pace

        logger.info("Sending spawn request to spawner at {}:{}\nspawn_data: {}".format(spawner[0], spawner[1], spawn_data))
        send_big_data_to_socket(sock_out, spawner, {"type": "spawn", "data": spawn_data}, partition_id)
        logger.info(communication_info)

    # ESECUZIONE ATTIVA (Start del Load Balancer)
    balancer_queue = None
    if BALANCING:
        logger.info("Starting load balancer...")
        """
        il main attiva LoadBalancer, che a sua volta, quando ci sarà bisogno chiama trigger balancing sul partition manager, che a sua volta
        chiama partition network, che poi chiama l'algoritmo metis per il partizionamento
        """
        balancer = LoadBalancer(partition_manager, num_partitions, BALANCING_THRESHOLD, simulation_time, (HOST_IP, 2222), client_socket, snd)
        balancer_queue = balancer.get_queue()
        
        # Fa girare il load balancer su un core separato del master per non bloccare l'attesa di fine
        balancer_process = mp.Process(target=balancer.start_monitoring) 
        balancer_process.start() 
    
    if visualization: # creates the image of the map with the partitions 
        from viz.partition_chart import generate_partition_map
        logger.info("Generating partition chart...")
        chart_process = mp.Process(target=generate_partition_map, args=(os.path.join(simulation_folder, "{}.net.xml".format(PREFIX)), edge_sets, "partition_map_initial.pdf"))
        chart_process.start()

    actual_partitions = len(partitions)
    logger.info("Waiting for {} partition completion messages (requested: {})".format(actual_partitions, num_partitions))
    
    # ATTESA COMPLETAMENTO SIMULAZIONE (Sincronizzazione finale)
    RECEIVE_TIMEOUT_SECONDS = 2700 # Evita che la run rimanga appesa
    stats_msgs = []
    collected = 0
    deadline = time.time() + RECEIVE_TIMEOUT_SECONDS
    
    idle_count = 0
    while collected < actual_partitions:
        remaining = deadline - time.time()
        if remaining <= 0:
            logger.warning("[TIMEOUT] Reached wait deadline. Collected {}/{} partition stats. Proceeding...".format(collected, actual_partitions))
            break
            
        chunk = receive_msgs(control_socket, 1, timeout=min(10, remaining))
        if chunk:
            stats_msgs.extend(chunk)
            collected += len(chunk)
            idle_count = 0
            logger.info("[PROGRESS] Partition {}/{} completed".format(collected, actual_partitions))
        else:
            idle_count += 1 # conta i cicli a vuoto
            if collected > 0 and idle_count >= 3:
                logger.warning("[PROGRESS] No more stats received for 30s ({}/{} collected).".format(collected, actual_partitions))
                break


    # CONTROLLO CHE EFFETTIVAMENTE SIA ANDATA A BUON FINE LA SIMULAZIONE

    if len(stats_msgs) < actual_partitions:
        logger.info(f"CONTROLLO TERMINAZIONE ->{len(stats_msgs)} : {actual_partitions}")
        raise RuntimeError(f"Solo {len(stats_msgs)}/{actual_partitions} partizioni hanno inviato le statistiche finali.")

    # Raccolta centralizzata delle performance report
    idx = 0
    for stat in stats_msgs:
        if "id" not in stat:
            raise Exception("Stats must have an 'id' field")
        idx = idx + 1
        logger.info("Received stats from partition {} -- {}/{}".format(stat["id"], idx, num_partitions))
        
        # Filtro diagnostico: rimuove dalla lista diagnostica tutti i veicoli che si trovano su strade non gestite 
        # solo quellle che non sono gestite per errore, ovvero un passaggio da una partizione all'altra non getito bene
        # ma non per esempio se un veicolo si trova su una strada che esce dalla simulazione, il che è lecito
        stat["vehicles_outside_partition"] = list(filter(lambda v: v[1] not in notmanaged_edges, stat["vehicles_outside_partition"])) 
        
        if stat["id"] in global_stats:
            global_stats[stat["id"]].update(stat)
        else:
            global_stats[stat["id"]] = stat

        global_stats[stat["id"]]["run_id"] = run_id
        global_stats[stat["id"]]["num_part"] = num_partitions


    # TERMINA IL BALANCER SE ATTIVO: In pratica, quando il loadBalancer riceve stop, invia tutti i dati della simulazione alla Pipe, e poi termina il ciclo di monitoraggio.
    # in quanto il ciclo era attivato tramite un processo figlio che faceva solo quello, ovvero un ciclo while, se fa break termina il figlio, quindi il processo del LoadBalancer
    if BALANCING: 
        # Segnaliamo la fine (Graceful Shutdown) del loop del LoadBalancer inviandogli un messaggio "stop"
        send_big_data_to_socket(sock_out, (HOST_IP, 2222), {"type": "control", "data": "stop"}, "main")
        balancer_process.join(timeout=10)
        if balancer_process.is_alive():
            logger.warning("[LB] Load balancer did not terminate gracefully within 10s, terminating...")
            balancer_process.terminate()
        
        balancer_stats = rcv.recv() if rcv.poll(5) else {}

    if visualization:
        chart_process.join(timeout=15)
        if chart_process.is_alive():
            logger.warning("[VIZ] Chart process did not terminate within 15s, terminating...")
            chart_process.terminate()

    # ==============================================================================
    # AGGREGAZIONE DATI DISCO E CHIUSURA
    # ==============================================================================
    logger.info("Retrieving XML output logs from worker nodes via SSH...")
    get_data_script = os.path.join(os.getenv("PROJECT_FOLDER"), "get_data.sh") # tramite export da dag
    hosts_list = os.path.join(os.getenv("PROJECT_FOLDER"), "hosts_list")
    file_folder = os.path.join(simulation_folder, "results")

    try:
        subprocess.run([get_data_script, file_folder, hosts_list, file_folder], check=True)
        logger.info("Files retrieved successfully.")
    except subprocess.CalledProcessError as e:
        logger.error("Error while retrieving files: {}".format(e.stderr))

    import json
    # logger.info("Global Stats Summary:\n" + json.dumps(global_stats, indent=2, default=str))

    return global_stats.values(), notmanaged_edges, balancer_stats if BALANCING else None


if __name__ == "__main__":
    """
    Punto di ingresso principale in fase di esecuzione.
    """
    flags = 0
    stats, _, _ = run_simulation(SIMULATION_FOLDER, NUM_PARTITIONS, ROUTE_FILE, simulation_time=SIMULATION_TIME, visualization=VIS, partition_check=CHECK, flags=flags)

    for stat in stats:
        if flags == 1:
            logger.info("\nVehicles outside {}: {}".format(stat["id"], sorted(stat["vehicles_outside_partition"], key=lambda x: x[2])))

    import time
    import pandas as pd
    from pathlib import Path
    
    # Scrive i report per analisi dati in un CSV aggregato
    LOG_FOLDER = os.getenv("LOG_FOLDER", os.path.join(Path(os.path.abspath(__file__)).parent.parent, "logs"))
    timestamp = time.strftime("%Y%m%d-%H%M%S")
    stats_filename = f"stats_{NUM_PARTITIONS}part_{timestamp}.csv"
    
    df = pd.DataFrame(stats) 
    df.to_csv(os.path.join(LOG_FOLDER, stats_filename), index=False)