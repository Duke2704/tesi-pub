import os
import socket
import pickle
import select
import multiprocessing as mp
import sumolib
import signal
import sys
import threading
import time

from log.logger import logger
from partitioning.partition import SUMOPartition # importa la classe che rappresenta una singola partizione di simulazione
from utils import send_big_data_to_socket

# ==============================================================================
# CONFIGURAZIONE DELLO SPAWNER
# ==============================================================================
# Indirizzo IP del Registry per inviare la richiesta di registrazione (discovery).
REGISTRY_IP = os.getenv("REGISTRY_IP", "127.0.0.1")
REGISTRY_PORT = int(os.getenv("REGISTRY_PORT", 1111))

# IP pubblico o locale dello spawner. Fondamentale per dire al Registry chi siamo 
# in modo che il Coordinatore (Main) possa contattarci per inviare i file o spawnare processi.
SPAWNER_IP = os.getenv("SPAWNERIP", "127.0.0.1")

# Porta su cui lo spawner aspetta i comandi dal Main (es. comando di 'spawn').
SPAWNER_PORT = int(os.getenv("SPAWNER_PORT", 3232))
SPAWN_PORT = SPAWNER_PORT

# Porta di controllo utilizzata dallo spawner per ricevere segnali dalle partizioni
# figlie (ad esempio quando una partizione termina l'esecuzione).
CONTROL_PORT = int(os.getenv("CONTROL_PORT", 3233))

# Cartella base in cui risiedono i file di simulazione. Se il nodo è in container, 
# corrisponde a una directory montata; se bare metal, è un path assoluto locale.
SIMULATION_FOLDER = os.getenv("SIM_FOLD", "/opt/airflow/simulation_folder")
DEBUG = os.getenv("DEBUG", "False").lower() in ("true", "1", "t")

server_socket = None
partition_runs = []

# ==============================================================================
# GESTIONE DEI SEGNALI E TERMINAZIONE
# ==============================================================================
def signal_handler(sig, frame): 
    """
    Gestione del segnale SIGINT (Ctrl+C o segnale di kill).
    Prima di morire, lo spawner notifica il Registry della sua disconnessione e
    termina forzatamente tutte le partizioni figlie in esecuzione per evitare processi zombie.
    """
    logger.info("Unregistering...")
    
    # Invia un messaggio 'unregister' al Registry
    server_socket.sendto(pickle.dumps({"type": "unregister", "data": {"ip": SPAWNER_IP, "port": SPAWN_PORT}}), (REGISTRY_IP, REGISTRY_PORT))
    
    # Killa forzatamente i processi multiprocessing figli
    for partition in partition_runs:
        partition.terminate() # Termina bruscamente la partizione, per chiusura pulita
    sys.exit(0)

if __name__ == "__main__":

    # ==============================================================================
    # CREAZIONE E BIND DEI SOCKET
    # ==============================================================================
    # Socket Server (per ascoltare le richieste di "spawn" dal Coordinatore)
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server_socket.bind((SPAWNER_IP, SPAWN_PORT))
    logger.info("Server UDP socket binded on {}:{}".format(SPAWNER_IP, SPAWN_PORT))

    # Socket di Controllo (per ascoltare le terminazioni delle partizioni locali)
    control_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    control_socket.bind((SPAWNER_IP, CONTROL_PORT))
    logger.info("Control UDP socket binded on {}:{}".format(SPAWNER_IP, CONTROL_PORT))

    # ==============================================================================
    # REGISTRAZIONE E HEARTBEAT
    # ==============================================================================
    # Prima registrazione immediata
    server_socket.sendto(pickle.dumps({"type": "register", "data": {"ip": SPAWNER_IP, "port": SPAWN_PORT}}), (REGISTRY_IP, REGISTRY_PORT))
    logger.info("Sent register request to registry")

    # Collega la funzione di handler al segnale di interruzione del sistema operativo
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler) # SERVE PERCHè VOGLIAMO SPEGNERE LO SPAWNER DAL DAG, CON PKILL, CHE INVIA SIGTERM,
    # NON SIGINT CHE INVECE è IL SEGNALE GENERATO DA TERMINALE CON CTRL+C  


    def heartbeat():
        """
        AGGIUNTO thread demone che invia una richiesta di registrazione (heartbeat) ogni 5 secondi.
        Questo rende il sistema fault-tolerant rispetto alla perdita di pacchetti UDP
        o ad un eventuale riavvio del processo Registry.
        Al riavvio del registry, entro 5 secondi gli spawner si saranno registrati nuovamente
        """
        logger.info("Starting heartbeat thread...")
        while True:
            try:
                # Apre e chiude un socket temporaneo per mandare il pacchetto UDP di heartbeat
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    s.sendto(pickle.dumps({"type": "register", "data": {"ip": SPAWNER_IP, "port": SPAWN_PORT}}), (REGISTRY_IP, REGISTRY_PORT))
            except Exception as e:
                logger.error("Heartbeat registration failed: {}".format(e))
            time.sleep(5)

    # L'opzione daemon=True assicura che il thread venga ucciso istantaneamente se il main thread muore
    threading.Thread(target=heartbeat, daemon=True).start()

    main_endpoint = None
    balancer_endpoint = None
    partition_manager_endpoint = None
    debugger_endpoint = None

    setup = False

    
    buffer = {}
    
    # PULIZIA DELLA DIRECTORY DELLA SIMULAZIONE
    # Prima di iniziare ad ascoltare per nuove partizioni, elimina eventuali file orfani 
    # generati da simulazioni precedenti rimaste interrotte
    for filename in os.listdir(SIMULATION_FOLDER): 
        file_path = os.path.join(SIMULATION_FOLDER, filename)
        if os.path.isfile(file_path): 
            ext = os.path.splitext(filename)[1].lower()
            # Conserva solo i file strutturali di configurazione, cancella tutto il resto
            if ext not in ['.xml', '.sumocfg', '.netccfg', '.add', '.src']:
                os.remove(file_path)

    # EVENT LOOP PRINCIPALE
    while True:
        if not setup:
            logger.info("Waiting for information from main...")
            
        # Select multiplexa i socket bloccandosi finché uno dei due (server_socket o control_socket)
        # non ha dati in entrata pronti da leggere.

        readable, _, _ = select.select([server_socket, control_socket], [], [])
        
        # --- RICEZIONE DAL COORDINATORE (SERVER SOCKET) ---
        if server_socket in readable: 
            # I messaggi di configurazione dal Main possono essere molto grandi (es. contengono liste 
            # di edge), per questo il Main li invia in frammenti via 'send_big_data_to_socket'.
            spawn_request_frag = server_socket.recv(1024 * 60)
            
            if not spawn_request_frag: # Byte string vuota indica disconnessione/EOF anomalo
                break
            
            # Il formato del frammento è: b"MESSAGE_ID%MORE_FLAG%CHUNK_DATA"
            message_id, more, chunk = spawn_request_frag.split(b'%', 2)

            # Accumula i byte chunk nel buffer indicizzato dal message_id univoco
            if message_id not in buffer:
                buffer[message_id] = b'' 
            buffer[message_id] += chunk # accumula dati nel buffer
            # non usa receive_msgs perchè sarebbe bloccante nella select.
            # lo ricrea a mano
            try:            
                # more == b'0' significa che questo chunk è l'ultimo pezzo del messaggio logico
                if more == b'0': 
                    # Estrae i dati completi rimuovendoli dal buffer e li deserializza
                    spawn_request = pickle.loads(buffer.pop(message_id)) 
                    logger.info("Got raw request from main:\n{}".format(spawn_request))

                    request_type = spawn_request["type"]
                    request_data = spawn_request["data"]

                    # 1. SETUP DELLE INFORMAZIONI DI CONTROLLO
                    if request_type == "control_info":
                        # Il main coordiator invia allo Spawner le info globali della simulazione
                        # su dove contattare i nodi di orchestrazione (Manager, Balancer)
                        logger.info("Received control info from main:\n{}".format(request_data))
                        main_endpoint = request_data["main_endpoint"]
                        balancer_endpoint = request_data["balancer_endpoint"]
                        partition_manager_endpoint = request_data["partition_manager_endpoint"]
                        debugger_endpoint = request_data["debugger_endpoint"]
                        
                        setup = True 
                        # Lo spawner è ora pronto e in stato di 'setup' completato.
                        
                    # 2. RICHIESTA DI SPAWN DI UNA PARTIZIONE SUMO
                    elif request_type == "spawn" and setup:
                        # Questa richiesta avvia fisicamente una fetta della simulazione distribuita
                        partition_id = request_data["id"]
                        partition_structure = request_data["partition_structure"]
                        communication_info = request_data["communication_info"]
                        
                        # Estrae l'ultimo elemento del path (il nome della cartella hash)
                        # Necessario perché i path assoluti variano tra nodo master (host locale) e nodo worker.
                        simulation_folder = os.path.join(SIMULATION_FOLDER, request_data["simulation_folder"].split("/")[-1]) 
                        route_file = os.path.join(simulation_folder, request_data["route_file"].split("/")[-1])
                        
                        simulation_time = request_data["simulation_time"]
                        flags = request_data["flags"]
                        balancer_update_pace = request_data["balancer_update_pace"]
                        
                        # Legge la rete SUMO locale per estrarre informazioni topologiche sui nodi
                        net = sumolib.net.readNet(os.path.join(simulation_folder, "osm.net.xml"))
                        
                        # Inizializza l'oggetto di business logic per la partizione
                        sumopartition = SUMOPartition(
                            partition_id, 
                            partition_structure["local_edges"], 
                            list(partition_structure["border_edges"].keys()), 
                            communication_info, 
                            partition_structure["border_edges"], 
                            simulation_folder, 
                            net, 
                            route_file, 
                            None, 
                            main_endpoint, 
                            True if debugger_endpoint is not None else False, 
                            balancer_update_pace
                        )
                        
                        # DEPENDENCY INJECTION: 
                        # Inserisce nella partizione appena costruita gli endpoint in modo che
                        # la partizione sappia contattare il balancer per statistiche o lo spawner
                        # su CONTROL_PORT per segnalare la fine dell'esecuzione.
                        sumopartition.inject_balancer_info(balancer_endpoint)
                        sumopartition.inject_spawner_info((SPAWNER_IP, CONTROL_PORT))

                        # Crea un sottoprocesso (multiprocessing indipendente) per eseguire 
                        # traci e logica di rete in isolamento, senza bloccare lo spawner
                        partition_process = mp.Process(target = sumopartition.run, args = (simulation_time, False, flags))  #ESECUZIONE DELLA PARTIZIONE
                        partition_runs.append(partition_process) 
                        partition_process.start() 
            except Exception as e:
                logger.error("Error while processing spawn request from main:\n{}".format(e))
                raise e

        # --- RICEZIONE DALLE PARTIZIONI LOCALI (CONTROL SOCKET) ---
        if control_socket in readable: 
            # Una partizione (sumopartition.run) ha finito e ha inviato il proprio PID
            control_request = pickle.loads(control_socket.recv(1024 * 60))
            logger.info("Partition PID={} ended".format(control_request))
            
            # Cerca quale Processo figlio corrisponde al PID per terminarlo formalmente (join)
            for partition in partition_runs:
                if partition.pid == control_request:
                    partition.join() # Esegue un wait sul processo, rimuovendolo dalla tabella di sistema (evita zombie)
                    partition_runs.remove(partition) # Rimuove il processo pulito dalla lista locale
