import os
import ast
import json
import time
import traci
import socket
import random
import select
import pickle
import sumolib
import logging
import multiprocessing as mp
import traci.constants as tc

from pathlib import Path
from log.logger import partition_logger
from decorator.timing_decorator import timed, timed_block, get_thread_stats
from utils import send_big_data_to_socket, receive_msgs, cause_accident

# ==============================================================================
# INIZIALIZZAZIONE BINARI SUMO
# ==============================================================================
# Cerca e valida la presenza degli eseguibili di SUMO nel sistema.
NETCONVERT = sumolib.checkBinary('netconvert')
SUMO = sumolib.checkBinary('sumo')
SUMO_GUI = sumolib.checkBinary('sumo-gui')

# Flag di configurazione per il bitmasking dei comportamenti
MONITORING = 1
TRIP_LENGTH_INFO = 2
LOAD_INFO = 4

def set_default(obj):
    """
    Funzione di appoggio per il parsing JSON:
    Converte i set Python in liste, altrimenti la libreria json va in crash.
    """
    if isinstance(obj, set):
        return list(obj)
    raise TypeError

class SUMOPartition(mp.Process):
    """
    Classe base che rappresenta il Worker (o 'Partizione').
    Eredita da `multiprocessing.Process` per eseguire una vera e propria istanza 
    indipendente e parallela di SUMO sul nodo (o su un core della CPU locale).

    Ogni partizione gestisce una fetta (sottografo) della rete stradale globale. 
    Intercetta i veicoli che arrivano sui "bordi" (border_edges) e li spedisce 
    tramite socket UDP ai worker vicini.
    """

    DEBUG = os.getenv("DEBUG", False)
    DELAY_SIM = float(os.getenv("DELAY_SIM", "0"))
    PIPE_PATH = os.getenv("NAMED_PIPE", '/tmp/parallelumo')
    BALANCER_UPDATE_PACE = int(os.getenv("BALANCER_UPDATE_PACE", 10000000)) # Frequenza invio stat al load balancer

    def __init__(self, partition_id, edges_set, border_edges_set, neighbour_info, border_info, simulation_folder, simulation_net, route_file, state_channel, main_info, debug=False, balancer_update_pace=None):
        """
        Costruttore invocato dallo Spawner. Configura la topologia di questo specifico frammento di rete.
        """
        self.partition_id = partition_id
        # Inizializza un logger custom che pre-penda [Partition-X] su ogni print
        self.logger = logging.LoggerAdapter(partition_logger, {"partition_id": self.partition_id})
        
        self.edges_set = edges_set              # Set degli archi esclusivi
        self.border_edges_set = border_edges_set# Set degli archi condivisi in uscita
        
        # Strutture dati topologiche
        self.neighbour_info = neighbour_info    # IP/Porte per raggiungere le altre partizioni
        self.neighbours = list(self.neighbour_info.keys())
        self.neighbours.remove(self.partition_id) # Rimuove sé stessa dai vicini
        self.border_info = border_info          # Dizionario: {arco_di_confine: partizione_destinataria}
        
        self.simulation_folder = simulation_folder
        self.net = simulation_net               # Oggetto python della rete completa
        self.internal_connections = {}          # Mappa le "internal lanes" (es. dentro un incrocio) al relativo edge
        
        self.stats_collector = None
        self.state_channel = state_channel
        self.balancer_queue = None
        self.history = []
        self.current_step = 0
        self.main_info = main_info
        self.balancer_update_pace = balancer_update_pace

        # ==============================================================================
        # CONFIGURAZIONE SOCKET UDP (Data, Control, State)
        # ==============================================================================
        # Socket DATA: riceve i veicoli serializzati dagli altri worker
        self.logger.info("Configuring UDP data socket on port {}".format(neighbour_info[self.partition_id]["port"]))
        self.__data_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.__data_socket.bind((neighbour_info[self.partition_id]["address"], neighbour_info[self.partition_id]["port"]))

        # Socket CONTROL: utilizzato per messaggi di sincronizzazione (es. ACK di barriera) a fine step
        self.logger.info("Configuring UDP control socket on port {}".format(neighbour_info[self.partition_id]["control_port"]))
        self.__control_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.__control_socket.bind((neighbour_info[self.partition_id]["address"], neighbour_info[self.partition_id]["control_port"]))

        # Socket STATE: riceve direttive dal PartitionManager (es. fermati al timestep X, o riassegna questo arco)
        self.logger.info("Configuring UDP state socket on port {}".format(neighbour_info[self.partition_id]["state_port"]))
        self.__state_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.__state_socket.bind((neighbour_info[self.partition_id]["address"], neighbour_info[self.partition_id]["state_port"]))

        # Socket CLIENT: usato per sparare i messaggi *verso* gli altri nodi
        self.__client_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        # Gestione duplicati e invalidazioni veicoli
        self.simulated_vehicles_ids = set()
        self.simulated_vehicles_p_triggering = {}

        self._configuration_file = os.path.join(simulation_folder, "osm.sumocfg")
        self._routes_file = route_file
        self.running = False
        self.stop_simtime = -1 # Se impostato, la simulazione andrà in pausa a questo timestep

        # Mappatura delle connessioni interne (Incroci/Giunzioni di SUMO)
        # SUMO usa archi fittizi che iniziano con ":" per indicare il tragitto *dentro* un incrocio.
        # Li aggiungiamo ai border_edges per intercettare i veicoli che cambiano corsia all'ultimo momento.
        additional_edges = {}
        for border_edge in self.border_info.keys():
            edge = self.net.getEdge(border_edge)
            incoming_edges = edge.getIncoming()
            for incoming_edge in incoming_edges:
                for incoming_conn in incoming_edges[incoming_edge]:
                    conn_id = incoming_conn.getViaLaneID()
                    additional_edges[conn_id] = self.border_info[border_edge]
                    self.internal_connections[conn_id] = border_edge

        self.border_info.update(additional_edges)
        self.current_invalid_edges = set()

        # Socket opzionale per mandare un flusso video / JSON all'interfaccia 3D in tempo reale
        self.__debug_socket = None
        if debug:
            try:
                self.logger.info("Connecting to debug server...")
                self.__debug_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.__debug_socket.connect(("192.168.17.10", 6666))
                self.logger.info("Connected to debug server...")
            except FileNotFoundError:
                self.logger.info(f"Error: Named pipe {self.PIPE_PATH} not found")
            except Exception as e:
                self.logger.info(f"An error occurred: {e}")

    def __str__(self):
        message = "\n"
        message += "-------- Partition {} information --------\n".format(self.partition_id)
        message += "Edges: {}\n".format(self.edges_set)
        message += "Border edges: {}\n".format(self.border_edges_set)
        message += "Neighbour info: {}\n".format(self.neighbour_info)
        message += "Neighbours: {}\n".format(self.neighbours)
        message += "Border info: {}\n".format(self.border_info)
        message += "Simulation folder: {}\n".format(self.simulation_folder)
        message += "Route file: {}\n".format(self._routes_file)
        return message
    
    def inject_spawner_info(self, spawn_info):
        """Salva info riguardanti il demone spawner padre"""
        self.spawn_info = spawn_info
    
    def inject_balancer_info(self, balancer_info):
        """
        Riceve (IP, Porta) del processo Load Balancer centrale.
        Inizializza un client UDP per inviargli i ping con le statistiche di carico (num veicoli).
        """
        self.logger.info("Configuring UDP client socket to balancer on address {}:{}".format(balancer_info[0], balancer_info[1]))
        self.__balancer_info = balancer_info
        self.__balancer_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def inject_stats_collector(self, stats_collector):
        """Associa l'eventuale collettore di performance locale"""
        self.stats_collector = stats_collector
        
    def run(self, simulation_time=3600, gui=False, flags=0):
        """
        Main Loop del Processo. Lancia SUMO via TraCI (C++ API) ed esegue l'integrazione con la rete distribuita.
        """
        self.monitoring = (flags & MONITORING) == MONITORING
        self.logger.info("monitoring flag: {}".format(self.monitoring))
        self.logger.info("Simulation delay: {}".format(self.DELAY_SIM))

        # Variabili di raccolta metriche locali
        removed_vehicles = []
        teleported_vehicles = set()
        vehicles_load = []
        route_ids_cache = set()
        traffic_monitoring_pos = set() if self.monitoring else None
        self.running = True

        # ==============================================================================
        # INIZIALIZZAZIONE PROCESSO SUMO LOCALE (TraCI)
        # ==============================================================================
        # Costruisce la riga di comando per avviare il binario.
        sumo_cmd = [SUMO_GUI if gui else SUMO, "-c", self._configuration_file, "--start", "--no-warnings"]
        sumo_cmd += ["--quit-on-end"]
        # --time-to-teleport.remove: invece che tentare di teletrasportare veicoli in coda bloccata (gridlock), rimuovili.
        sumo_cmd += ["--time-to-teleport.remove"] 
        # IMPORTANTE: bypassiamo l'auto-load dei veicoli. Sarà il nostro engine a iniettarli tramite TraCI 
        # (per inserire SOLO quelli appartenenti alla nostra partizione)
        sumo_cmd += ["--route-files", ""] 
        
        # Forziamo l'output su file XML separati per evitare collisioni/corruzioni disco se girano più worker nello stesso FS
        sumo_cmd += ["--emission-output", "{}".format(os.path.join(self.simulation_folder, "results", "emission_output_{}.xml".format(self.partition_id)))]
        sumo_cmd += ["--summary-output", "{}".format(os.path.join(self.simulation_folder, "results", "summary_output_{}.xml".format(self.partition_id)))]
        sumo_cmd += ["--vehroute-output", "{}".format(os.path.join(self.simulation_folder, "results", "vehicle-route_output_{}.xml".format(self.partition_id)))]

        # Append additional outputs if requested by flags
        if (flags & LOAD_INFO) == LOAD_INFO:
            sumo_cmd += ["--summary", "{}".format(os.path.join(Path(self.simulation_folder).parent, "simulation_results", "summary_{}.out".format(self.partition_id)))]
            sumo_cmd += ["--fcd-output", "{}".format(os.path.join(Path(self.simulation_folder).parent, "simulation_results", "dump_{}.out".format(self.partition_id)))]
        if (flags & TRIP_LENGTH_INFO) == TRIP_LENGTH_INFO:
            sumo_cmd += ["--vehroute-output.route-length", "--vehroute-output", "{}".format(str(os.path.join(Path(self.simulation_folder).parent, "simulation_results", "tripinfo_{}.out".format(self.partition_id))))]

        self.logger.info(f"sumo_cmd: {sumo_cmd}")

        # Avvio del server TCP nativo di SUMO (TraCI) e connessione del client python
        traci.start(sumo_cmd)

        # Si registra tramite TraCI per "ascoltare" tutti gli eventi che avvengono sui bordi della mappa assegnata
        self.__subscribe_to_border_edges()
        
        # Sottoscrizione a eventi globali (veicoli generati e veicoli scomparsi/teletrasportati per errore)
        traci.simulation.subscribe([tc.VAR_DEPARTED_VEHICLES_IDS, tc.VAR_TELEPORT_ENDING_VEHICLES_IDS ])

        # Avvio statico: leggiamo l'XML dei veicoli originali e iniettiamo in TraCI 
        # solo i veicoli il cui "start_edge" risiede nella nostra current_partition.
        route_ids = self.__initialize_routes() if "routes" in self._routes_file else self.__initialize_trips()

        balancing = False
        balancing_step = -1
        all_injections = []
        state = None
        all_delays = []
        
        with timed_block("simulation_time"):
            while self.current_step < simulation_time:
                
                # ==============================================================================
                # CHECK RIBILANCIAMENTO DINAMICO
                # ==============================================================================
                # Se è arrivato il momento di fermarsi per aspettare direttive dal manager...
                if self.current_step >= self.stop_simtime:
                    state_msgs = receive_msgs(self.__state_socket, 1, 0)
                    if state_msgs != []:
                        state = state_msgs[0]

                        # Tipo 1: Preparati a fermarti a X
                        if state["type"] == "stop_simtime":
                            self.logger.info("Stopping simulation at timestep {}".format(state["stop_simtime"]))
                            self.stop_simtime = state["stop_simtime"]
                            
                        # Tipo 2: Ricevi i nuovi confini topologici.
                        elif state["type"] == "inject_state":                            
                            with timed_block("state_injection_times", mode="append"):
                                all_injections.append(self.current_step)
                                self.logger.info("New state received at timestep {}".format(self.current_step))
                                self.stop_simtime = -1 # Toglie il freno, si può ripartire
                                balancing_step = self.current_step
                                
                                # Applica il nuovo stato (aggiorna set, ricalcola confini)
                                # e ottiene i veicoli (già fisicamente su mappa) che si ritrovano
                                # improvvisamente su una strada non più loro.
                                current_invalid_edges, to_transfer = self.__inject_state(state)

                                # Snapshot logico (a puro scopo di debugging) per vedere quanti veicoli c'erano
                                self.simulated_vehicles_p_triggering[self.current_step] = {}
                                self.simulated_vehicles_p_triggering[self.current_step]["before"] = [int(x) for x in traci.vehicle.getIDList()]

                                self.current_invalid_edges = self.current_invalid_edges.union(current_invalid_edges)

                                # INVIA tramite Socket UDP i veicoli "sfrattati" verso i nuovi legittimi proprietari (le altre partizioni)
                                for neighbour in self.neighbours:
                                    self.__send_data_to_partition(to_transfer[neighbour] if neighbour in to_transfer else [], neighbour, True)

                                # RICEVE dal Socket UDP i veicoli "sfrattati" dagli altri nodi ma che ora cadono nei nostri nuovi confini
                                all_vehicle_to_insert = []
                                all_vehicle_to_insert_raw = receive_msgs(self.__data_socket, len(self.neighbours), timeout=60)
                                if len(all_vehicle_to_insert_raw) < len(self.neighbours) or os.getppid() == 1:
                                    self.logger.error("Timeout receiving state vehicles from neighbours or parent died! Exiting partition.")
                                    break
                                
                                # Appiattisce la lista di liste in un unico array
                                all_vehicle_to_insert = [x for xs in all_vehicle_to_insert_raw for x in xs]
                                self.logger.info("STATE VEHICLES RECEIVED : {}".format(all_vehicle_to_insert))

                                # INSERISCE i nuovi veicoli appena ricevuti nella nostra istanza TraCI locale
                                if len(all_vehicle_to_insert) > 0:
                                    for vehicle_to_insert in all_vehicle_to_insert:
                                        new_route_id = "{}_{}".format(vehicle_to_insert["route_id"], self.partition_id)
                                        traci.route.add(new_route_id, vehicle_to_insert["route"])
                                        route_ids_cache.add(new_route_id)
                                        # Posiziona il veicolo all'inizio del suo segmento
                                        traci.vehicle.add(vehicle_to_insert["vehicle_id"], new_route_id, departSpeed="desired", departPos="last", departLane="best")

                                self.logger.info("State injected at timestep {}".format(self.current_step))

                            # Manda info al Debugger visivo se connesso
                            if self.__debug_socket is not None:
                                data = {}
                                data_content = {}
                                data_content["timestep"] = self.current_step
                                data_content["partition"] = self.partition_id
                                data_content["vehicles"] = self.__getSimulationData()
                                data["type"] = "state_injection"
                                data["content"] = data_content
                                payload = json.dumps(data)
                                payload_len = len(bytes(payload, 'utf-8'))
                                self.__debug_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))
                        else:
                            self.logger.info("Unknown message")

                # Salta l'esecuzione di SUMO se siamo congelati in attesa di ribilanciamento
                if self.current_step == self.stop_simtime:
                    continue

                # ==============================================================================
                # STEP DI SIMULAZIONE E COMUNICAZIONE TRAFFICATA (Normale Esecuzione)
                # ==============================================================================
                with timed_block("step_times", mode = "append"):
                    scheduled_removal_vehicles = set()

                    # 1) FAI AVANZARE IL TEMPO DI 1 SECONDO IN SUMO (Motore Fisico)
                    with timed_block("sumo_step_times", mode = "append"):
                        try:
                            self.current_step += 1
                            traci.simulationStep()
                        except traci.exceptions.FatalTraCIError as e:
                            self.logger.info("Exiting simulation...")
                            break

                    # 2) INVIO METRICHE AL LOAD BALANCER (Ogni X passi)
                    if self.__balancer_socket is not None and self.current_step % self.balancer_update_pace == 0:
                        with timed_block("balancer_update_times", mode = "append"):
                            msg = {}
                            msg["type"] = "update"
                            msg["data"] = {}
                            msg["data"]["id"] =  self.partition_id
                            msg["data"]["load"] = traci.vehicle.getIDCount() # Quanti veicoli ci sono attivi qui?
                            msg["data"]["step"] =  self.current_step
                            msg["data"]["edges_load"] = {}
                            # Invia la congestione strada per strada per ottimizzare l'algoritmo METIS
                            for edge in self.edges_set:
                                msg["data"]["edges_load"][edge] = traci.edge.getLastStepVehicleNumber(edge)
                            send_big_data_to_socket(self.__balancer_socket, (self.__balancer_info[0], self.__balancer_info[1]), msg, self.partition_id)

                    if (flags & LOAD_INFO) == LOAD_INFO:
                        vehicles_load.append(traci.vehicle.getIDCount())

                    # 3) LETTURA DEI SENSORI (SUBSCRIPTIONS TRACI) SUI CONFINI
                    departed_events = self.__get_departed_data()
                    border_events = self.__get_border_data()
                    teleport_events = self.__get_teleport_data()

                    # Calcola esattamente quali veicoli hanno appena invaso una strada di bordo
                    current_vehicles_on_border = self.__manage_vehicles_on_border(border_events)
                    # Veicoli spinti fuori dalla fisica (teleport_ending) per anomalie topologiche
                    current_teleported_vehicles = self.__manage_teleported_vehicles(teleport_events)

                    # Questi veicoli verranno disattivati/rimossi localmente al termine di questo step
                    scheduled_removal_vehicles.update({el[0] for el in current_vehicles_on_border})
                    scheduled_removal_vehicles.update(current_teleported_vehicles)
                    
                    teleported_vehicles.update(current_teleported_vehicles)
                    route_ids_cache.update(self.__manage_departed_vehicles(departed_events))

                    # Se ci sono veicoli residui da pulire dai vecchi stati non validi
                    if len(self.current_invalid_edges) > 0:
                        to_remove_this_step = {veh for veh in departed_events if veh in self.current_invalid_edges}
                        departed_events = [veh for veh in departed_events if veh not in to_remove_this_step]
                        self.current_invalid_edges -= to_remove_this_step
                        for veh in to_remove_this_step:
                            traci.vehicle.remove(veh)

                    # Struttura temporanea per smistare i veicoli da inviare alle varie partizioni
                    vehicles_transfer_info = {}
                    for neighbour in self.neighbours:
                        vehicles_transfer_info[neighbour] = []

                    # Estrapola posizione esatta, velocità, e porzione rimanente del viaggio (Route)
                    with timed_block("vehicle_info_times", mode = "append"):
                        for vehicle_info in current_vehicles_on_border:
                            vehicle_info_id, vehicle_info_border = vehicle_info
                            vehicle_transfer_structure = self.__get_vehicle_info(vehicle_info_id, vehicle_info_border, self.current_step)
                            vehicles_transfer_info[vehicle_transfer_structure["to"]].append(vehicle_transfer_structure)

                    # 4) SCAMBIO DATI MULTIPROCESSO/DISTRIBUITO (Data Transfer)
                    with timed_block("comm_times", mode = "append"):
                        # Send cars: inviamo la coda di ogni neighbour usando i socket
                        with timed_block("send_times", mode = "append"):
                            for neighbour in self.neighbours:
                                self.__send_data_to_partition(vehicles_transfer_info[neighbour], neighbour)

                        # Receive cars: mettiamoci in ascolto passivo per ricevere veicoli altrui
                        with timed_block("receive_times", mode = "append"):
                            received_vehicles_raw = receive_msgs(self.__data_socket, len(self.neighbours), timeout=60)
                            if len(received_vehicles_raw) < len(self.neighbours) or os.getppid() == 1:
                                self.logger.error("Timeout receiving data from neighbours or parent died! Exiting partition.")
                                break
                            received_vehicles = [x for xs in received_vehicles_raw for x in xs]

                            # BARRIERA LOGICA DI SINCRONIZZAZIONE (Control ACKs)
                            # Permette al cluster distribuito di procedere di pari passo bloccandosi a vicenda finché tutti non sono allo step X
                            for neighbour in self.neighbours:
                                self.__send_control_to_partition({}, neighbour)
                            control_acks = receive_msgs(self.__control_socket, len(self.neighbours), timeout=60)
                            if len(control_acks) < len(self.neighbours) or os.getppid() == 1:
                                self.logger.error("Timeout receiving ACKs from neighbours or parent died! Exiting partition.")
                                break

                        # 5) INSERISCE VEICOLI RICEVUTI NEL MOTORE SUMO LOCALE
                        if received_vehicles != []:
                            with timed_block("insertion_times", mode = "append"):
                                for received_vehicle in received_vehicles:
                                    v_id = received_vehicle["vehicle_id"]
                                    if v_id in self.current_invalid_edges:
                                        try:
                                            traci.vehicle.remove(v_id)
                                        except Exception:
                                            pass

                                    # Aggiungiamo un suffisso _PartizionID alla stringa della route per prevenire collisioni
                                    new_route_id = "{}_{}".format(received_vehicle["route_id"], self.partition_id)
                                    try:
                                        traci.route.add(new_route_id, received_vehicle["route"])
                                    except Exception:
                                        pass

                                    try:
                                        traci.vehicle.add(v_id, new_route_id, departPos="last")
                                    except traci.exceptions.TraCIException:
                                        try:
                                            traci.vehicle.remove(v_id)
                                            traci.vehicle.add(v_id, new_route_id, departPos="last")
                                        except Exception as e:
                                            self.logger.warning("Could not re-add vehicle {}: {}".format(v_id, e))
                                    except Exception as e:
                                        self.logger.warning("Vehicle addition skipped for {}: {}".format(v_id, e))

                    ## MONITORAGGIO AGGIUNTIVO PER DEBUG (Opzionale)
                    if self.monitoring:
                        traffic_monitoring_pos.update(self.__monitor_partition_step(departed_events, scheduled_removal_vehicles, self.current_step))

                    if self.__debug_socket is not None:
                        data = {}
                        data_content = {}
                        data_content["timestep"] = self.current_step
                        data_content["partition"] = self.partition_id
                        data_content["vehicles"] = self.__getSimulationData()
                        data["type"] = "vehicles"
                        data["content"] = data_content
                        payload = json.dumps(data)
                        payload_len = len(bytes(payload, 'utf-8'))
                        self.__debug_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))

                    # 6) RIMOZIONE EFFETTIVA (Kill dalla mappa)
                    with timed_block("removal_times", mode = "append"):
                        for vehicle in scheduled_removal_vehicles:
                            removed_vehicles.append(vehicle)
                            traci.vehicle.remove(vehicle)
                    
                    if self.DELAY_SIM > 0:
                        time.sleep(self.DELAY_SIM)

        self.running = False
        traci.close()

        # ==============================================================================
        # FASE DI SPEGNIMENTO E STATISTICHE GLOBALI
        # ==============================================================================
        if self.__client_socket is not None:
            stats = get_thread_stats().copy()
            stats["id"] = self.partition_id
            stats["last_sim_step"] = self.current_step
            stats["removed_vehicles"] = removed_vehicles
            stats["teleported_vehicles"] = teleported_vehicles
            stats["vehicles_outside_partition"] = list(filter(lambda x: x[0] not in teleported_vehicles and x[1] not in self.border_edges_set, traffic_monitoring_pos)) if self.monitoring else []
            stats["step_times_avg"] = sum(stats.get("step_times", [0])) / simulation_time
            stats["comm_times_avg"] = sum(stats.get("comm_times", [0])) / simulation_time
            stats["border_data_times_avg"] = sum(stats.get("border_data_time", [0])) / simulation_time
            stats["teleport_data_times_avg"] = sum(stats.get("teleport_data_time", [0])) / simulation_time
            stats["manage_vehicles_times_avg"] = sum(stats.get("manage_vehicles_time", [0])) / simulation_time
            stats["manage_teleported_vehicles_times_avg"] = sum(stats.get("manage_teleported_vehicles_time", [0])) / simulation_time
            stats["vehicle_info_times_avg"] = sum(stats.get("vehicle_info_times", [0])) / simulation_time
            stats["departed_data_times_avg"] = sum(stats.get("departed_data_time", [0])) / simulation_time
            stats["manage_departed_times_avg"] = sum(stats.get("manage_departed_time", [0])) / simulation_time
            stats["monitor_partition_step_times_avg"] = sum(stats.get("monitor_partition_step_time", [0])) / simulation_time if self.monitoring else 0
            stats["removal_times_avg"] = sum(stats.get("removal_times", [0])) / simulation_time
            stats["sumo_step_times_avg"] = sum(stats.get("sumo_step_times", [0])) / simulation_time
            stats["send_times_avg"] = sum(stats.get("send_times", [0])) / simulation_time
            stats["receive_times_avg"] = sum(stats.get("receive_times", [0])) / simulation_time
            stats["insertion_times_avg"] = sum(stats.get("insertion_times", [0])) / simulation_time
            
            if (flags & LOAD_INFO) == LOAD_INFO:
                stats["vehicles_load"] = vehicles_load
                stats["vehicles_delay"] = all_delays
            
            if self.__balancer_socket is not None:
                stats["balancer_check_times_avg"] = sum(stats["balancer_check_times"]) / simulation_time if "balancer_check_times" in stats else 0
                stats["inject_state_times_avg"] = sum(stats["state_injection_times"]) / simulation_time if "state_injection_times" in stats else 0
                stats["balancer_update_times_avg"] = sum(stats["balancer_update_times"]) / simulation_time if "balancer_update_times" in stats else 0
                stats["balancer_update_times_total"] = sum(stats["balancer_update_times"]) if "balancer_update_times" in stats else 0
                stats["injections"] = all_injections

            # Pulizia dizionario prima dell'invio via socket per ridurre il payload
            for key in ["step_times", "comm_times", "border_data_time", "teleport_data_time", 
                        "manage_vehicles_time", "manage_teleported_vehicles_time", 
                        "vehicle_info_times", "removal_times", "sumo_step_times", 
                        "send_times", "receive_times", "insertion_times", 
                        "departed_data_time", "manage_departed_time", "monitor_partition_step_time"]:
                stats.pop(key, None)

            # Invio le statistiche finali del nodo al Master
            send_big_data_to_socket(self.__client_socket, self.main_info, stats, self.partition_id)
            time.sleep(10)

        self.logger.info("Simulation ended at timestep {}".format(self.current_step))
        self.__client_socket.sendto(pickle.dumps(os.getpid()), self.spawn_info)

    # ==============================================================================
    # METODI DI SUPPORTO TRA/CI, ROUTING & NETWORKING INTERNO
    # ==============================================================================

    @timed("subscriptions_time")
    def __subscribe_to_border_edges(self):
        """
        Iscrive la partizione (Tramite API C++ TraCI) agli edge stradali confinanti (border) per esser notificati istantaneamente
        quando un veicolo attraversa il bordo logico e deve essere catturato (gestito dalla funzione __manage_vehicles_on_border).
        """
        for border_edge in self.border_info.keys():
            if border_edge.startswith(":"):
                traci.lane.subscribe(border_edge, [ tc.LAST_STEP_VEHICLE_NUMBER, tc.LAST_STEP_VEHICLE_ID_LIST ])
            else:
                traci.edge.subscribe(border_edge, [ tc.LAST_STEP_VEHICLE_NUMBER, tc.LAST_STEP_VEHICLE_ID_LIST ])

    def __unsubscribe_to_border_edges(self):
        for border_edge in self.border_info.keys():
            if border_edge.startswith(":"):
                traci.lane.unsubscribe(border_edge)
            else:
                traci.edge.unsubscribe(border_edge)

    def __initialize_trips(self, depart_time=0):
        """ Legge dal file xml i viaggi (trips point-to-point) originati qui """
        self.logger.info("Initializing trips...")
        route_ids = []
        for trip in sumolib.xml.parse_fast(self._routes_file, "trip", ["id", "type", "depart", "departLane", "departSpeed", "fromTaz", "toTaz", "from", "to"], optional=True):
            from_edge = trip.attr_from
            if float(trip.depart) >= depart_time and from_edge in self.edges_set and from_edge not in self.border_info.keys():
                new_route_id = trip.id
                traci.route.add(new_route_id, [from_edge, trip.to])
                traci.vehicle.add(trip.id, new_route_id, depart=trip.depart)
                route_ids.append(new_route_id)
        return route_ids
    
    def __initialize_routes(self, depart_time=0):
        """ Legge dal file xml le route (percorsi completi pre-calcolati) originate qui ;
            estrae e inserisce in SUMO SOLO le automobili che nascono fisicamente all'interno della partizione.
        """
        self.logger.info(f"Initializing routes... {self._routes_file}")
        route_ids = []
        added_ids = set() 
        for trip in sumolib.xml.parse(self._routes_file, "vehicle"):
            route = trip.route[0]
            edges = route.edges.split()
            from_edge = edges[0]
            if float(trip.depart) >= depart_time and from_edge in self.edges_set and from_edge not in self.border_info.keys():
                if trip.id in added_ids:
                    continue
                added_ids.add(trip.id)
                new_route_id = trip.id
                try:
                    traci.route.add(new_route_id, edges)
                    traci.vehicle.add(trip.id, new_route_id, depart=trip.depart)
                    route_ids.append(new_route_id)
                except Exception as e:
                    self.logger.info("Warning: Could not add vehicle {}: {}".format(trip.id, e))
        return route_ids
    
    def __get_simulation_data(self):
        return traci.simulation.getAllSubscriptionResults()[""]
    
    @timed("departed_data_time", mode="append")
    def __get_departed_data(self):
        """ Restituisce ID dei veicoli che sono stati appena inseriti nella simulazione """
        return traci.simulation.getAllSubscriptionResults()[""][tc.VAR_DEPARTED_VEHICLES_IDS]
    
    @timed("border_data_time", mode="append")
    def __get_border_data(self):
        """ Estrapola dai sensori SUMO (edge + lane) la situazione attuale di tutti gli archi di confine """
        edge_subscriptions_data = traci.edge.getAllSubscriptionResults()
        lane_subscriptions_data = traci.lane.getAllSubscriptionResults()
        edge_subscriptions_data.update(lane_subscriptions_data)
        return edge_subscriptions_data
    
    @timed("teleport_data_time", mode="append")
    def __get_teleport_data(self):
        """ Sensori SUMO di veicoli teletrasportati per errore stradale o traffico inceppato (gridlock) """
        return traci.simulation.getAllSubscriptionResults()[""][tc.VAR_TELEPORT_ENDING_VEHICLES_IDS ]
    
    @timed("manage_departed_time", mode="append")
    def __manage_departed_vehicles(self, departed_events):
        t = set()
        for departed_vehicle in departed_events:
            t.add(traci.vehicle.getRouteID(departed_vehicle))
            self.simulated_vehicles_ids.add(int(departed_vehicle))
        return t
    
    @timed("manage_vehicles_time", mode="append")
    def __manage_vehicles_on_border(self, border_events):
        """ Crea il set con tutte le tuple (id_veicolo, id_strada_bordo) dei veicoli pronti ad uscire """
        vehicles_on_border = set()
        for subscription_key in border_events.keys():
                subscription = border_events[subscription_key]
                if subscription[tc.LAST_STEP_VEHICLE_NUMBER] > 0:
                    for vehicle_id in subscription[tc.LAST_STEP_VEHICLE_ID_LIST]:
                        if vehicle_id not in self.current_invalid_edges:
                            vehicles_on_border.add((vehicle_id, subscription_key))
        return vehicles_on_border
    
    @timed("manage_teleported_vehicles_time", mode="append")
    def __manage_teleported_vehicles(self, teleport_events):
        teleported_vehicles = set()
        for subscription in teleport_events:
            if traci.lane.getEdgeID(traci.vehicle.getLaneID(subscription)) not in self.edges_set and subscription not in self.current_invalid_edges:
                teleported_vehicles.add(subscription)
        return teleported_vehicles
    
    def __get_vehicle_info(self, vehicle_id, edge_id, current_step, _to=None):
        """
        Recupera meticolosamente da SUMO tutto lo stato vettoriale del veicolo in modo da poterlo
        congelare (marshaling/pickle), inviare al nodo X, e spawnare perfettamente identico su un'altra
        simulazione senza fargli perdere i dettagli (es: quale strada doveva prendere, ecc...).
        """
        vehicle_transfer_structure = {}
        route = traci.vehicle.getRoute(vehicle_id)
        route_id = traci.vehicle.getRouteID(vehicle_id)
        offset = traci.vehicle.getRouteIndex(vehicle_id)
        # speed = traci.vehicle.getSpeed(vehicle_id)
        
        to = self.border_info[edge_id] if _to is None else _to
        ref_border = self.internal_connections[edge_id] if edge_id.startswith(":") else edge_id
        
        # Taglia la "coda" del viaggio già effettuato. Inviamo solo la route rimanente
        remaining_route = route[route.index(ref_border):]
            
        vehicle_transfer_structure["vehicle_id"] = vehicle_id
        vehicle_transfer_structure["edge"] = edge_id
        vehicle_transfer_structure["route"] = remaining_route
        vehicle_transfer_structure["route_id"] = route_id
        vehicle_transfer_structure["offset"] = offset
        vehicle_transfer_structure["simulation_step"] = current_step
        vehicle_transfer_structure["to"] = to
        vehicle_transfer_structure["from"] = self.partition_id
        return vehicle_transfer_structure

    def __send_data_to_partition(self, data, target_partition, big=False):
        """ Invia chunk di byte UDP """
        send_big_data_to_socket(self.__client_socket, (self.neighbour_info[target_partition]["address"], self.neighbour_info[target_partition]["port"]), data, self.partition_id)

    def __send_control_to_partition(self, data, target_partition, big=False):
        """ Invia pacchetti di controllo leggeri UDP (es. barriere ACK) """
        send_big_data_to_socket(self.__client_socket, (self.neighbour_info[target_partition]["address"], self.neighbour_info[target_partition]["control_port"]), data, self.partition_id)

    def __receive_data_from_partition(self, source_partition):
        # deprecato / gestito inline con util wrapper nel loop principale
        pass

    @timed("monitor_partition_step_time", mode="append")
    def __monitor_partition_step(self, departed_vehicles_list, scheduled_removal_vehicles, current_step):
        vehicles_outside_partition = set()
        for removed_vehicle in scheduled_removal_vehicles:
            try:
                traci.vehicle.unsubscribe(removed_vehicle)
            except Exception:
                pass

        departed_vehicles_list = list(set(list(departed_vehicles_list) + list(traci.simulation.getLoadedIDList())))
        for departing_vehicle in departed_vehicles_list:
            traci.vehicle.subscribe(departing_vehicle, [tc.VAR_ROAD_ID])
        
        position_list = traci.vehicle.getAllSubscriptionResults()
        position_list = {key:val for key,val in position_list.items() if key not in scheduled_removal_vehicles}
        for vehicle_id in position_list.keys():
            if position_list[vehicle_id][tc.VAR_ROAD_ID] != "" and position_list[vehicle_id][tc.VAR_ROAD_ID] not in self.edges_set and not position_list[vehicle_id][tc.VAR_ROAD_ID].startswith(":"):
                vehicles_outside_partition.add((vehicle_id, position_list[vehicle_id][tc.VAR_ROAD_ID], self.current_step))
        return vehicles_outside_partition
    
    def __getSimulationData(self):
        vehicle_data = []
        vehicle_ids = traci.vehicle.getIDList()
        for vehicle_id in vehicle_ids:
            x, y = traci.vehicle.getPosition(vehicle_id)
            lon, lat = traci.simulation.convertGeo(x, y)
            edge_id = traci.vehicle.getRoadID(vehicle_id)
            road_id = traci.vehicle.getRouteID(vehicle_id)
            vehicle_data.append({"vehicle_id": vehicle_id, "lat": lat, "lon": lon, "edge_id": edge_id, "route_id": road_id})
        return vehicle_data
    
    def __inject_state(self, state):
        """
        Applica il nuovo shape topologico al nodo simulato durante il Load Balancing.
        Sovrascrive config locale, ricalcola confini e gestisce le transizioni dei veicoli invalidi.
        """
        self.__unsubscribe_to_border_edges() # si disiscrive dai vecchi sensori di confine
        local_edges = state["local_edges"]
        border_edges = state["border_edges"]
        self.neighbour_info = state["communication_info"]
        border_info = state["border_info"]
        transfer_structure = state["transfer_structure"]

        old_local_edges = self.edges_set
        self.history.append(old_local_edges)
        old_border_edges = self.border_edges_set
        
        # Riapplicazione dello scope 
        self.edges_set = local_edges
        self.border_edges_set = border_edges
        self.neighbours = list(self.neighbour_info.keys())
        self.neighbours.remove(self.partition_id)
        self.border_info = border_info
        self.internal_connections = {}

        # ricalcola le corsie interne
        additional_edges = {}
        for border_edge in self.border_info.keys():
            edge = self.net.getEdge(border_edge)
            incoming_edges = edge.getIncoming()
            for incoming_edge in incoming_edges:
                for incoming_conn in incoming_edges[incoming_edge]:
                    conn_id = incoming_conn.getViaLaneID()
                    additional_edges[conn_id] = self.border_info[border_edge]
                    self.internal_connections[conn_id] = border_edge

        self.border_info.update(additional_edges)
        self.__subscribe_to_border_edges()

        # Cerca tutti i veicoli che attualmente girano sulla NOSTRA CPU ma che si trovano su un arco 
        # che il PartitionManager ha appena regalato a un'altra CPU
        to_transfer = {}
        current_running_vehicles = traci.vehicle.getIDList()
        for vehicle_id in current_running_vehicles:
            vehicle_road = traci.vehicle.getRoadID(vehicle_id)
            if vehicle_road not in self.edges_set:
                for partition_id in transfer_structure.keys():
                    if partition_id not in to_transfer:
                        to_transfer[partition_id] = []
                    if vehicle_road in transfer_structure[partition_id]:
                        to_transfer[partition_id].append(self.__get_vehicle_info(vehicle_id, vehicle_road, self.current_step, partition_id))

                if self.monitoring:
                    try:
                        traci.vehicle.unsubscribe(vehicle_id)
                    except Exception:
                        pass
                traci.vehicle.remove(vehicle_id)


        to_remove = set()
        if "routes" in self._routes_file:
            for trip in sumolib.xml.parse(self._routes_file, "vehicle"):
                route = trip.route[0]
                edges = route.edges.split()
                from_edge = edges[0]

                have_been_in_previous_local_part = any([from_edge in x for x in self.history])
                if float(trip.depart) > self.current_step and from_edge in self.edges_set and not have_been_in_previous_local_part and from_edge not in self.border_info.keys():
                    new_route_id = "{}_{}".format(trip.id, self.partition_id)
                    traci.route.add(new_route_id, edges)
                    traci.vehicle.add(trip.id, new_route_id, depart=trip.depart)
                elif float(trip.depart) > self.current_step and from_edge not in self.edges_set and have_been_in_previous_local_part:
                    if traci.vehicle.getRoadID(trip.id) != "":
                        traci.vehicle.remove(trip.id)
                    else:
                        to_remove.add(trip.id) # .add invece dell'assegnazione
        else:
            for trip in sumolib.xml.parse_fast(self._routes_file, "trip", ["id", "type", "depart", "departLane", "departSpeed", "fromTaz", "toTaz", "from", "to"], optional=True):
                from_edge = trip.attr_from
                have_been_in_previous_local_part = any([from_edge in x for x in self.history])
                if float(trip.depart) > self.current_step and from_edge in self.edges_set and not have_been_in_previous_local_part and from_edge not in self.border_info.keys():
                    new_route_id = "{}_{}".format(trip.id, self.partition_id)
                    traci.route.add(new_route_id, [from_edge, trip.to])
                    traci.vehicle.add(trip.id, new_route_id, depart=trip.depart)
                elif float(trip.depart) > self.current_step and from_edge not in self.edges_set and have_been_in_previous_local_part:
                    if traci.vehicle.getRoadID(trip.id) != "":
                        traci.vehicle.remove(trip.id)
                    else:
                        to_remove.add(trip.id)
                        
        return to_remove, to_transfer

    def __log_stats(self, stats, simulation_time, flags):
        """ Routine deprecata/semplificata di stampa statistiche formattate """
        pass
