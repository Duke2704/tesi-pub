import os
import json
import pickle
import shutil
import socket
import random
import sumolib

from pathlib import Path
from log.logger import logger
from multiprocessing import Pipe
from partitioning.partition import SUMOPartition
from partitioning.metis_partitioning import partition_network as partition_network_METIS


from utils import send_big_data_to_socket, receive_msgs


class PartitionManager():
    '''
    Questa classe è il cuore nevralgico della gestione spaziale della simulazione.
    I suoi compiti principali sono:
        * Suddividere l'intera rete stradale in partizioni logiche tramite l'algoritmo METIS (su grafi).
        * Identificare gli "archi di confine" (shared edges) tra partizioni adiacenti.
        * Risolvere i conflitti topologici assegnando ogni arco di confine ad un'unica partizione.
        * Stabilire i canali di comunicazione UDP tra partizioni confinanti affinché i veicoli
          possano saltare da una partizione all'altra fluidamente.
        * Gestire il processo di "Ripartizione Dinamica" (triggerato dal Load Balancer) durante la simulazione.
    '''

    MANAGEMENT_FOLDER = os.path.join(Path(os.path.abspath(__file__)).parent.parent.parent, "management_folder")   
    
    # Variabili di configurazione lette dall'ambiente
    DEBUG = os.getenv("DEBUG", False)
    PIPE_PATH = os.getenv("NAMED_PIPE", '/tmp/parallelumo')
    WEIGHT_FUNCTION = os.getenv("WEIGHT_FUNCTION", "osm")
    PREFIX = os.getenv("PREFIX", "osm")

    def __init__(self, network_file, route_file, debug_socket=None, spawners=[]): 
        # File core della simulazione (rete xml di SUMO e percorsi dei veicoli)
        self.network_file = network_file
        self.route_file = route_file
        self.simulation_folder = os.path.dirname(network_file)

        # Mappe che contengono informazioni di rete (IP/Porte) per far comunicare le partizioni
        self.partitions_info = {}
        self.status_channels = {}

        # Mappe che tracciano l'assegnazione corrente degli archi alle partizioni
        self.current_partitioning = {}
        self.current_partitions = []

        self.state_comm_map = None
        self.port_start = None
        # Socket UDP dedicato per comunicare cambi di stato alle partizioni (es: stop, update_state)
        self._state_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        # Socket per inviare dati in tempo reale all'interfaccia grafica web
        self.__client_socket = debug_socket 
        
        # Lista delle tuple (IP, porta) dei nodi worker fisici disponibili
        self.__spawners = spawners

        logger.info("Partition Manager initialized with the following parameters:")
        logger.info("\tNetwork file: {}".format(self.network_file))
        logger.info("\tRoute file: {}".format(self.route_file))
        logger.info("\tManagement folder: {}".format(self.MANAGEMENT_FOLDER))

        # Pulisce vecchi file di gestione (grafi metis generati in run passate)
        self.__clean_management_folder()


    def inject_status(self, part_idx, state):
        """
        Invia asincronamente un nuovo 'stato di configurazione' a una partizione specifica
        sulla sua porta UDP di stato. Utilizzato principalmente durante il ribilanciamento dinamico
        per comunicare alla partizione quali archi cedere e a chi.
        """
        logger.info("Injecting status for partition {} to {}: {}".format(part_idx, (self.state_comm_map[part_idx]["address"], self.state_comm_map[part_idx]["port"]), state))
        send_big_data_to_socket(self._state_socket, (self.state_comm_map[part_idx]["address"], self.state_comm_map[part_idx]["port"]), state, "man")


    def get_current_partitions(self):
        """
        Restituisce la lista degli oggetti partizione attuali.
        Richiamato dal Load Balancer per ottenere i dati di contesto prima di ribilanciare.
        """
        return self.current_partitions


    def trigger_balancing(self, num_partitions, partitions, method="random", check=True, simtime=-1, lambda_weight=None, lambda_node_weight=None):
        """
        Funzione cruciale che esegue il re-bilanciamento del carico a runtime.
        1. Ferma temporaneamente tutte le simulazioni.
        2. Ricalcola le partizioni (METIS) basandosi sui nuovi pesi (lambda_weight).
        3. Calcola il "diff" (struttura di trasferimento) tra la vecchia assegnazione e la nuova.
        4. Inietta (inject) nelle partizioni fisiche le direttive per cedere il controllo 
           dei veicoli che si trovano sugli archi riassegnati.
        """
        logger.info("Triggering balancing...")

        # 1. Manda un comando di STOP sincronizzato alle partizioni, dicendo loro di fermarsi
        # al tempo di simulazione (simtime) + 20 step (piccolo margine per consentire la sincronizzazione).
        for partition_id in self.current_partitioning.keys():
            send_big_data_to_socket(self._state_socket, (self.state_comm_map[partition_id]["address"], self.state_comm_map[partition_id]["port"]), {"type" : "stop_simtime", "stop_simtime": simtime + 20}, id="man")

        # Salva un backup della configurazione topologica prima di chiamare METIS
        old_partitioning = self.current_partitioning.copy()
        
        # 2. Chiama l'algoritmo di split (METIS) con le lambda functions che iniettano il carico attuale del traffico
        _, _, _, _, partition_info, communication_info, net = self.partition_network(num_partitions, method, check, lambda_weight, lambda_node_weight)

        # 3. Mappatura "Similarity Score": METIS rigenera le partizioni assegnando ID casuali (0, 1, 2...). 
        # Per minimizzare la quantità di dati trasferita (migrazione di veicoli), cerchiamo di associare 
        # il nuovo ID generato da METIS all'ID del Worker fisico che possiede il grafo più simile a quello vecchio.
        partitions_mapping_table = {}
        to_discard = []
        for new_p_idx in partition_info.keys():
            new_partitions_edges = partition_info[new_p_idx]["local_edges"]
            max_similarity_score = -1
            max_similarity_score_idx = -1
            log = []
            for old_p_idx in old_partitioning.keys():
                if old_p_idx in to_discard: # Questo worker è già stato assegnato a un'altra nuova partizione
                    continue
                logger.info("Comparing partition {} with partition {}".format(new_p_idx, old_p_idx))
                
                old_partitions_edges = old_partitioning[old_p_idx]["local_edges"]
                
                # Jaccard / Intersection over Size. Quanti archi in comune?
                similarity_score = len(set(new_partitions_edges).intersection(set(old_partitions_edges))) / len(new_partitions_edges)
                log.append((new_p_idx, old_p_idx, similarity_score))
                
                if similarity_score > max_similarity_score:
                    max_similarity_score = similarity_score
                    max_similarity_score_idx = old_p_idx
            
            # Aggiorna lo stato globale con la nuova assegnazione per quel worker ottimizzato
            self.current_partitioning[max_similarity_score_idx] = partition_info[new_p_idx]
            to_discard.append(max_similarity_score_idx) 
            partitions_mapping_table[new_p_idx] = max_similarity_score_idx

        logger.info("Partitions mapping table: {}".format(partitions_mapping_table))
        # Identifica i worker non più utilizzati (es. se METIS riduce il numero di partizioni)
        unused_workers = set(old_partitioning.keys()) - set(partitions_mapping_table.values())
        for unused_idx in unused_workers:
            self.current_partitioning[unused_idx] = {"local_edges": [], "border_edges": {}}

        # 4. Creazione della Struttura di Trasferimento (Transfer Structure).
        # Calcola la differenza tra old_partitioning e self.current_partitioning
        # Risponde alla domanda: "Worker X, quali archi devi cedere al Worker Y?"
        transfer_structure = {}
        for partition_id in old_partitioning.keys():
            transfer_structure[partition_id] = {}
            for local_edge in old_partitioning[partition_id]["local_edges"]:
                # Se l'arco non è più tuo...
                if local_edge not in self.current_partitioning[partition_id]["local_edges"]:
                    for new_partition_id in self.current_partitioning.keys():
                        if new_partition_id not in transfer_structure[partition_id].keys() and new_partition_id != partition_id:
                            transfer_structure[partition_id][new_partition_id] = []
                        
                        # ...cerca a quale worker è stato assegnato, e imposta il task di trasferimento
                        if new_partition_id != partition_id and local_edge in self.current_partitioning[new_partition_id]["local_edges"]:
                            transfer_structure[partition_id][new_partition_id].append(local_edge)

        # Generazione mappa al ripartizionamento

        # try:
        #     import multiprocessing as _mp
        #     from viz.partition_chart import generate_partition_map
        #     new_edge_sets = [self.current_partitioning[i]["local_edges"] for i in sorted(self.current_partitioning.keys())]
        #     rebalance_pdf = f"partition_map_rebalance_step_{simtime}.pdf"
        #     logger.info(f"[CHART] Generazione mappa di ripartizionamento: {rebalance_pdf}...")
        #     chart_proc = _mp.Process(target=generate_partition_map, args=(self.network_file, new_edge_sets, rebalance_pdf))
        #     chart_proc.start()
        # except Exception as e:
        #     logger.warning(f"[CHART] Impossibile generare partition chart per step {simtime}: {e}")


        # Invia l'update della nuova geometria della rete all'interfaccia grafica (per ridisegnare la mappa live)
        if self.DEBUG: 
            partitions_waliases = {}
            for partition_id in partition_info.keys():
                partitions_waliases[partitions_mapping_table[partition_id]] = partition_info[partition_id]

            logger.info("Sending partition information to server...")
            data = {}
            data["type"] = "partitions_def"
            data["content"] = json.dumps(partitions_waliases)
            payload = json.dumps(data)
            payload_len = len(bytes(payload, 'utf-8'))
            self.__client_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))

        # Mappa communication_info con Physical IDs
        phys_comm_info = {}
        for log_id, info in communication_info.items():
            phys_comm_info[partitions_mapping_table[log_id]] = info

        # 5. Invia fisicamente (UDP Inject) la direttiva di re-shaping ai processi worker attivi
        for partition_id in partition_info.keys():
            mapping = partitions_mapping_table[partition_id] 
            partition = partition_info[partition_id] 
            
            new_state = {} 
            new_state["type"] = "inject_state" 
            new_state["local_edges"] = partition["local_edges"]
            new_state["border_edges"] = list(partition["border_edges"].keys()) 
            new_state["communication_info"] = phys_comm_info 
            
            # Mappa rapida: arco -> IP:Porta per i veicoli che saltano le partizioni
            new_state["border_info"] = {edge: partitions_mapping_table[part] for edge, part in partition["border_edges"].items()}
            new_state["transfer_structure"] = transfer_structure[mapping]

            self.inject_status(mapping, new_state) 

        # Invia direttiva di svuotamento ai worker inutilizzati
        for unused_idx in unused_workers:
            new_state = {}
            new_state["type"] = "inject_state"
            new_state["local_edges"] = []
            new_state["border_edges"] = []
            new_state["communication_info"] = phys_comm_info
            new_state["border_info"] = {}
            new_state["transfer_structure"] = transfer_structure[unused_idx]
            self.inject_status(unused_idx, new_state)


    def partition_network(self, num_partitions, weight_function, check=True, lambda_weight=None, lambda_node_weight=None):
        '''
        Invocato all'inizio e a ogni ribilanciamento
        Esegue la ripartizione matematica del grafo della rete stradale e assegna coerentemente gli archi 
        condivisi a una singola partizione per evitare che la simulazione duplichi i veicoli.

        Input:
            * num_partitions: numero di frammenti in cui dividere la mappa
        Returns:
            * Tuple con tutti i dati topologici (archi locali, archi di bordo, mappa delle partizioni)
        '''
        partitions = []
        discarded_edges = [] # Archi isolati non raggiungibili da nessuna partizione

        # CHIAMA LA FUNZIONE METIS (non richiama se stessa, confusione) -> sistemato
        # (Libreria in C esterna specializzata nel partizionamento ottimo di grafi sparsi)
        actual_numparts, edge_sets, edgecuts = partition_network_METIS(os.path.join(self.simulation_folder, "{}.net.xml".format(self.PREFIX)), num_partitions, check_connection=True, management_folder=self.MANAGEMENT_FOLDER, weight_functions=weight_function, lambda_weight=lambda_weight, lambda_node_weight=lambda_node_weight)

        # crea oggeto rete
        net = sumolib.net.readNet(os.path.join(self.simulation_folder, "{}.net.xml".format(self.PREFIX)))
        
        # Scopre quali archi METIS ha tagliato (assegnandoli in potenziale sharing tra due partizioni)
        part_shared_edges, flat_shared_edges, edge_based, neighbours = self.__check_shared_edges(edge_sets)
        # part_shared_edges : archi contesi raggruppati per partizione
        # flat_shared_edges : elenco globale degli archi contesi
        # edge_based : per ogni arco dice chi se lo contende
        # neighbours : chi confina con chi (partizioni)


        # Regola ferrea: ogni arco "shared" verrà forzosamente assegnato come 'local' 
        # a una sola partizione e diventerà 'border' per l'altra.
        partition_info = {}
        communication_info = [[]] * actual_numparts # matrice N*N
        for partition_id in range(actual_numparts):
            partition_skeleton = {}
            # Rimuove temporaneamente gli archi condivisi per riassegnarli logicamente dopo
            partition_skeleton["local_edges"] = list(filter(lambda edge: edge not in part_shared_edges.get(partition_id, []), edge_sets[partition_id])) 
            partition_skeleton["border_edges"] =  {}
            partition_info[partition_id] = partition_skeleton
            communication_info[partition_id] = [None] * actual_numparts

        def assign_edge(edge, explored, partition_info, assigned_edge, edge_based, flat_shared_edges, net):
            """
            Funzione ricorsiva di flood-fill o navigazione topologica stradale.
            Prende un arco condiviso, esplora i suoi collegamenti successivi (outgoing edges), 
            cerca di capire a quale partizione sia più coerente assegnarlo in base a dove sta andando il traffico, 
            ed evita cicli infiniti tenendo traccia degli edge già 'explored'.
            """
            adjacent_partitions = []
            destination_partitions = {}
            assigned = []
            edge = net.getEdge(edge) 
            
            outgoing_edges = edge.getOutgoing() 
            explored.add(edge.getID()) 
            assigned.append(edge.getID())

            for outgoing_edge in outgoing_edges:
                if outgoing_edge.getID() in explored: # Salta per evitare dead loop A->B->C->A
                    continue

                if outgoing_edge.getID() in flat_shared_edges:
                    if outgoing_edge.getID() not in assigned_edge: 
                        assigned_rec = assign_edge(outgoing_edge.getID(), explored, partition_info, assigned_edge, edge_based, flat_shared_edges, net)
                        assigned = assigned + assigned_rec

                    adjacent_partitions.append(assigned_edge[outgoing_edge.getID()])
                    destination_partitions[outgoing_edge.getID()] = assigned_edge[outgoing_edge.getID()]

                else:
                    for partition_id, partition_edges in enumerate(edge_sets): 
                        if outgoing_edge.getID() in partition_edges:
                            adjacent_partitions.append(partition_id)
                            destination_partitions[outgoing_edge.getID()] = partition_id

            sharing_partitions = edge_based[edge.getID()]
            adjacent_partitions = list(filter(lambda p: p in sharing_partitions, adjacent_partitions))
            
            # Euristica: assegna l'arco conteso alla partizione con cui è più connesso a livello di outgoing edges.
            most_connected = self.__get_most_connected_partition(adjacent_partitions) if len(adjacent_partitions) > 0 else sharing_partitions[0]
            sharing_partitions.remove(most_connected)
            
            # Applica l'assegnazione finale
            partition_info[most_connected]["local_edges"].append(edge.getID()) # assegna la edge al vincitore
            assigned_edge[edge.getID()] = most_connected
            
            # Imposta gli outgoing cross-partition come 'border_edges' (punto di uscita veicoli)
            for outgoing_edge in destination_partitions.keys():
                if destination_partitions[outgoing_edge] != most_connected:
                    partition_info[most_connected]["border_edges"][outgoing_edge] = destination_partitions[outgoing_edge]
            for remaining_partition in sharing_partitions:
                partition_info[remaining_partition]["border_edges"][edge.getID()] = most_connected

            return assigned
        
        to_be_explored = list(flat_shared_edges.copy())
        assigned_edge = {}
        i = 0
        while len(to_be_explored) > 0:
            # Continua fino a che tutti gli archi condivisi (border edges) sono stati 
            # distribuiti tra i worker.
            assigned = assign_edge(to_be_explored[0], set(), partition_info, assigned_edge, edge_based, flat_shared_edges, net)
            to_be_explored = list(filter(lambda e: e not in assigned, to_be_explored))
            i += 1

        neighbours = {}
        for partition_id in range(actual_numparts):
            neighbours[partition_id] = set()
            neighbours[partition_id].update(set(partition_info[partition_id]["border_edges"].values()))

        # Crea gli endpoint logici delle pipe nel caso in cui i processi girassero in memoria condivisa
        # Utile solo in mono nodo
        for neighbour_start in neighbours.keys():
            for neighbour_end in neighbours[neighbour_start]: # per ogni partizione prende l'altro estremo
                if communication_info[neighbour_start][neighbour_end] is None: # se non esiste ancora la pipe
                    end_a, end_b = Pipe() 
                    communication_info[neighbour_start][neighbour_end] = end_a
                    communication_info[neighbour_end][neighbour_start] = end_b

        # Crea la vera mappa fisica dei socket (assegnazione IP e allocazione porte UDP)
        # per la comunicazione worker-to-worker.
        neighbour_comm_map = {}
        state_comm_map = {}
        if self.port_start is None:
            self.port_start = random.randint(10000, 20000) # Generata una sola volta all'avvio
        port_start = self.port_start
        for neighbour in neighbours.keys(): 
            # Round Robin: assegna uniformemente la simulazione distribuita ai nodi fisici disponibili (spawners)
            spawner = self.__spawners[neighbour % len(self.__spawners)] 
            
            neighbour_entry = {}
            neighbour_entry["address"]          = spawner[0]  # [0] significa prendere IP dalla tupla IP:porta
            neighbour_entry["port"]             = port_start + neighbour # Traferimento auto/vetture
            neighbour_entry["control_port"]     = port_start + neighbour + 1000 # Heartbeats, SYNC
            neighbour_entry["state_port"]       = port_start + neighbour + 2000 # Ricezione ribilanciamenti

            state_entry = {}
            state_entry["address"]              = spawner[0]
            state_entry["port"]                 = port_start + neighbour + 2000
            
            neighbour_comm_map[neighbour] = neighbour_entry # mappa per il Thread
            state_comm_map[neighbour] = state_entry # mappa completa per il manager

        if self.state_comm_map is None: 
            self.state_comm_map = state_comm_map

        logger.info(neighbour_comm_map) 
        logger.info(state_comm_map)

        for partition_id in range(actual_numparts):
            logger.info("-------- Partition {} information --------".format(partition_id))
            logger.info("Edges: {}".format(set(partition_info[partition_id]["local_edges"])))
            logger.info("Border edges: {}".format(partition_info[partition_id]["border_edges"]))


        # Controlli di sanità matematici e topologici (Sanity Checks post-METIS)
        if check:
            checks = []
            checks.append(self.__check_1(partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges))
            checks.append(self.__check_2(partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges))
            checks.append(self.__check_3(partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges))
            checks.append(self.__check_4(partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges))

            logger.info("Discarded edges: {}".format(discarded_edges))     
            if not all(checks):
                raise Exception("Partitioning checks failed")

        # Memorizza lo stato corretto e definitivo per essere accessibile dall'esterno
        for partition_id in range(actual_numparts):
            self.current_partitioning[partition_id] = partition_info[partition_id]

        return partitions, actual_numparts, edge_sets, discarded_edges, partition_info, neighbour_comm_map, net


    def create_partitions(self, num_partitions, check=True, lambda_weight=None):
        """
        Involucro di alto livello usato all'avvio (fase 0) per preparare la simulazione.
        Chiama partition_network per generare la topologia.
        """
        partitions = []
        partitions, actual_numparts, edge_sets, discarded_edges, partition_info, communication_info, net = self.partition_network(num_partitions, self.WEIGHT_FUNCTION, check=check, lambda_weight=lambda_weight)

        for partition_id in partition_info.keys():
            partition = partition_info[partition_id]
            self.status_channels[partition_id] = Pipe() 

        self.current_partitions = partitions

        if self.DEBUG:
            logger.info("Sending partition information to server...")
            data = {}
            data["type"] = "partitions_def"
            data["content"] = json.dumps(partition_info)
            payload = json.dumps(data)
            payload_len = len(bytes(payload, 'utf-8'))
            self.__client_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))

        return partition_info, communication_info, actual_numparts, edge_sets, discarded_edges


    # ==============================================================================
    # BLOCCO DEI CONTROLLI DI VALIDITÀ GEOMETRICA
    # ==============================================================================

    def __check_1(self, partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges):
        '''
        Verifica di Completezza (Coverage): assicura che NESSUN arco condiviso (border_edge)
        venga perso durante la divisione. Tutti devono finire o in una partizione o scartati legalmente.
        '''
        flat_border_edges = set()
        for partition in partition_info.values():
            for border_edge in partition["border_edges"].keys():
                flat_border_edges.add(border_edge)

        check_1 = all(item in flat_border_edges or item in discarded_edges for item in flat_shared_edges)
        if check_1:
            logger.info("Check #1 (coverage): OK")
        else:
            logger.info("Check #1 (coverage): FAILED")
            logger.info("Not covered edges: {}".format(set(flat_shared_edges) - set(flat_border_edges)))

        return check_1


    def __check_2(self, partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges):
        '''
        Verifica Logica dei Connessi: assicura che ogni "shared_edge" sia stato formalmente 
        acquisito (local_edge) da UNA E UNA SOLA partizione, e risulti "straniero" (border_edge) 
        per tutte le altre partizioni con cui lo condivideva prima.
        '''
        check_2 = True
        for shared_edge in flat_shared_edges:
            if not check_2:
                break

            partition_involved_wlocal = []
            partition_involved_wborder = []
            for partition in partition_info.values():
                if shared_edge in partition["local_edges"]:
                    partition_involved_wlocal.append(partition)
                if shared_edge in partition["border_edges"].keys():
                    partition_involved_wborder.append(partition)

            ground_truth = edge_based[shared_edge]
            # Controllo combinato incrociato
            if (
                len(partition_involved_wlocal) == 1 and
                len(partition_involved_wborder) == 1 and
                len(partition_involved_wlocal) + len(partition_involved_wborder) == len(ground_truth) and
                all(partition_id in partition_involved_wlocal or partition_id in partition_involved_wborder for partition_id in ground_truth)
                ):
                check_2 = False
            
        if check_2:
            logger.info("Check #2 (partition correctness): OK")
        else:
            logger.info("Check #2 (partition correctness): FAILED")

        return check_2

    
    def __check_3(self, partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges):
        '''
        Verifica dell'Insieme del Vicinato (Neighbourhood completeness):
        Verifica che i confinanti derivati dagli archi border (chi è il destinatario di ogni arco_uscita)
        non formino collegamenti "impossibili" con vicini non fisicamente presenti.
        '''
        check_3 = True
        errors = []
        for partition_id in partition_info.keys():
            partition = partition_info[partition_id]
            neighbours_check = set()
            for border in partition["border_edges"].keys():
                neighbours_check.add(partition["border_edges"][border])

            if not neighbours_check.issubset(neighbours[partition_id]):
                check_3 = False
                errors.append([partition_id, neighbours_check, neighbours[partition_id]])

        if check_3:
            logger.info("Check #3 (neighbours): OK")
        else:
            logger.info("Check #3 (neighbours): FAILED")
            logger.info("Errors: {}".format(errors))

        return check_3
    

    def __check_4(self, partition_info, flat_shared_edges, edge_based, neighbours, discarded_edges):
        '''
        Verifica delle Intersezioni (Overlapping edges):
        Assicura che per ogni partizione, la lista degli archi locali (local) 
        non si sovrapponga MAI alla lista degli archi di bordo (border). 
        Un arco non può essere di proprietà esclusiva (local) e contemporaneamente arco di fuga (border).
        '''
        check_4 = True
        errors = []
        for partition_id in partition_info.keys():
            if set(partition_info[partition_id]["local_edges"]).intersection(partition_info[partition_id]["border_edges"].keys()):
                check_4 = False
                errors.append({"partition_id": partition_id, "overlap": set(partition_info[partition_id]["local_edges"]).intersection(partition_info[partition_id]["border_edges"].keys())})

        if check_4:
            logger.info("Check #4 (overlapping): OK")
        else:
            logger.info("Check #4 (overlapping): FAILED")
            logger.info("Errors: {}".format(errors))

        return check_4


    def __get_most_connected_partition(self, adjacent_partitions):
        '''
        Prende in input una lista di partizioni adiacenti (con possibili duplicati 
        in base a quante strade portano lì). Restituisce la partizione che compare più spesso,
        ovvero quella verso cui questo arco porta il maggior flusso di traffico.
        '''
        return max(adjacent_partitions, key=adjacent_partitions.count)

    
    def __get_adjacent_partitions(self, shared_edge, edge_sets, flat_shared_edges, net, explored=set()):
        '''
        Trova la lista di tutte le partizioni "raggiungibili" a partire da un determinato arco stradale condiviso.
        '''
        adjacent_partitions = []
        destination_partitions = {}
        edge = net.getEdge(shared_edge)
        outgoing_edges = edge.getOutgoing()
        explored.add(shared_edge)

        for outgoing_edge in outgoing_edges:
            if outgoing_edge.getID() in flat_shared_edges:
                if outgoing_edge.getID() not in explored:
                    adj, _ = self.__get_adjacent_partitions(outgoing_edge.getID(), edge_sets, flat_shared_edges, net, explored)
                    most_connected = self.__get_most_connected_partition(adj)
                    adjacent_partitions.append(most_connected)
                    destination_partitions[outgoing_edge.getID()] = most_connected
            else:
                for partition_id, partition_edges in enumerate(edge_sets):
                    if outgoing_edge.getID() in partition_edges:
                        adjacent_partitions.append(partition_id)
                        destination_partitions[outgoing_edge.getID()] = partition_id

        return adjacent_partitions, destination_partitions


    def __clean_management_folder(self):
        '''
        Svuota la cartella di management rimuovendo i vecchi grafi METIS (.graph, .part.2).
        '''
        logger.info("Cleaning management folder ...")
        for file in os.listdir(self.MANAGEMENT_FOLDER):
            if os.path.isdir(os.path.join(self.MANAGEMENT_FOLDER, file)):
                shutil.rmtree(os.path.join(self.MANAGEMENT_FOLDER, file))
            else:
                os.remove(os.path.join(self.MANAGEMENT_FOLDER, file))


    def __check_shared_edges(self, partitions):
        '''
        Analizza i set grezzi restituiti da METIS per trovare tutti gli archi che METIS 
        ha diviso brutalmente e che compaiono in più partizioni contemporaneamente.
        Crea le strutture per risolverli.
        '''
        shared_edges = {}
        edge_based_sharing = {}
        raw_shared_edges = set()
        neighbours = {}

        for i in range(len(partitions)):
            for element in partitions[i]:
                for j in range(len(partitions)):
                    # Cerca l'arco nelle partizioni successive per evitare check duplicati
                    if j > i and element in partitions[j]:
                        if i not in shared_edges:
                            shared_edges[i] = []
                        if j not in shared_edges:
                            shared_edges[j] = []
                        if i not in neighbours:
                            neighbours[i] = set()
                        if j not in neighbours:
                            neighbours[j] = set()

                        # Salva chi contende l'arco
                        edge_based_sharing[element] = [i, j]
                        raw_shared_edges.add(element)
                        shared_edges[i].append(element)
                        shared_edges[j].append(element)
                        
                        # Stabilisce che i due nodi sono vicini
                        neighbours[i].add(j)
                        neighbours[j].add(i)

        return shared_edges, raw_shared_edges, edge_based_sharing, neighbours   