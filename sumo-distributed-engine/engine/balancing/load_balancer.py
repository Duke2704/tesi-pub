import os
import json
import pickle
import select
import socket
import itertools

from log.logger import logger
from multiprocessing import Queue
from utils import send_big_data_to_socket, receive_msgs

# Se il controllo rigoroso dello scambio messaggi tra i worker è abilitato (default True)
CHECK = os.getenv("CHECK", True)

class LoadBalancer():
    """
    Componente chiave dell'engine distribuito che si occupa di monitorare in tempo reale
    il carico di lavoro delle partizioni di simulazione. Quando la differenza di carico
    tra due o più partizioni supera una certa soglia, il Load Balancer calcola nuovi pesi
    per gli archi e richiede al Partition Manager di eseguire una nuova ri-partizione dinamica
    della rete, migrando così i confini (e i veicoli) a runtime per ristabilire l'equilibrio.
    """

    def __init__(self, partition_manager, num_partitions, threshold, simulation_window, socket_info, debug_socket=None, stats_socket=None):
        self.partition_manager = partition_manager # Riferimento al manager per forzare il ri-bilanciamento
        self.threshold = threshold # Tolleranza percentuale (es. 0.25) oltre la quale si interviene
        self.simulation_window = simulation_window # Durata totale della simulazione in step (es. 3600)

        self.num_partitions = num_partitions
        
        # monitoring_structure mantiene lo stato corrente di ogni partizione
        self.monitoring_structure = {}
        for i in range(num_partitions):
            self.monitoring_structure[i] = {
                "step" : -1,           # Ultimo timestep riportato dalla partizione
                "load" : -1,           # Valore di carico assoluto (es. numero di veicoli attivi)
                "edges_load" : {}      # Mappa che traccia il carico specifico per ogni singolo arco
            }

        self.queue = Queue(100) # Coda usata per sincronizzazione thread/processi
        
        # Variabili di stato per evitare che il balancer impazzisca e faccia trigger continui
        self.trigger_enabled = True
        self.last_trigger = 0
        
        # Mappa globale che accumula il carico noto per ogni edge dell'intera rete
        self.edges_load = {}

        # ==============================================================================
        # SETUP DEL SOCKET SERVER PER RICEVERE AGGIORNAMENTI
        # ==============================================================================
        socket_address = socket_info[0]
        socket_port = socket_info[1]
        logger.info("Configuring UDP server socket on port {}".format(socket_port))
        
        self.__server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Opzioni per consentire un riutilizzo rapido della porta nel caso in cui il processo muoia e rinasca
        self.__server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Rimosso SO_REUSEPORT per evitare che vecchi processi zombie intercettino i messaggi UDP di stop
        self.__server_socket.bind((socket_address, socket_port))
        
        logger.info("Server UDP socket binded on port {}".format(socket_port))
        
        # Socket opzionali per streaming di debug su grafiche esterne e raccolta statistiche
        self.debug_socket = debug_socket
        self.stats_socket = stats_socket

        # Limiti per evitare over-repartitioning: max 3 ripartizioni in tutta la simulazione
        self.max_repartitioning = 3
        self.n_repartitioning = 0
        
        # Salta un certo numero di valutazioni dopo una ripartizione (periodo di cooldown/assestamento)
        self.max_skip = 1
        self.n_skip = 0
        
        # Finestra di monitoraggio (0.05). Significa che non facciamo ripartizioni 
        # nel primissimo 5% o nell'ultimo 5% della simulazione, perché i dati sono troppo volatili
        self.monitor_window = 0.05

        # Struttura per storicizzare le metriche 
        self.stats = {}
        self.stats["monitoring_steps"] = []
        self.stats["triggered_steps"] = []

    def change_threshold(self, new_threshold):
        self.threshold = new_threshold

    def get_queue(self):
        return self.queue
    
    def get_stats(self):
        return self.stats
    
    # ==============================================================================
    # CORE LOOP DI MONITORAGGIO
    # ==============================================================================
    def start_monitoring(self):
        """
        Ciclo principale del demone Load Balancer. Resta in attesa continua dei messaggi 
        inviati periodicamente (ogni N step) dalle partizioni locali tramite UDP.
        """
        self.n_repartitioning = 0
        while True:
            # Controllo vitale: se il processo Main/Coordinatore genitore muore (PID 1 in container), 
            # il load balancer deve morire istantaneamente per evitare zombie loop
            if os.getppid() == 1:
                logger.info("[LB] Parent process died. Exiting load balancer.")
                break
                
            # Aspetta i messaggi con un timeout di 5s, così può controllare spesso se il parent è ancora vivo
            load_msgs = receive_msgs(self.__server_socket, 1, timeout=5)
            if load_msgs != []:
                partition_data = load_msgs[0]

                _type = partition_data["type"]
                _data = partition_data["data"]

                # "stop" viene inviato quando tutte le partizioni hanno completato la simulazione
                if _data == "stop":
                    self.stats_socket.send(self.stats)
                    logger.info(f"termina processo LoadBalancer")
                    break

                # Aggiorna la vista globale del carico di ogni singolo edge
                self.edges_load.update(_data["edges_load"])

                # Registra l'aggiornamento ricevuto dalla specifica partizione (identificata da "id")
                if _type == "update":
                    self.monitoring_structure[_data["id"]]["load"] = _data["load"]
                    self.monitoring_structure[_data["id"]]["step"] = _data["step"]
                    self.monitoring_structure[_data["id"]]["edges_load"] = _data["edges_load"]
                    logger.info(f"ricevuto aggiornamento da : {_data["id"]} : {self.monitoring_structure[_data["id"]]}")

                # Dopo ogni aggiornamento ricevuto, valuta se ci sono gli estremi per innescare un bilanciamento
                self.__check_trigger()


    # ==============================================================================
    # VALUTAZIONE DELLA CONDIZIONE DI TRIGGER
    # ==============================================================================
    def __check_trigger(self):
        """
        Valuta se le condizioni di disparità di carico giustificano una ripartizione (METIS re-run).
        """
        load_sum = 0
        triggered = False

        # Verifica che TUTTE le partizioni si trovino nello stesso step temporale.
        # È inutile confrontare il carico della partizione A al minuto 10 con la B al minuto 15.
        for i in range(self.num_partitions - 1):
            if self.monitoring_structure[i]["step"] == -1 or self.monitoring_structure[i]["load"] == -1 or self.monitoring_structure[i]["step"] != self.monitoring_structure[i + 1]["step"]:
                return
            
        # Cooldown finestra: se siamo all'inizio (es. <5%) o alla fine (es. >95%) ignoriamo il trigger
        logger.info(f"Checking {self.monitoring_structure[0]['step']} - {self.simulation_window * self.monitor_window} - {self.simulation_window * (1 - self.monitor_window)}")
        if self.monitoring_structure[0]["step"] <= self.simulation_window * self.monitor_window or self.monitoring_structure[0]["step"] >= self.simulation_window * (1 - self.monitor_window):
            return
        
        self.stats["monitoring_steps"].append(self.monitoring_structure[0]["step"])
            
        # Gestione del Skip/Cooldown post-ripartizione
        if self.n_repartitioning < self.max_repartitioning:
            if self.n_skip == 0:
                self.trigger_enabled = True
            elif self.trigger_enabled == False:
                self.n_skip = (self.n_skip + 1) % self.max_skip

        # Somma il carico totale di tutta la rete
        for i in range(self.num_partitions):
            load = self.monitoring_structure[i]["load"]
            load_sum += load

        # Rete completamente scarica, nessun bilanciamento necessario
        if load_sum == 0:
            return

        # Calcola il contributo percentuale (0.0 -> 1.0) di ogni partizione al carico globale
        for i in range(self.num_partitions):
            load_contrib = self.monitoring_structure[i]["load"] / load_sum
            self.monitoring_structure[i]["load_contrib"] = load_contrib

        # Genera tutte le combinazioni a due a due tra le partizioni per misurarne lo sbilanciamento (es: A-B, A-C, B-C)
        distinct_partitions = list(self.monitoring_structure.keys())
        combinations = list(itertools.combinations(distinct_partitions, 2))

        # ==============================================================================
        # TRIGGER DELLA RIPARTIZIONE DINAMICA
        # ==============================================================================
        # Controlla se la differenza di carico tra due partizioni supera la soglia consentita (threshold)
        for i in combinations:
            first = i[0]
            second = i[1]
            diff = abs(self.monitoring_structure[first]["load_contrib"] - self.monitoring_structure[second]["load_contrib"])
            
            if diff >= self.threshold and self.trigger_enabled:
                triggered = True
                self.trigger_enabled = False # Disabilita il trigger temporaneamente per il cooldown
                self.last_trigger = self.monitoring_structure[first]["step"]
                
                # Chiama il PartitionManager per rigenerare i grafi METIS basandosi sui nuovi pesi.
                # Usa le lambda function per assegnare pesi ad archi e nodi in base ai nuovi carichi registrati.
                self.partition_manager.trigger_balancing(
                    self.num_partitions, 
                    self.partition_manager.get_current_partitions(), 
                    check=CHECK, 
                    simtime=self.monitoring_structure[0]["step"], 
                    lambda_weight=self.assign_weight_to_edge, 
                    lambda_node_weight=self.assign_weight_to_node
                )
                self.n_repartitioning += 1
                self.stats["triggered_steps"].append(self.monitoring_structure[first]["step"])
                break

        # ==============================================================================
        # DEBUG LOGGING (Report)
        # ==============================================================================
        debug_msg = "MONITORING REPORT:\n\tTHRESHOLD: {}\n\t".format(self.threshold)
        for i in range(self.num_partitions):
            debug_msg += f"Partition {i}: {self.monitoring_structure[i]['load_contrib']:.2f}\n\t"
        for i in combinations:
            first = i[0]
            second = i[1]
            diff = abs(self.monitoring_structure[first]["load_contrib"] - self.monitoring_structure[second]["load_contrib"])
            debug_msg += f"{first} - {second}): {diff:.2f} - Step: {self.monitoring_structure[first]['step']}\n\t"
        debug_msg += f"Max repartitioning: {self.max_repartitioning} - Current repartitioning: {self.n_repartitioning} - Max skip: {self.max_skip} - Current skip: {self.n_skip} - Trigger enabled: {self.trigger_enabled}\n\t"
        debug_msg += f"Migration triggered: {triggered}\n\t"
        logger.info(debug_msg)

        # Invia i dati al modulo di visualizzazione live, se connesso
        if self.debug_socket:
            data = {}
            data_content = {}
            data_content["message"] = debug_msg
            data_content["trigger"] = triggered
            
            data["type"] = "load_balancer"
            data["content"] = data_content
            payload = json.dumps(data)
            payload_len = len(bytes(payload, 'utf-8'))
            self.debug_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))

        
    # ==============================================================================
    # FUNZIONI DI PESATURA METIS
    # ==============================================================================
    def assign_weight_to_edge(self, edge):
        """
        Assegna un nuovo peso (weight) a un singolo arco stradale (edge) basandosi 
        sulla mappa di carico self.edges_load popolata dalle metriche delle partizioni.
        Più un arco è congestionato, più METIS cercherà di tenerlo vicino per non separarlo.
        """
        val = self.edges_load[edge.getID()] if edge.getID() in self.edges_load else 0
        return val + 5 * 10
    

    def assign_weight_to_node(self, node):
        """
        Assegna un nuovo peso a un nodo (incrocio). 
        Il carico di un nodo è stimato come la somma del carico di tutti gli archi entranti 
        (incoming) e uscenti (outgoing) connessi ad esso.
        """
        incoming = node.getIncoming()
        outgoing = node.getOutgoing()

        incoming_load = sum([self.edges_load[edge.getID()] for edge in incoming if edge.getID() in self.edges_load]) if len(incoming) > 0 else 0
        outgoing_load = sum([self.edges_load[edge.getID()] for edge in outgoing if edge.getID() in self.edges_load]) if len(outgoing) > 0 else 0
        
        return (incoming_load + outgoing_load) * 10