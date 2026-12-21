import ast
import json
import pickle
import select
from log.logger import logger

# ==============================================================================
# UTILITY FUNCTIONS PER LA RETE
# ==============================================================================

def check_shared_edges(partitions):
    '''
    Identifica gli archi (edges) di confine condivisi tra le varie partizioni.
    Questi "border edges" sono fondamentali perché i veicoli che li attraversano
    devono essere scambiati fisicamente tra due processi (simulazioni traci) separati.

    Args:
        partitions: Lista di liste, dove ogni sottolista contiene gli ID degli archi
                    appartenenti a quella specifica partizione.

    Returns:
        shared_edges: Dizionario che mappa ogni partizione alla sua lista di archi condivisi
                      es: { 0: [edge1, edge2], 1: [edge1, edge3] }
        raw_shared_edges: Insieme (Set) globale di tutti gli archi di confine dell'intera rete
    '''
    shared_edges = {}
    raw_shared_edges = set()
    
    # Doppio loop per confrontare ogni partizione con tutte le successive
    for i in range(len(partitions)):
        for element in partitions[i]:
            for j in range(len(partitions)):
                # Evita di confrontare una partizione con se stessa e simmetrie (j > i)
                if j > i and element in partitions[j]:
                    raw_shared_edges.add(element)
                    
                    # Inizializza le liste nel dizionario se non esistono
                    if i not in shared_edges:
                        shared_edges[i] = []
                    if j not in shared_edges:
                        shared_edges[j] = []

                    # Aggiunge l'arco condiviso ad entrambe le partizioni confinanti
                    shared_edges[i].append(element)
                    shared_edges[j].append(element)

    logger.info("Shared edges: {}".format(raw_shared_edges))
    logger.info("Shared edges per partitions: {}".format(shared_edges))

    return shared_edges, raw_shared_edges


def set_default(obj):
    """
    Funzione di supporto per JSON serialization.
    JSON non supporta nativamente il tipo di dato 'Set' in Python, quindi 
    questo helper lo converte in 'List' prima di serializzarlo.
    """
    if isinstance(obj, set):
        return list(obj)
    if obj is None:
        return ""
    raise TypeError

def send_big_data_to_socket(sock, target, data, id, threshold = 1024 * 40):
    """
    Invia dizionari di dati arbitrariamente grandi tramite UDP.
    Poiché i pacchetti UDP hanno un limite rigido di dimensione, se il dato serializzato
    supera il 'threshold' (es. 40 KB), viene spezzettato in frammenti (chunks) che verranno
    poi riassemblati dal ricevente usando il message 'id'.
    
    Ogni messaggio segue il formato custom: <id>%<flag>%<chunk>
    dove flag = '0' indica l'ultimo frammento, '1' indica che ci sono altri frammenti.
    
    Args:
        sock: Oggetto socket da cui inviare.
        target: Tupla (ip, porta) della destinazione.
        data: Il dato (tipicamente un dizionario) da inviare.
        id: Identificatore univoco del messaggio (fondamentale per riassemblare i frammenti).
        threshold: Dimensione massima di ogni payload UDP (default ~40 KB).
    """
    serialized_data = pickle.dumps(data)  # Serializza l'oggetto Python in byte
    data_size = len(serialized_data)
    
    # Se il dato è più piccolo della soglia, lo inviamo in un unico pacchetto
    if data_size <= threshold:
        message_id = id
        # '0' indica the non ci sono frame successivi
        message = f"{message_id}%0%".encode() + serialized_data
        sock.sendto(message, target)
    else:
        # Il dato è troppo grande, deve essere frammentato
        message_id = id
        chunk_size = threshold - 50  # Si lascia spazio (50 byte) per l'overhead di rete e l'header testuale
        for i in range(0, data_size, chunk_size):
            chunk = serialized_data[i:i + chunk_size]
            
            # Se siamo all'ultimo pezzo, flag è 0, altrimenti 1
            flag = 0 if i + chunk_size >= data_size else 1
            
            # Concatena l'header codificato al byte-chunk puro
            message = f"{message_id}%{flag}%".encode() + chunk
            sock.sendto(message, target)


def receive_msgs(socket, num_msg, timeout = None):
    """
    Resta in ascolto sul socket e riassembla i pacchetti UDP frammentati da 'send_big_data_to_socket'.
    Termina e restituisce il risultato solo quando ha completamente ricevuto 'num_msg' messaggi.
    
    Args:
        socket: Il socket su cui ascoltare.
        num_msg: Il numero totale di messaggi completi attesi.
        timeout: Timeout in secondi per l'ascolto (se None si blocca all'infinito, 
                 vitale impostarlo a 15s per evitare blocchi permanenti - deadlock).
    
    Returns:
        msgs: Lista degli oggetti Python deserializzati e pronti all'uso.
    """
    buffer = {} # Accumulatore temporaneo dei frammenti (chiave = message_id)
    msgs = [] # Lista di messaggi finali completati
    num_msg_received = 0
    already_received = set() # Evita duplicazioni se pacchetti erranti arrivano due volte

    # Continua ad ascoltare fino a ricevere il numero desiderato di messaggi
    while num_msg_received < num_msg:
        # Usa select() per evitare busy-waiting e consumare CPU mentre si aspetta la rete
        readable, _, _ = select.select([socket], [], [], timeout)

        # Se readable è vuoto, il timeout è scaduto senza ricevere dati
        if not readable:
            return msgs

        if socket in readable:
            data = socket.recv(1024 * 60) # Legge fino a 60KB
            
            # Parsing dell'header formato da due segni % (<id>%<flag>%<data>)
            header_end = data.index(b'%', 0)  
            second_percent = data.index(b'%', header_end + 1)  
            
            header = data[:second_percent].decode() # Es. "id_123%1"
            chunk = data[second_percent + 1:] # Il resto sono i byte veri e propri
            message_id, more = header.split('%')
            
            if message_id not in buffer:
                buffer[message_id] = b''
            buffer[message_id] += chunk # Aggiunge il frammento corrente

            if message_id in already_received:
                logger.info("Message from {} already received".format(message_id))

            # Se more == '0', significa che questo era l'ultimo frammento per questo message_id
            if more == '0':
                try:
                    # Rimuove dal buffer (pop) e converte i byte accumulati in un oggetto Python
                    final_message = pickle.loads(buffer.pop(message_id))
                    num_msg_received += 1
                    msgs.append(final_message)
                    already_received.add(message_id)
                except Exception as e:
                    logger.error(f"Error while unpickling message {message_id}: {e}\n")
    # logger.info(f"messaggio ricevuto: {msgs}")
    return msgs

# ==============================================================================
# UTILITY SIMULAZIONE EVENTI (INCIDENTI)
# ==============================================================================
accidents_idx = 0
def cause_accident(traci, step, edgeID, laneID, duration = 1000.0, debug_socket = None):
    """
    Funzione ausiliaria per generare artificialmente incidenti nel traffico
    inserendo forzatamente un veicolo fermo su un arco di strada (edge).
    
    Viene utilizzata per testare l'algoritmo di ri-bilanciamento del carico:
    un incidente crea una coda di veicoli e aumenta drammaticamente il carico (load) 
    in quella partizione, forzando l'intervento del Load Balancer.
    """
    global accidents_idx
    crashed_vehid = "111999111{}".format(accidents_idx)
    crashed_road = edgeID
    crashed_lane = laneID
    route_id = "crashed_route_{}".format(accidents_idx)
    
    # Calcola il punto medio (pos) della strada dove generare l'incidente
    length = traci.lane.getLength("{}_{}".format(crashed_road, crashed_lane))
    
    # Inserisce una nuova route composta dal solo segmento incidentato
    traci.route.add(route_id, [crashed_road])
    logger.info("Vehicle {} is going to crash on edge {} lane {} at pos {} at ts {}".format(crashed_vehid, crashed_road, crashed_lane, length/2, step + 1))
    
    # "Spawna" un veicolo a velocità zero e lo forza a restare fermo con setStop()
    traci.vehicle.add(crashed_vehid, route_id, depart=step + 1, departLane=crashed_lane, departSpeed=0, departPos=length/2)
    traci.vehicle.setStop(crashed_vehid, crashed_road, pos=length/2, duration=duration, laneIndex = crashed_lane)

    accidents_idx += 1

    # Segnala al server di debugging (es. interfaccia grafica di controllo) che c'è stato un incidente
    if debug_socket:
        shape = traci.lane.getShape(crashed_road + "_" + crashed_lane)
        # Converte coordinate cartesiane in Geo(Lat, Lon) per la mappa
        lon, lat = traci.simulation.convertGeo(*shape[int(len(shape)/2)])
        data = {}
        data_content = {}
        data_content["timestep"] = step
        data_content["edgeID"] = edgeID
        data_content["laneID"] = laneID
        data_content["lat"] = lat
        data_content["lon"] = lon
        data_content["duration"] = duration
        
        data["type"] = "accident"
        data["content"] = data_content
        payload = json.dumps(data)
        payload_len = len(bytes(payload, 'utf-8'))
        debug_socket.sendall(("{}%{}".format(payload_len, payload)).encode('utf-8'))