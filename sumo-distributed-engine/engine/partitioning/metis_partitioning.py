"""
Questo modulo funge da wrapper tra la rete stradale di SUMO (.net.xml) e la libreria
METIS (implementata in C via pymetis). 
METIS è un algoritmo allo stato dell'arte per il partizionamento ottimale di grandi grafi
che minimizza il numero di "tagli" (edge cuts) pur bilanciando il peso (nodi/veicoli) 
all'interno delle singole partizioni.

Il flusso di base è:
1. Leggere la rete XML di SUMO.
2. Convertirla nel formato compresso (CSR - Compressed Storage Format) richiesto da METIS (`xadj` e `adjncy`).
3. Chiamare la funzione C `part_graph`.
4. Riconvertire il risultato in un raggruppamento di archi per SUMO.
"""

import os
import sys
import argparse
import xml.etree.ElementTree as ET

from collections import defaultdict
from pymetis import Options, part_graph
from log.logger import logger

# Costanti che definiscono le strategie per calcolare il "peso" (weight) degli archi
NO_WEIGHT = "none"
WEIGHT_ROUTE_NUM = "route-num"       # Peso in base a quante rotte (veicoli pianificati) attraversano l'arco
WEIGHT_OSM = "osm"                   # Peso in base al tipo di strada OpenStreetMap (es. autostrada pesa di più)
WEIGHT_RANDOM = "random"             # Peso casuale (utile per test/debug)
WEIGHT_FROMEDGE = "fromedge"         # Peso basato su euristiche sull'ID dell'arco (obsoleto/test)
WEIGHT_VEHICLE_LOAD = "vehicle-load" # Peso dinamico basato sul carico reale dei veicoli a runtime (Load Balancer)

# Costanti per il peso dei nodi
NODE_WEIGHT_CONNECTIONS = "connections"       # Più un incrocio ha archi connessi, più è pesante
NODE_WEIGHT_CONNECTIONS_EXP = "connexp"       # Variabile esponenziale per penalizzare fortemente il taglio di grossi incroci

weight_funs = [
    WEIGHT_ROUTE_NUM,
    WEIGHT_OSM,
    WEIGHT_RANDOM,
    WEIGHT_FROMEDGE,
]

node_weight_funs = [
    NODE_WEIGHT_CONNECTIONS,
    NODE_WEIGHT_CONNECTIONS_EXP,
]

parser = argparse.ArgumentParser()
parser.add_argument('netfile', help="SUMO network file to partition (in .net.xml format)")
parser.add_argument('numparts', type=int, help="Amount of partitions to create. Might end up being lower in the output in small graphs.")
parser.add_argument('--check-connection', action='store_true', help="Check if the graph is connected")

if 'SUMO_HOME' in os.environ:
    SUMO_HOME = os.environ['SUMO_HOME']
else:
    SUMO_HOME = "/usr/share/sumo"

tools = os.path.join(SUMO_HOME, 'tools')
logger.info("SUMO_HOME: {}".format(SUMO_HOME))
sys.path.append(os.path.join(tools))

from sumolib.net import readNet
from sumolib.net.edge import Edge
from sumolib.net.node import Node
import sumolib

def remove_empty_parts(partitions: list[int], warn: bool = True):
    """
    METIS (in caso di grafi molto piccoli o fortemente sbilanciati) potrebbe allocare 0 nodi 
    a una delle partizioni richieste, lasciando dei 'buchi' negli ID partizione restituiti (es. 0, 1, 3 - manca il 2).
    Questa funzione riassegna gli ID rendendoli contigui (0, 1, 2) per evitare errori nei loop successivi.
    """
    part_values = set(partitions)
    min_val = 0
    max_val = max(part_values)
    missing_values = set(range(min_val, max_val + 1)) - part_values
    
    if warn and len(missing_values) > 0:
        print(f"[WARN] Empty partitions: <{', '.join([str(x) for x in missing_values])}>", file=sys.stderr)
    
    offsets = {v: len([x for x in missing_values if x < v]) for v in part_values}
    return [x - offsets[x] for x in partitions]


# IL PARTITION MANAGER CHIAMA QUESTA FUNZIONE PER PARTIZIONARE LA RETE
def partition_network(
    netfile: str, numparts: int,
    weight_functions: list[str]|str = WEIGHT_ROUTE_NUM,
    node_weight_functions: list[str]|str = None,
    routefile: str = None,
    output_weights_file: str = None,
    check_connection: bool = False,
    management_folder: str = None,
    lambda_weight = None,
    lambda_node_weight = None,
):
    """
    Divide una rete SUMO in K partizioni usando METIS.

    Args:
        netfile: Percorso del file .net.xml
        numparts: Numero di partizioni desiderate K
        weight_functions: Funzione(i) usata per pesare il costo di tagliare un arco. METIS cercherà di NON tagliare archi molto pesanti.
        node_weight_functions: Funzione(i) per pesare i nodi. METIS bilancerà le partizioni affinché abbiano un peso di nodi complessivo simile.
        lambda_weight: Funzione custom Python (generalmente passata dal Load Balancer) che restituisce il traffico in real-time su un arco.
        lambda_node_weight: Funzione custom Python per il peso dei nodi.
    """
    # ... Inizializzazioni e formattazione input ...
    if weight_functions is None:
        weight_functions = []
    elif type(weight_functions) is str:
        weight_functions = [weight_functions]
    weight_functions = set(weight_functions)
    
    if node_weight_functions is None:
        node_weight_functions = []
    elif type(node_weight_functions) is str:
        node_weight_functions = [node_weight_functions]
    node_weight_functions = set(node_weight_functions)

    """
    print(f"Weight functions used: {', '.join(weight_functions)}")
    print(f"Node weight functions used: {', '.join(node_weight_functions)}")
    print(f"Lambda weight: {lambda_weight}")
    """

    if lambda_weight is not None:
        logger.info("[METIS] Modalità pesatura: DINAMICA (lambda_weight - Traffico reale dal Load Balancer)")
    else:
        logger.info(f"[METIS] Modalità pesatura STATICA: {', '.join(weight_functions) if weight_functions else 'none'}")
    
    if routefile is None and WEIGHT_ROUTE_NUM in weight_functions:
        weight_functions.remove(WEIGHT_ROUTE_NUM)
        print(f"[WARN] Needs a routefile specified to use weight option {WEIGHT_ROUTE_NUM}", file=sys.stderr)

    # Legge l'intero file xml e crea gli oggetti Python tramite la libreria sumolib
    net: sumolib.net.Net = readNet(netfile)
    nodes: list[Node] = net.getNodes()

    edge_weights = {}
    numNodes = len(nodes)

    if routefile is not None:
        routes_by_edge = _count_routes_in_edges(routefile)

    def get_edge_weight(edge: Edge) -> int:
        """
        Calcola il peso complessivo dell'arco sommando i contributi delle varie euristiche attive.
        Moltiplicato per 100 per mantenere il peso di METIS in interi positivi senza perdere precisione.
        """
        nonlocal routes_by_edge, weight_functions

        wgt = 1
        # Se siamo in "re-balancing", lambda_weight conterrà i dati veri del traffico aggiornati al timestep corrente
        if lambda_weight is not None:
            wgt += lambda_weight(edge) # LoadBalancer passa una funzione lambda che restituisce il numero esatto di veicoli reali presenti in quel secondo su quella strada.
        else:
            # Siamo nella fase iniziale (statica) pre-simulazione
            if WEIGHT_OSM in weight_functions: # in base al tipo di strada
                wgt += _get_edge_weight_osm(edge)
            if WEIGHT_ROUTE_NUM in weight_functions: # in base a quante volte si prevede di attraversa una strada, tramite route file
                wgt += _get_edge_weight_routecount(edge, routes_by_edge)
            if WEIGHT_RANDOM in weight_functions: # peso assegnato a caso
                wgt += _get_random_weight(edge)
            if WEIGHT_FROMEDGE in weight_functions:
                wgt += _get_weight_from_edge(edge)
            if WEIGHT_VEHICLE_LOAD in weight_functions:
                wgt += _get_vehicle_load_for_edge(edge)
        return int(wgt * 100)
    
    def get_node_weight(node: Node) -> int:
        """
        Calcola il peso (importanza) di un nodo / incrocio.
        """
        nonlocal routes_by_edge, node_weight_functions
        
        wgt = 1
        if lambda_node_weight is not None:
            wgt += lambda_node_weight(node)
        else:
            if NODE_WEIGHT_CONNECTIONS in node_weight_functions:
                wgt += len(node.getConnections())
            if NODE_WEIGHT_CONNECTIONS_EXP in node_weight_functions:
                wgt += len(node.getConnections()) ** 2
        return int(wgt * 100)
    
    def get_node_data(node: Node) -> tuple[list[int],list[int]]:
        """
        Restituisce i dati topologici di base del nodo per METIS:
        (1) nodi vicini (adiacenti via arco uscente/entrante)
        (2) pesi degli archi che connettono a tali vicini
        (3) peso intrinseco del nodo stesso
        """
        nonlocal edge_weights
        weights = {}

        # Consideriamo sia ingressi che uscite per mappare la rete stradale (che è un grafo orientato)
        # come un grafo non orientato simmetrico (requisito tecnico di METIS per l'ottimizzazione min-cut).
        incoming: list[Edge] = node.getIncoming()
        for edge in incoming:
            other_node = _get_other_node(edge, node)
            wgt = get_edge_weight(edge)
            weights[other_node] = wgt

        outgoing: list[Edge] = node.getOutgoing()
        for edge in outgoing:
            other_node = _get_other_node(edge, node)
            wgt = get_edge_weight(edge)
            edge_weights[edge.getID()] = wgt
            
            # Se la strada è a doppio senso (esiste un arco incoming e uno outgoing tra gli stessi due nodi), 
            # facciamo la media del peso per ottenere un singolo arco non orientato per METIS
            # poichè metis richiede un grafo NON orientato
            if other_node in weights:
                weights[other_node] = int((weights[other_node] + wgt) * 0.5)
            else:
                weights[other_node] = wgt

        nodes = list(weights.keys())
        return nodes, [weights[node] for node in nodes], get_node_weight(node)

    # Costruzione iterativa delle strutture dati di partenza
    neighbors = [None] * numNodes
    neighbor_edge_wgts = [None] * numNodes
    node_weights = [None] * numNodes
    num_neighs_total = 0
    
    # Mappatura veloce Nodo -> IndiceIntero
    nodes_dict = {node: i for i, node in enumerate(nodes)}
    
    for i, node in enumerate(nodes):
        neighs, eweights, weight = get_node_data(node)
        neighbor_edge_wgts[i] = eweights # pesi numerici di tutte le strade
        neighbors[i] = [nodes_dict[nnode] for nnode in neighs] # matrice di numeri interi che dice quali nodi sono connessi tra loro
        node_weights[i] = weight # peso del nodo
        num_neighs_total += len(neighbors[i]) 

    if check_connection:
        try:
            # Algoritmo di DFS (Depth-First Search) per verificare che la mappa stradale formi un'unica componente connessa.
            # METIS non gestisce bene le isole scollegate con opzione 'contig=True'.
            is_connected = _is_connected(neighbors)
        except RecursionError:
            print("Graph too big for connection check, will assume it is", file=sys.stderr)
            is_connected = True
        print(f"Graph connected: {is_connected}")
    else:
        print("Check connection disabled")
        is_connected = True

    # Converte le liste Python in formato array piatti in stile C (xadj, adjncy) 
    # richiesto dalla libreria binaria di METIS
    xadj, adjncy, eweights = _neighbors_to_xadj(neighbors, num_neighs_total, neighbor_edge_wgts)

    # ==============================================================================
    # ESECUZIONE ALGORITMO METIS (WRAPPER C)
    # ==============================================================================
    metis_opts = Options()
    metis_opts.contig = True # Forza METIS a restituire partizioni in cui tutti i nodi sono raggiungibili (partizioni non frammentate)
    try:
        # part_graph richiama la libreria C
        # edgecuts: numero totale dei pesi degli archi sacrificati (tagliati)
        # parts: array della stessa lunghezza dei nodi; parts[i] = ID partizione assegnata al nodo 'i'
        edgecuts, parts = part_graph(
            numparts, xadj=xadj, adjncy=adjncy,
            eweights=eweights,
            vweights=node_weights,
            recursive=False,
            options=metis_opts,
        )
    except:
        # Fallback se il grafo aveva delle piccole "isole" scollegate che fanno impazzire la modalità 'contig'
        print("[ERR] Metis error: tried to partition non-connected graph as contiguous, will return non contiguous partitions", file=sys.stderr)
        metis_opts.contig = False
        edgecuts, parts = part_graph(
            numparts, xadj=xadj, adjncy=adjncy,
            eweights=eweights,
            vweights=node_weights,
            recursive=False,
            options=metis_opts,
        )

    parts = remove_empty_parts(parts)
    actual_numparts = len(set(parts))

    # ==============================================================================
    # RICOSTRUZIONE DEGLI ARCHI (SUMO) A PARTIRE DAI NODI TAGLIATI (METIS)
    # ==============================================================================
    # Metis restituisce l'assegnazione dei NODI alle partizioni. Ma in SUMO ci servono gli ARCHI.
    # Un arco appartiene alla partizione 'P' se almeno uno dei suoi due nodi (sorgente o destinazione) appartiene a 'P'.
    edges = [set() for _ in range(actual_numparts)]
    for node, partition in zip(nodes, parts): # Accoppia ogni incrocio 'node' con la partizione assegnatagli da METIS
        nodeEdges = node.getIncoming() + node.getOutgoing()
        for e in nodeEdges:
            if e.getID() not in edges[partition]:
                edges[partition].add(e.getID())

    # Salvataggio di metadati (facoltativo/logging)
    with open(os.path.join(management_folder, "numParts.txt"), 'w', encoding='utf-8') as f:
        f.write(f"{actual_numparts}")

    for i, edge_set in enumerate(edges):
        with open(os.path.join(management_folder, f"edgesPart{i}.txt"), 'w', encoding='utf-8') as f:
            for eID in edge_set:
                print(eID, file=f)
    
    if output_weights_file is not None:
        with open(output_weights_file, 'w', encoding='utf-8') as f:
            print('{', file=f)
            for i, eid in enumerate(edge_weights):
                wgt = edge_weights[eid]
                print(f'    "{eid}": {wgt}', end="", file=f)
                if i < len(edge_weights.keys()) - 1:
                    print(',', file=f)
                else:
                    print('', file=f)
            print('}', file=f)

    return (actual_numparts, edges, edgecuts)

def _is_connected(neighbors):
    """
    Semplice esplorazione in profondità (DFS) per verificare che l'intero grafo stradale 
    sia una singola componente connessa (nessuna isola).
    """
    visited = defaultdict(bool)

    def dfs(id):
        visited[id] = True
        for neighbor in neighbors[id]:
            if not visited[neighbor]:
                dfs(neighbor)

    if not neighbors or len(neighbors) == 0:
        return True
    
    dfs(0)

    # Se dopo la scansione tutti i nodi sono marcati come visitati, il grafo è interconnesso
    return all(visited.values())

def _get_other_node(edge, node) -> Node:
    """
    Data una strada e un incrocio (nodo), restituisce l'altro incrocio ad essa connesso.
    """
    to_node: Node = edge.getToNode()
    from_node: Node = edge.getFromNode()
    return to_node if to_node.getID() != node.getID() else from_node

OSM_HIGHWAY_WEIGHTS = {
    'motorway': 15,
    'trunk': 15,
    'primary': 10,
    'secondary': 5,
    'tertiary': 1.5,
    'unclassified': 1.5,
    'residential': 1,
}

def _get_edge_weight_osm(edge: Edge):
    """
    Euristica basata sulle tag di OpenStreetMap: le autostrade tendono a portare 
    molto traffico ad alta velocità, per cui tagliarle costa carissimo, mentre dividere
    le vie residenziali è accettabile.
    """
    edge_type = edge.getType()
    split = edge_type.split('.')
    if len(split) > 1 and split[0] == 'highway' and split[1] in OSM_HIGHWAY_WEIGHTS:
        return OSM_HIGHWAY_WEIGHTS[split[1]]
    return 1

def _count_routes_in_edges(routefile: str) -> dict[str, int]:
    """
    Scansiona preventivamente il file XML delle route dei veicoli per contare quanti 
    veicoli hanno pianificato di passare su ogni singola strada.
    Questo dà a METIS una previsione statica molto forte su dove si concentrerà il carico.
    ID_strada: numero_di_veicoli_che_ci_passeranno
    """
    tree = ET.parse(routefile)
    root = tree.getroot()
    routes = root.findall("route")
    out = {}
    for route in routes:
        edges = [x for x in route.attrib["edges"].split(" ") if x != ""]
        for edge in edges:
            out[edge] = out.get(edge, 0) + 1
    return out

def _get_edge_weight_routecount(edge: Edge, routes_by_edge: dict):
    edge_id = edge.getID()
    return (routes_by_edge.get(edge_id, -5) + 5) * 10

def _get_weight_from_edge(edge: Edge):
    return int(edge.getID()[-1]) * int(edge.getID()[3])

def _get_random_weight(edge: Edge):
    import random
    return random.randint(1, 10 ** 3)

def _get_vehicle_load_for_edge(edge: Edge):
    return 0

def _neighbors_to_xadj(neighbors: list, num_edges: int, *other_lists: list) -> tuple[list, list]:
    """
    funzione di marshalling dati da Python a C.
    Funzione di trasformazione matrice sparsa -> CRS (Compressed Row Storage).
    Requisito di input della libreria METIS C. 
    `xadj[i]` punta all'indice di partenza in `adjncy` per le adiacenze del nodo 'i'.
    In questo modo si rappresentano in maniera contigua in memoria (array 1D) 
    liste di adiacenza di lunghezze variabili senza sprecare memoria.
    """
    xadj = [None] * (len(neighbors) + 1)
    adjncy = [None] * num_edges
    other_lists_out = [[None] * num_edges] * len(other_lists)

    adj_idx = 0
    for id, neigh_elements in enumerate(zip(neighbors, *other_lists)):
        xadj[id] = adj_idx
        neighs = neigh_elements[0]
        for i, neigh in enumerate(neighs):
            adjncy[adj_idx] = neigh
            if len(neigh_elements) > 1:
                for j, neigh_list in enumerate(neigh_elements[1:]):
                    other_lists_out[j][adj_idx] = neigh_list[i]
            adj_idx += 1
        xadj[id+1] = adj_idx 

    return xadj, adjncy, *other_lists_out