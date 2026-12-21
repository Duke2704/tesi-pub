import os
import socket
import pickle
import select

from log.logger import logger

# ==============================================================================
# CONFIGURAZIONE DEL REGISTRY
# ==============================================================================
# L'IP su cui il registry starà in ascolto. '0.0.0.0' è un indirizzo speciale
# che indica al sistema operativo di ascoltare su tutte le interfacce di rete 
# disponibili (sia locale 127.0.0.1 che indirizzi IP esterni della LAN).
REGISTRY_IP = os.getenv("REGISTRY_IP", "0.0.0.0") 

# La porta su cui il registry aspetta le connessioni UDP. 
# Viene convertita esplicitamente in intero per assicurarsi che i socket di rete
# possano utilizzarla correttamente.
REGISTRY_PORT = int(os.getenv("REGISTRY_PORT", 1111))  

if __name__ == "__main__":
    
    # ==============================================================================
    # INIZIALIZZAZIONE DEL SERVER UDP
    # ==============================================================================
    # socket.AF_INET specifica che stiamo usando indirizzi IPv4.
    # socket.SOCK_DGRAM specifica che stiamo usando il protocollo UDP (datagrammi).
    # L'UDP è preferito qui perché i messaggi di discovery/heartbeat sono piccoli 
    # e richiedono bassa latenza senza l'overhead di connessione TCP.
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    
    # Effettua il 'bind', ovvero lega fisicamente la socket all'IP e porta configurati
    # in modo da poter iniziare a ricevere messaggi in entrata su tale indirizzo.
    server_socket.bind((REGISTRY_IP, REGISTRY_PORT)) 
    logger.info("Server UDP socket binded on {}:{}".format(REGISTRY_IP, REGISTRY_PORT))

    # Lista dinamica che memorizzerà gli spawner attivi. 
    # Ogni elemento sarà una tupla del tipo (indirizzo_ip, porta).
    spawners = []

    while True: 
        # La funzione select.select viene utilizzata per l'I/O asincrono multiplexato.
        # Prende tre liste:
        # 1. Socket da leggere (in cui aspettiamo dati in arrivo) -> [server_socket]
        # 2. Socket da scrivere (ignorati) -> []
        # 3. Socket con eccezioni (ignorati) -> []
        # Questa chiamata si blocca (sospende il programma) finché non arriva almeno 
        # un pacchetto di dati sulla socket in lettura, evitando così di consumare CPU.
        readable, _, _ = select.select([server_socket], [], [])
        
        # Quando select() si sblocca, verifichiamo che il server_socket sia tra quelli 
        # che hanno ricevuto effettivamente dei dati.
        if server_socket in readable:
            # recvfrom legge fino a 60KB (1024 * 60 byte) dal buffer UDP in ingresso.
            # Restituisce il messaggio binario (msg) e l'indirizzo del mittente (add).
            msg, add = server_socket.recvfrom(1024 * 60) 
            
            # pickle.loads deserializza i byte grezzi in un oggetto Python (un dizionario).
            spawn_request = pickle.loads(msg) 
            
            # Estraiamo il tipo di richiesta (register, unregister, get) e i dati associati.
            request_type = spawn_request["type"]
            request_data = spawn_request["data"]

            # ==============================================================================
            # GESTIONE DELLE RICHIESTE
            # ==============================================================================
            
            if request_type == "register":
                # RICHIESTA DI REGISTRAZIONE:
                # Inviata da un nuovo spawner (o come heartbeat) per notificare la sua esistenza.
                logger.info("Received register request: {}".format(request_data))
                spawner_entry = (request_data["ip"], request_data["port"])
                
                # Evita di registrare duplicati nel caso in cui arrivino messaggi di heartbeat 
                # da uno spawner già censito nel registry.
                if spawner_entry not in spawners:
                    spawners.append(spawner_entry)
                else:
                    logger.info("Spawner {} already registered. Skipping duplicate.".format(spawner_entry))
                    
            elif request_type == "unregister":
                # RICHIESTA DI DEREGISTRAZIONE:
                # Inviata da uno spawner prima di spegnersi (es. segnale SIGINT) 
                # per rimuoversi dalla rete di simulazione ed evitare che gli vengano mandati job.
                logger.info("Received unregister request: {}".format(request_data))
                
                # Ricostruisce la lista filtrando (rimuovendo) lo spawner che ha richiesto l'uscita.
                spawners = [spawner for spawner in spawners if spawner != (request_data["ip"], request_data["port"])]
                logger.info("Remaining spawners: {}".format(spawners))
                
            elif request_type == "get": 
                # RICHIESTA GET (Discovery):
                # Inviata tipicamente dal Load Balancer o dal Main Coordinatore all'inizio della 
                # simulazione per ottenere l'elenco completo di tutti i nodi worker (spawner) disponibili.
                logger.info("Received get request: {}\nResponding with {} to {}".format(request_data, spawners, add))
                
                # Serializza l'intera lista di tuple degli spawner in byte e la invia
                # all'indirizzo mittente (add) da cui proveniva la richiesta "get".
                server_socket.sendto(pickle.dumps(spawners), add)
