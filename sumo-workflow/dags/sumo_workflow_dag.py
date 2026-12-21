import os
import subprocess
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.utils.session import create_session
import json

# Tasks import
from task.osmGet import download_osm_network
from task.osmBuild import build_sumo_network
from task.randomTrips import generate_random_trips
from task.sumoConfig import generate_sumo_configuration
from task.uTurnRemoval import remove_u_turn
from task.polyGeneration import generate_taz_poly
from task.tazGeneration import generate_taz
from task.sumoRun import sumo_run, choose_output_task
from task.summaryOutput import plot_summary_plot
from task.emissionOutput import plot_emission_chart
from task.networkGrid import generate_network_grid
from task.trafficOutput import plot_traffic_chart
from task.ODMatrixCreation import generate_od_matrix
from task.TripsGeneration import generate_trips
from task.generateVType import generate_vtype
from task.computePartitions import compute_partitions
from datetime import datetime, timezone

def ssh_run(command, desc="", timeout=30):
    print(f"[SSH] {desc}: {command}...")
    res = subprocess.run([
        "ssh", "-i", "/tmp/id_rsa_thesis",
        "-o", "StrictHostKeyChecking=accept-new",
        "-o", "ConnectTimeout=10",
        "fdelduca@fdelduca-master.mmwunibo.it",
        command
    ], capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0 and "grep" not in command and "kill" not in command: # errore se diverso da zero a parte se il comando era kill o grep
        print(f"[SSH WARN] Return code {res.returncode}: {res.stderr.strip()}")
    elif res.stdout:
        print(f"[OUTPUT {desc}]:\n{res.stdout}")
    return res.stdout.strip()


@dag(
    dag_id="sumo_workflow",
    start_date= datetime(2023, 1, 1),
    default_args={
        "retries": 0,
    },
    schedule=None,
    catchup=False,
    max_active_runs=1,
    description="Workflow for SUMO simulation",
    params={
        # Simulation params
        "coords": [11.354214556820773, 44.49751593484077,
                   11.365851767666792, 44.50353511432116],
        "carOnlyNetwork": True,
        "decal": False,
        "duration": 3600,
        "elevation": False,
        "leftHand": False,
        "poly": True,
        "publicTransport": False,
        "roadTypes": {},
        "vehicles": {},
        "osm": "",
        "osmMirror": "https://overpass-api.de/api/interpreter",
        "mono": False,
        # General params
        "output_folder": "/opt/airflow/simulation_folder/",
        "use_cache": False,
        "use_dua_iterate": False,   # Di default usa il duarouter classico
        "dua_iterations": 30,
        "prefix": "osm",
        "tiles": 1,
        "gzip": False,
        "area_per_partition_km2": 1,
        "strategy": "area",
        "nodes_pp": "2000",
        # Output attivi
        "output": {
            "summary": True,
            "vehicle-route": True,
            "emission": True,
        },
    },
)
def sumo_workflow():
    """
    This workflow handles all the steps required to execute a SUMO simulation. 
    Its main steps comprises network creation, traffic demand modelling, simulation execution and results extraction.
    The workflow can be customized by tweaking properly the several parameters
    """

    osm_data = download_osm_network()
    out_dir = osm_data["output_dir"]


    n_partitions = compute_partitions(osm_data) # usa solo la mappa quindi può partire in parallelo
    net_data = build_sumo_network(output_dir=out_dir, network_files=osm_data["network_files"]) # usa la mappa e genera la sumo map con netconvert
    net_clean = remove_u_turn(output_dir=out_dir, network_files=net_data["network_files"]) # usa la net di sumo e rimuove le inversioni a U
    grid_data = generate_network_grid(output_dir=out_dir, network_files=net_clean["network_files"]) # usa solo la rete, attende però che sia modificata da Remove_U_turn per avere la rete aggioornata
    taz_poly = generate_taz_poly(output_dir=out_dir, network_files=net_clean["network_files"], traffic_files={}) # usa la rete e legge gli shapefiles di Bologna e Porto per creare i poly con PolyConvert
    taz_data = generate_taz(output_dir=out_dir, network_files=net_clean["network_files"], traffic_files=taz_poly["traffic_files"]) # con il file dei poligoni e la rete usa edgesInDistricts per asegnare le strade alle TAZ 
    od_data  = generate_od_matrix(output_dir=out_dir, network_files=net_clean["network_files"], traffic_files=taz_data["traffic_files"]) # usa fcd e taz district per generare OD matrix
    vtype_data = generate_vtype(output_dir=out_dir, traffic_files=od_data["traffic_files"]) # crea il tag del veicolo perchè i viaggi della matrice sono fatti da car e altrimenti non riconosce il tag
    trips_data = generate_trips(output_dir=out_dir,network_files=net_clean["network_files"], traffic_files=vtype_data["traffic_files"]) # usa vtype, rete e od per generare i viaggi
    sim_config = generate_sumo_configuration(output_dir=out_dir,network_files=net_clean["network_files"], traffic_files=trips_data["traffic_files"]) # genera la configurazione sumo usando tutti i file, vtype, rete, route

    @task(task_id="run_distributed_simulation")
    def run_distributed_simulation(num_partitions, output_dir, **kwargs):
        import subprocess
        import time
        import socket
        import pickle
        import os
        import shutil
        
        print("=" * 60)
        print(f"[START] Starting Distributed SUMO Simulation with {num_partitions} partitions...")
        print("=" * 60)
        
        # Il problema è che la chiave viene montata nel container docker in read only da master a container, in /tmp/id_rsa_mounted, tramite docker compose
        # Essendo :ro l'utente airflow non ne può cambiare i permessi, e poichè nel master il proprietario è fdelduca, l'id proprietario è quello anche nel container
        # uid=1670400090(fdelduca), mentre id utente airflow ha id 1000.
        # quindi airflow non può utilizzare quella chiave, ma la può leggere e quindi se la copia, diventando proprietario della sua copia,
        # cambia i permessi, poichè ssh necessita di permessi stretti, poi la può usare.
        key_source = "/tmp/id_rsa_mounted"
        key_dest = "/tmp/id_rsa_thesis"
        if os.path.exists(key_source):
            try:
                shutil.copyfile(key_source, key_dest)
                os.chmod(key_dest, 0o600)
                print(f"[OK] Container SSH key prepared at {key_dest} (mode 0600)")
            except Exception as e:
                print(f"[WARN] Error preparing container SSH key: {e}")


        # prepara indirizzi da passare al distribuito, che deve interagire con il master, non con il container 
        host_output_dir = output_dir.replace("/opt/airflow/simulation_folder/", "/home/fdelduca/tesi/sumo-workflow/simulation_folder/")
        route_file = f"{host_output_dir}/fixed_routes.rou.xml"

        

        # Step 1: Clean zombie processes
        print("[STEP 1/6] Cleaning zombie processes...")
        ssh_run("pkill -9 -f '[e]ngine/main.py' 2>/dev/null || true; pkill -9 -f '[s]pawner.py' 2>/dev/null || true; pkill -f '[r]egistry.py' 2>/dev/null || true; true; pkill -9 -f '[s]umo' 2>/dev/null || true", "Cleanup zombies")

        time.sleep(2)


        print("[STEP 2/6] Starting new Registry daemon on Master...")
        
        # </dev/null è FONDAMENTALE per far vivere il demone dopo la chiusura di SSH
        start_reg_cmd = (
            "nohup /home/fdelduca/tesi/venv_thesis/bin/python3 "
            "/home/fdelduca/tesi/sumo-distributed-engine/engine/registry.py "
            "> /home/fdelduca/tesi/sumo-distributed-engine/logs/registry_console.log 2>&1 < /dev/null &"
        ) # < /dev/null è necessario per occupare lo stdin, come se scollegassi il tubo
        ssh_run(start_reg_cmd, "Start registry")
        time.sleep(2)




        # Step 3: Launch Spawners
        # worker_ips = ["192.168.17.53", "192.168.17.55"]
        worker_ips= Variable.get("spawner_ips", deserialize_json=True) # prende ip dei worker dalla variabile airflow
        print(f"spawner trovati: {worker_ips}")
        needed_ips = worker_ips[:min(num_partitions, len(worker_ips))] # prende dalla lista fino al minimo tra i due valori
        mono=kwargs.get("params", {}).get("mono")
        balancing="True"
        if(mono):
            print(f"esecuzione monolitica:")
            needed_ips[0]=worker_ips[0]
            print(f"esecuzione monolitica su nodo {needed_ips}")
            balancing="False"
            print("balancer disattivato")


        
        print(f"[STEP 3/6] Starting Spawners on {len(needed_ips)} nodes: {needed_ips}") # starta spwner su ogni macchina e gli dice che il registry si trova in 192.168.17.113:1111
        for ip in needed_ips:
            target_ip = "fdelduca-master.mmwunibo.it" if ip == "127.0.0.1" else ip # traduce ip di loopback (container) nel master
            spawner_ip = "192.168.17.113" if target_ip in ["127.0.0.1", "fdelduca-master.mmwunibo.it"] else target_ip
            print(f"start spawner in {spawner_ip}")
            cmd = ["ssh", "-i", "/tmp/id_rsa_thesis", 
                   "-o", "StrictHostKeyChecking=accept-new", 
                   f"fdelduca@{target_ip}", 
                   f"export SUMO_HOME=/usr/share/sumo && export SPAWNERIP={spawner_ip} && export REGISTRY_IP=192.168.17.113 export REGISTRYIP=192.168.17.113 && export REGISTRY_PORT=1111 export REGISTRYPORT=1111 && export SIM_FOLD=/home/fdelduca/tesi/sumo-workflow/simulation_folder && cd /home/fdelduca/tesi/sumo-distributed-engine && nohup /home/fdelduca/tesi/venv_thesis/bin/python3 engine/spawner.py > /home/fdelduca/tesi/sumo-distributed-engine/logs/spawner_console.log 2>&1 &"]
            subprocess.Popen(cmd)

        
        # Step 4: Wait for registry to have expected spawners
        print("[STEP 4/6] Waiting for spawners to register...")
        expected_spawners = len(needed_ips)
        spawners = []
        for _ in range(30): # 30 tentativi a intervalli di 2 secondi
            try:
                # crea socker udp
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sock.settimeout(2)
                # richiede al server la lista degli spawner registrati fino a quel momento
                sock.sendto(pickle.dumps({"type": "get", "data": {}}), ("fdelduca-master.mmwunibo.it", 1111))
                spawners = pickle.loads(sock.recv(1024 * 60)) # alloca 60KB di buffer per ricevere la lista
                if len(spawners) >= expected_spawners:
                    print(f"[OK] Spawners registered: {spawners}")
                    break
            except Exception:
                pass
            time.sleep(2)

        if len(spawners) < expected_spawners:
            raise Exception(f"Spawners non pronti. Attesi {expected_spawners}, trovati {len(spawners)}")

        # print(f"spawners: {spawners}")
                    
        # Step 5: cambia i permessi in modo che airflow, master e worker possano tutti lavorarci, copiare file...
        print("[STEP 5/6] Setting permissions on simulation folder...")
        ssh_run(f"sudo chmod -R 777 {host_output_dir}", "chmod", timeout=15) # funziona perchè chmod è in sudoers per fdelduca
        
        sim_duration = int(kwargs.get("params", {}).get("duration", 3600))
        print(f"[INFO] Simulation Duration: {sim_duration}s")
        python_cmd = (
            f"import sys; "
            f"sys.path.insert(0, '/home/fdelduca/tesi/sumo-distributed-engine/engine'); "
            f"from main import run_simulation as sim; "
            f"sim(simulation_folder='{host_output_dir}', num_partitions={num_partitions}, "
            f"route_file='{route_file}', "
            f"simulation_time={sim_duration}, visualization=True, partition_check=True); sys.exit(0)"
        )
        
        ssh_cmd = [
            "ssh",
            "-i", "/tmp/id_rsa_thesis",
            "-o", "StrictHostKeyChecking=no",
            "fdelduca@fdelduca-master.mmwunibo.it",
            f"export SUMO_HOME=/usr/share/sumo && "
            f"export PROJECT_FOLDER=/home/fdelduca/tesi/sumo-distributed-engine && "
            f"export REGISTRY_IP=192.168.17.113 export REGISTRYIP=192.168.17.113 && "
            f"export REGISTRY_PORT=1111 export REGISTRYPORT=1111 && "
            f"export HOST_IP=fdelduca-master.mmwunibo.it && "
            f"export BALANCING={balancing} && "
            f"export BALANCING_THRESHOLD=0.25 && "
            f"export BALANCER_UPDATE_PACE=100 && "
            f"/home/fdelduca/tesi/venv_thesis/bin/python3 -u -c \"{python_cmd}\""
        ]
        
        print(f"[CMD] {' '.join(ssh_cmd[:6])} ...")

        # permette di creare un processo in background, che crea un flusso di dati con cui si può interagire
        process = subprocess.Popen(
            ssh_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1
        )
        
        TIMEOUT_SECONDS = 2700  # 45 minutes
        start_time = time.time()
        
        output_lines = []
        try:
            for line in iter(process.stdout.readline, ''): # fragile
                elapsed = int(time.time() - start_time)
                line = line.rstrip()
                if line:
                    print(f"[SIM t+{elapsed}s] {line}")
                    output_lines.append(line)
                
                if elapsed > TIMEOUT_SECONDS:
                    print(f"[ERROR] Simulation exceeded {TIMEOUT_SECONDS}s timeout! Killing...")
                    process.kill()
                    ssh_run("pkill -9 -f 'engine/main.py' 2>/dev/null; pkill -9 -f 'sumo' 2>/dev/null; echo 'Killed remote process'", "Timeout cleanup")
                    raise Exception(f"Simulation timed out after {TIMEOUT_SECONDS} seconds")
                    
                if process.poll() is not None: # Se ha finito restituisce l'exit code (non è più None)
                    break
        finally:
            process.stdout.close()
        
        returncode = process.wait() # attende la terminazione del processo
        
        print("=" * 60)
        print(f"[RESULT] Process exited with code: {returncode}")
        print(f"[RESULT] Total time: {int(time.time() - start_time)} seconds")

        # TERMINA SPAWNERS
        for ip in needed_ips:
            target_ip = "fdelduca-master.mmwunibo.it" if ip == "127.0.0.1" else ip # traduce ip di loopback (container) nel master
            spawner_ip = "192.168.17.113" if target_ip in ["127.0.0.1", "fdelduca-master.mmwunibo.it"] else target_ip
            print(f"kill spawner in {spawner_ip}")
            cmd = ["ssh", "-i", "/tmp/id_rsa_thesis", "-o", "StrictHostKeyChecking=accept-new", f"fdelduca@{target_ip}", "pkill -f [e]ngine/spawner.py 2>/dev/null || true"]
            try:
                subprocess.run(cmd, timeout=10, check=False)
            except Exception as e:
                print(f"[WARN] Impossibile eseguire pkill su {target_ip}: {e}")
        
        print("[POST] Checking results directory...")
        ssh_run(f"ls -la {host_output_dir}/results/ 2>/dev/null || echo 'No results directory found'", "Check results")
        print("=" * 60)
        
        # if returncode == 0:
        #     print("[POST] Preparing XML outputs for Airflow plotting...")
        #     ssh_run(f"python3 /home/fdelduca/tesi/sumo-distributed-engine/unisci_output.py {host_output_dir}", "Prepare XMLs", timeout=120)
        # else:
        #     raise Exception(f"Distributed simulation run failed with exit code {returncode}")
            
        # results_dir = os.path.join(output_dir, "results")
        # return {
        #     "summary": os.path.join(results_dir, "summary_output.xml"),
        #     "emission": os.path.join(results_dir, "emission_output.xml"),
        #     "traffic": os.path.join(results_dir, "vehicle-route_output.xml")
        # }


        # output_params = kwargs.get("params", {}).get("output", {})
        # results_dir = os.path.join(output_dir, "results")
        # outputs = {}
        # if output_params.get("summary", False):
        #     outputs["summary"] = os.path.join(results_dir, "summary_output.xml")
        # if output_params.get("emission", False):
        #     outputs["emission"] = os.path.join(results_dir, "emission_output.xml")
        # if output_params.get("vehicle-route", False):
        #     outputs["vehicle-route"] = os.path.join(results_dir, "vehicle-route_output.xml")
        # print(f"[OUTPUTS] File di simulazione registrati: {list(outputs.keys())}")
        # return outputs

        if returncode != 0:
            raise Exception(f"Distributed simulation run failed with exit code {returncode}")
        
        return output_dir


    @task(task_id="merge_outputs")
    def merge_outputs(output_dir, **kwargs):

        host_output_dir = output_dir.replace("/opt/airflow/simulation_folder/", "/home/fdelduca/tesi/sumo-workflow/simulation_folder/")
        
        print(f"[MERGE] Inizio unione dei file XML da {host_output_dir}...")
        # Aumentiamo il timeout a 600 secondi per star tranquilli con le mappe enormi
        ssh_run(f"python3 /home/fdelduca/tesi/sumo-distributed-engine/unisci_output.py {host_output_dir}", "Merge XMLs", timeout=600)

        output_params = kwargs.get("params", {}).get("output", {})
        results_dir = os.path.join(output_dir, "results")
        outputs_dict = {}
        
        if output_params.get("summary", False):
            outputs_dict["summary"] = os.path.join(results_dir, "summary_output.xml")
        if output_params.get("emission", False):
            outputs_dict["emission"] = os.path.join(results_dir, "emission_output.xml")
        if output_params.get("vehicle-route", False):
            outputs_dict["vehicle-route"] = os.path.join(results_dir, "vehicle-route_output.xml")
            
        print(f"[OUTPUTS] File di simulazione uniti: {list(outputs_dict.keys())}")
        return outputs_dict


    @task.branch(task_id="choose_output_task")
    def choose_output_task(outputs_dict):
        task_list = []
        if not outputs_dict:
            return []
        
        if "summary" in outputs_dict:
            task_list.append("plot_summary_plot")
            
        if "emission" in outputs_dict:
            task_list.append("plot_emission_chart")
            
        if "vehicle-route" in outputs_dict:
            task_list.append("plot_traffic_chart")
            
        print(f"[BRANCH] Task grafici attivati: {task_list}")
        return task_list

    sim_dir = run_distributed_simulation(num_partitions=n_partitions, output_dir=out_dir, simulation_files=sim_config["traffic_files"])
    outputs = merge_outputs(sim_dir)
    

    plots = [
        plot_summary_plot(output_dir=out_dir, simulation_outputs=outputs, charts_dir="charts"),
        plot_emission_chart(output_dir=out_dir, simulation_outputs=outputs, charts_dir="charts", network_files=grid_data["network_files"]),
        plot_traffic_chart(output_dir=out_dir, simulation_outputs=outputs, charts_dir="charts", network_files=grid_data["network_files"])
    ]


    decidi_output = choose_output_task(outputs)
    decidi_output >> plots


sumo_workflow()