#!/usr/bin/env python3
"""
unisci_output.py
Unifica gli output XML generati dalle partizioni distribuite SUMO
estraendo e calcolando SOLO i campi strettamente necessari per i 3 grafici della pipeline:
1. Summary Plot: time, running, waiting, teleports
2. Emission Chart: time, vehicle id, x, y, CO2 (con deduplicazione)
3. Traffic Chart: vehicle id, route edges
"""

import collections
import os
import sys
import glob
import time
import shutil
import xml.etree.ElementTree as ET

def cleanup_partial_files(files, output_file):
    """
    Rimuove i file parziali solo se il file di output unificato esiste e non è vuoto.
    """
    if os.path.exists(output_file) and os.path.getsize(output_file) > 0:
        deleted_count = 0
        for f in files:
            # Non cancellare se coincide con il file di output
            if f != output_file and os.path.exists(f):
                try:
                    os.remove(f)
                    deleted_count += 1
                except Exception as e:
                    print(f"[WARN] Impossibile eliminare {f}: {e}")
        print(f"[CLEANUP] Rimossi {deleted_count} file parziali per liberare spazio.")
    else:
        print(f"[WARN] Pulizia annullata: {output_file} non trovato o vuoto.")


def merge_summary_files(pattern, output_file):
    files = sorted(glob.glob(pattern))
    if not files:
        print(f"[SUMMARY MERGE] Nessun file trovato per il pattern: {pattern}")
        return False
    
    if len(files) == 1:
        print(f"[FAST-COPY] 1 sola partizione per summary, copia in {output_file}")
        os.rename(files[0], output_file)
        return True
    
    merged_data = {}
    
    for filepath in files:
        if not os.path.exists(filepath) or os.path.getsize(filepath) == 0:
            continue
        try:
            for event, step in ET.iterparse(filepath, events=('end',)):
                if step.tag != 'step':
                    continue
                time_val = step.get('time')
                if time_val is None:
                    step.clear()
                    continue
                
                # Leggiamo solo ed esclusivamente i dati richiesti da plotXMLAttributes.py
                running = int(step.get('running', 0))
                waiting = int(step.get('waiting', 0))
                teleports = int(step.get('teleports', 0))

                if time_val not in merged_data:
                    merged_data[time_val] = {
                        'running': running,
                        'waiting': waiting,
                        'teleports': teleports
                    }
                else:
                    d = merged_data[time_val]
                    d['running'] += running
                    d['waiting'] += waiting
                    d['teleports'] += teleports
                
                step.clear()
        except Exception as e:
            print(f"[WARN] Errore nella lettura di {filepath}: {e}")
            
    if not merged_data:
        return False

    with open(output_file, 'w', encoding='utf-8') as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<summary xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/summary_file.xsd">\n')
        for time_val in sorted(merged_data.keys(), key=float):
            d = merged_data[time_val]
            f.write(f'    <step time="{time_val}" running="{d["running"]}" waiting="{d["waiting"]}" teleports="{d["teleports"]}"/>\n')
        f.write('</summary>\n')
        
    print(f"[SUMMARY MERGE] Creato con successo {output_file} ({len(merged_data)} step)")
    cleanup_partial_files(files, output_file)
    
    return True


# ================================================
def merge_emission_files(pattern, output_file):
    files = sorted(glob.glob(pattern))
    if not files:
        print(f"[EMISSION MERGE] Nessun file trovato per il pattern: {pattern}")
        return False
        
    if len(files) == 1:
        print(f"[FAST-COPY] 1 sola partizione per emissioni, copia in {output_file}")
        os.rename(files[0], output_file)
        return True
        
    merged_timesteps = {}
    
    for filepath in files:
        if not os.path.exists(filepath) or os.path.getsize(filepath) == 0:
            continue
        try:
            for event, timestep in ET.iterparse(filepath, events=('end',)):
                if timestep.tag != 'timestep':
                    continue
                time_val = timestep.get('time')
                if time_val is None:
                    timestep.clear()
                    continue
                
                if time_val not in merged_timesteps:
                    merged_timesteps[time_val] = {}
                
                # Deduplicazione sicura (se un veicolo è presente in 2 partizioni allo stesso step, ne tiene 1)
                for vehicle in timestep.findall('vehicle'):
                    veh_id = vehicle.get('id')
                    if veh_id is not None:
                        merged_timesteps[time_val][veh_id] = ET.tostring(vehicle, encoding='unicode')
                
                timestep.clear()
        except Exception as e:
            print(f"[WARN] Errore nella lettura di {filepath}: {e}")
            
    if not merged_timesteps:
        return False

    with open(output_file, 'w', encoding='utf-8') as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<emission-export>\n')
        for time_val in sorted(merged_timesteps.keys(), key=float):
            f.write(f'    <timestep time="{time_val}">\n')
            for veh_id in sorted(merged_timesteps[time_val].keys()):
                f.write(f'        {merged_timesteps[time_val][veh_id].strip()}\n')
            f.write('    </timestep>\n')
            del merged_timesteps[time_val]  # Libera memoria progressivamente
        f.write('</emission-export>\n')
        
    print(f"[EMISSION MERGE] Creato con successo {output_file}")
    cleanup_partial_files(files, output_file)
    return True

def merge_route_files(pattern, output_file):
    files = sorted(glob.glob(pattern))
    if not files:
        print(f"[ROUTE MERGE] Nessun file trovato per il pattern: {pattern}")
        return False
        
    if len(files) == 1:
        print(f"[FAST-COPY] 1 sola partizione per rotte, copia in {output_file}")
        os.rename(files[0], output_file)
        return True
        
    veh_routes = {}
    
    for filepath in files:
        if not os.path.exists(filepath) or os.path.getsize(filepath) == 0:
            continue
        try:
            for event, vehicle in ET.iterparse(filepath, events=('end',)):
                if vehicle.tag != 'vehicle':
                    continue
                vid = vehicle.get('id')
                if not vid:
                    vehicle.clear()
                    continue
                
                dep = float(vehicle.get('depart', 0.0))
                arr = float(vehicle.get('arrival', dep))
                r = vehicle.find('route')
                edges_str = r.get('edges', '') if r is not None else vehicle.get('edges', '')
                edges = edges_str.split()
                
                if vid not in veh_routes:
                    veh_routes[vid] = {
                        'depart': dep,
                        'arrival': arr,
                        'edges': list(edges),
                        'edge_set': set(edges)
                    }
                else:
                    veh_routes[vid]['depart'] = min(dep, veh_routes[vid]['depart'])
                    veh_routes[vid]['arrival'] = max(arr, veh_routes[vid]['arrival'])
                    # Aggiunge solo le strade non ancora presenti
                    for edge in edges:
                        if edge not in veh_routes[vid]['edge_set']:
                            veh_routes[vid]['edges'].append(edge)
                            veh_routes[vid]['edge_set'].add(edge)
                
                vehicle.clear()
        except Exception as e:
            print(f"[WARN] Errore nella lettura di {filepath}: {e}")
            
    if not veh_routes:
        return False

    with open(output_file, 'w', encoding='utf-8') as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<routes xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/routes_file.xsd">\n')
        for vid, data in sorted(veh_routes.items(), key=lambda item: item[1]['depart']):
            edges_joined = " ".join(data['edges'])
            f.write(f'    <vehicle id="{vid}" depart="{data["depart"]:.2f}" arrival="{data["arrival"]:.2f}">\n')
            f.write(f'        <route edges="{edges_joined}"/>\n')
            f.write(f'    </vehicle>\n')
        f.write('</routes>\n')
        
    print(f"[ROUTE MERGE] Creato con successo {output_file} ({len(veh_routes)} veicoli unici)")
    cleanup_partial_files(files, output_file)

    return True


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: python3 unisci_output.py <cartella_simulazione>")
        sys.exit(1)
        
    simulation_folder = sys.argv[1]
    results_dir = os.path.join(simulation_folder, "results")
    
    if not os.path.exists(results_dir):
        print(f"[ERROR] Cartella risultati non trovata: {results_dir}")
        sys.exit(1)
        
    print(f"Avvio NUOVA unione dei file in: {results_dir}\n")
    time.sleep(1)
    
    s1 = merge_summary_files(
        os.path.join(results_dir, "summary_output_*.xml"), 
        os.path.join(results_dir, "summary_output.xml")
    )
    s2 = merge_emission_files(
        os.path.join(results_dir, "emission_output_*.xml"), 
        os.path.join(results_dir, "emission_output.xml")
    )
    s3 = merge_route_files(
        os.path.join(results_dir, "vehicle-route_output_*.xml"), 
        os.path.join(results_dir, "vehicle-route_output.xml")
    )
    
    if all([s1, s2, s3]):
        print("[SUCCESS] Unione completata con successo!")
    else:
        print("[WARN] Nessun output generato.")