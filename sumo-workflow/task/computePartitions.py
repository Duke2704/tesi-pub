import os
import math
import logging
import pyproj
import pandas as pd
import geopandas as gpd
import shapely
import shapely.geometry
import shapely.geometry
import xml.etree.ElementTree as ET
from shapely.ops import transform
from airflow.decorators import task

logger = logging.getLogger("airflow.task")

def calculate_area_partitions(coords, area_per_partition_m2=1_000_000):
    try:
        if not coords or len(coords) < 4:
            logger.warning("[PARTITION AREA] Coords missing or invalid. Falling back to default (2).") # default due partizioni
            return 2
        geom_wgs84 = shapely.geometry.box(coords[0], coords[1], coords[2], coords[3])
        gdf=gpd.GeoDataFrame(index=[0], crs="EPSG:4326", geometry=[geom_wgs84])
        metriche=gdf.to_crs(epsg=32632) # cambia sistema di riferimento, sistema per Italia
        area_m2=abs(metriche.geometry.area.iloc[0])
        num_parts = max(1, math.ceil(area_m2 / area_per_partition_m2))
        area_km2 = area_m2 / 1_000_000.0
        logger.info(f"[PARTITION AREA] Real Geodesic Area: {area_km2:.2f} km² ({area_m2:.0f} m²) | Threshold: {area_per_partition_m2/1e6:.3f} km²/partition -> Partitions: {num_parts}")
        if num_parts >8:
            return 8 # impostato numero massimo di partizioni perchè nel distribuito, con troppe partzioni, si bloccava allo step 0.
        return num_parts
    except Exception as e:
        logger.error(f"[PARTITION AREA] Error calculating area partitions: {e}")
        return 2 # Safe fallback



# =============================================================================
# 2. METODO ALTERNATIVO: PARTIZIONAMENTO IN BASE AL NUMERO DI NODI
# =============================================================================
def count_osm_nodes(osm_file_path):
    """
    Scansiona il file OSM XML in modalità streaming (iterparse) per contare
    il numero totale di nodi/intersezioni stradali senza saturare la memoria RAM.
    """
    if not osm_file_path or not os.path.exists(osm_file_path):
        return None
    try:
        node_count = 0
        for event, elem in ET.iterparse(osm_file_path, events=('start',)):
            if elem.tag == 'node':
                node_count += 1
            elem.clear()
        return node_count
    except Exception as e:
        logger.warning(f"[PARTITION NODES] Impossibile analizzare il file OSM: {e}")
        return None
    
def calculate_nodes_partitions(num_nodes=None, osm_file_path=None, nodes_per_partition=1500, max_partitions=8):
    """
    Calcola il numero di partizioni in base al numero di nodi della rete stradale.
    Evita il problema delle disparità di densità (es. centro storico denso vs campagna rada).
    
    Formula:
        num_partitions = max(1, min(max_partitions, ceil(num_nodes / nodes_per_partition)))
    """
    try:
        if num_nodes is None and osm_file_path:
            logger.info("leggo osm_file")
            num_nodes = count_osm_nodes(osm_file_path)
        # Se il dato sui nodi non è disponibile, fallback (2 partizioni)
        if num_nodes is None or num_nodes <= 0:
            logger.warning("[PARTITION NODES] Conteggio nodi non disponibile. Fallback a 2.")
            return 2
        num_parts = max(1, math.ceil(num_nodes / nodes_per_partition))
        num_parts = min(num_parts, max_partitions)  # Safety clamping
        logger.info(f"[PARTITION NODES] Nodi rete rilevati: {num_nodes} | "
                    f"Soglia: {nodes_per_partition} nodi/partizione -> Partizioni: {num_parts}")
        return num_parts
    except Exception as e:
        logger.error(f"[PARTITION NODES] Errore nel calcolo per nodi: {e}")
        return 2  # Safe fallback



@task(task_id="compute_partitions")
def compute_partitions(configurations, **kwargs):
    logger.info(f"params: {locals()}")
    mono=kwargs.get("params", {}).get("mono")
    if (mono):
        logger.info(f"simulazione in Mono-nodo: una sola partizione")
        return 1

    params = kwargs.get("params", {}) if kwargs else {}
    coords = configurations.get("coords") if isinstance(configurations, dict) else None

    strategy= params.get("strategy", "area")
    if strategy == "nodes" :
        nodes_per_part=int(params.get("nodes_pp", "500"))
        # osm_path = configurations.get("osm_file") or configurations.get("network_file")
        osm_path = None
        if isinstance(configurations, dict):
            # Cerca prima dentro "network_files" -> "osm_file"
            network_files = configurations.get("network_files", {})
            if isinstance(network_files, dict):
                osm_path = network_files.get("osm_file")

        logger.info(f"[COMPUTE PARTITIONS] Strategia selezionata: NODI")
        return calculate_nodes_partitions(
            osm_file_path=osm_path,
            nodes_per_partition=nodes_per_part,
            max_partitions=8
        )


    if not coords:
        coords = params.get("coords")

    if "area_per_partition_km2" in params:
        area_threshold = float(params["area_per_partition_km2"]) * 1_000_000.0
    else:
        area_threshold = float(params.get("area_per_partition_m2", 1_000_000.0))

    logger.info(f"calculate area partitions con area: {area_threshold}")
    return calculate_area_partitions(coords, area_per_partition_m2=area_threshold)
