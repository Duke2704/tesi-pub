from datetime import datetime, time
import logging
import math
import os
import csv
import sys
import pandas as pd
import geopandas as gpd
import shapely
import shapely.geometry
from xml.dom import minidom
import xml.etree.ElementTree as ET
from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary, sumolib

sys.path.append(SUMO_TOOLS)

#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################

@task(task_id="generate_od_matrix", multiple_outputs=True, params={"timeslot_seconds": 3600})
def generate_od_matrix(output_dir=None, network_files=None, traffic_files=None, **kwargs):
    """
    Task per generare la matrice OD dai dati FCD / GPS e dalle TAZ.
    """
    logging.info("##################################################")
    logging.info("Task GENERATE OD MATRIX")
    logging.info("Params: {}".format(kwargs.get("params", {})))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")

    if traffic_files is None:
        traffic_files = {}

    data_repo = kwargs.get("params", {}).get("data_repo", "/home/airflow/data_repo")
    timeslot_seconds = int(kwargs.get("params", {}).get("timeslot_seconds", 3600))
    
    od_filename = generate_matrix(output_dir=output_dir,network_files=network_files,traffic_files=traffic_files,data_repo=data_repo,timeslot_seconds=timeslot_seconds,**kwargs)

    traffic_files["od"] = od_filename
    traffic_files["od_matrix"] = od_filename
    logging.info("Simulation traffic files: {}".format(traffic_files))

    return {"output_dir": output_dir, "traffic_files": traffic_files}


#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################

def generate_matrix(output_dir, network_files, traffic_files, data_repo, timeslot_seconds=3600, **kwargs):
    predefined_od = os.path.join(output_dir, "od_matrix.xml")

    network_path = network_files.get("network") if network_files else os.path.join(output_dir, "osm.net.xml")
    simulation_network = sumolib.net.readNet(network_path)

    taz_file = traffic_files.get("taz", os.path.join(output_dir, "osm_district.taz.xml"))
    converted_polyshape_data = []

    logging.info(f"[PATCH] Parsing TAZ polygons safely with ElementTree from {taz_file}...")
    try:
        if os.path.exists(taz_file):
            tree = ET.parse(taz_file)
            root = tree.getroot()
            for taz in root.findall("taz"): # cerca tutti i tag taz in osm_district.taz.xml
                taz_id = taz.get("id") # prende l'id
                shape_str = taz.get("shape") # prende la sequenza di punti
                if not shape_str:
                    continue
                
                points = [p.strip().split(",") for p in shape_str.strip().split(" ") if "," in p] # i punti sono nel formato x,y x,y -> [x,y],[x,y]-> [[x][y]],[[x][y]]
                lonlat_points = []
                for pt in points: # ogni punto è composto dalle due coordinate
                    if len(pt) >= 2:
                        try:
                            x, y = float(pt[0]), float(pt[1])
                            lonlat = simulation_network.convertXY2LonLat(x, y) # converte da xy a lon lat, metodo dell'oggetto net di sumo
                            lonlat_points.append(lonlat)
                        except Exception:
                            pass
                
                if len(lonlat_points) >= 3: # un poligono ha bsiogno di almeno 3 punti per esistere
                    poly = shapely.geometry.Polygon(lonlat_points)
                    converted_polyshape_data.append([str(taz_id), poly])
    except Exception as e:
        logging.error(f"[TAZ PARSE] Error parsing TAZ shapes: {e}")

    # Fallback di sicurezza: se nessun poligono TAZ è stato estratto, usa la Bounding Box della rete
    if not converted_polyshape_data: # unico grande poligno grande come il box
        logging.warning("[TAZ PARSE - FALLBACK] No TAZ shapes found. Creating bounding box fallback...")
        bbox = simulation_network.getBBoxXY()
        bottom_left = simulation_network.convertXY2LonLat(bbox[0], bbox[1])
        top_right = simulation_network.convertXY2LonLat(bbox[2], bbox[3])
        box_poly = shapely.geometry.box(bottom_left[0], bottom_left[1], top_right[0], top_right[1])
        converted_polyshape_data.append(["default_taz", box_poly])


    # crea oggetto geodataframe
    formatted_shapes_df = gpd.GeoDataFrame(converted_polyshape_data, columns=["TAZ_ID", "shape"], geometry="shape")
    formatted_shapes_df["TAZ_shape"] = formatted_shapes_df["shape"]
    formatted_shapes_df = formatted_shapes_df.set_crs(epsg="4326") # codice che identifica il sistema di coordinate wgs84
    formatted_shapes_df["TAZ_ID"] = formatted_shapes_df["TAZ_ID"].astype(str)

    logging.info(f"Generated {len(formatted_shapes_df)} TAZ geometries.")
    logging.info(formatted_shapes_df)

    all_datafiles = []
    if os.path.exists(data_repo):
        all_datafiles = [os.path.join(data_repo, f) for f in os.listdir(data_repo) if f.endswith(".csv") ] # controlla l'estensione
    formatted_vehiculardata = []
    for file in all_datafiles:
        logging.info("Analyzing {}...".format(file))
        try:
            with open(file, "r", encoding="utf8", errors="ignore") as csv_file:
                reader = csv.reader(csv_file, delimiter=',')
                for row in reader:
                    if not row or row[0] in ("ID", "aggr_ID", "DateTime", "TRIP_ID"): # esclude riga di header
                        continue
                    if row[0] == "aggr":
                        first_subline = [item for sublist in [row[1:3], [row[3]], row[5:7], row[9:12]] for item in sublist] # serve per prendere solo alcune colonne:
                        # ["ID", "ID_Veh", "DateTime", "Lat", "Lon", "Address", "ISTAT_CODE", "ACE_CODE"]
                        second_subline = [item for sublist in [row[1:3], [row[4]], row[7:9], row[12:15]] for item in sublist]
                        formatted_vehiculardata.append(first_subline)
                        # logger.info(f"{first_subline}")
                        formatted_vehiculardata.append(second_subline)
                        # logger.info(f"{second_subline}")
                    else:
                        subline = row[0:8]
                        formatted_vehiculardata.append(subline)
                        # logger.info(f"{subline}")
        except Exception as e:
            logging.warning(f"Error reading file {file}: {e}")

    # Costruzione GeoDataFrame Veicolare
    if formatted_vehiculardata:
        vehicular_df = pd.DataFrame(formatted_vehiculardata, columns=["ID", "ID_Veh", "DateTime", "Lat", "Lon", "Address", "ISTAT_CODE", "ACE_CODE"])
        vehicular_df["DateTime"] = pd.to_datetime(vehicular_df["DateTime"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
        vehicular_df = vehicular_df.dropna(subset=["DateTime", "Lat", "Lon"])
        vehicular_df["Lat"] = pd.to_numeric(vehicular_df["Lat"], errors="coerce")
        vehicular_df["Lon"] = pd.to_numeric(vehicular_df["Lon"], errors="coerce")
        vehicular_df = vehicular_df.dropna(subset=["Lat", "Lon"]) # toglie righe nan
        vehicular_df = vehicular_df.drop_duplicates(["ID", "DateTime", "Lat", "Lon"])
        vehicular_geodf = gpd.GeoDataFrame(vehicular_df, geometry=gpd.points_from_xy(vehicular_df.Lon, vehicular_df.Lat), crs="EPSG:4326")
    else:
        vehicular_geodf = gpd.GeoDataFrame(columns=["ID", "ID_Veh", "DateTime", "Lat", "Lon"], geometry=[], crs="EPSG:4326")

    logging.info(vehicular_geodf.head())
    logging.info(vehicular_geodf.dtypes)
    logging.info(vehicular_geodf.crs)



    # Spatial Join: filtra solo i veicoli all'interno delle TAZ della città simulata (join within)
    if not vehicular_geodf.empty and not formatted_shapes_df.empty:
        vehiculardata_inside_simulation = gpd.sjoin(vehicular_geodf, formatted_shapes_df, predicate="within", how="inner")
        vehiculardata_inside_simulation = vehiculardata_inside_simulation.sort_values("DateTime", ascending=True)
    else:
        vehiculardata_inside_simulation = gpd.GeoDataFrame()

    logging.info(f"Vehicular points inside simulation area: {len(vehiculardata_inside_simulation)}, after spatial join")

    # Creazione Matrice OD XML
    root = ET.Element('data')
    root.set("xmlns:xsi", "https://www.w3.org/2001/XMLSchema-instance")
    root.set("xsi:noNamespaceSchemaLocation", "https://sumo.dlr.de/xsd/datamode_file.xsd")

    if not vehiculardata_inside_simulation.empty:
        #vehiculardata_per_timewindow = vehiculardata_inside_simulation.groupby(vehiculardata_inside_simulation["DateTime"].dt.hour) #raggruppa per ora

        TARGET_HOUR = 8 # si potrebbe passare come parametro al DAG
        duration = int(kwargs.get("params", {}).get("duration", 3600))
        start_hour=TARGET_HOUR
        slot_necessari=max(1, math.ceil(duration / timeslot_seconds))
        end_hour=start_hour+slot_necessari
        orari_target=[(start_hour+i)%24 for i in range(slot_necessari)]
        vehiculardata_per_hour = vehiculardata_inside_simulation.groupby(vehiculardata_inside_simulation["DateTime"].dt.hour)


        logger.info(f"orario target: {TARGET_HOUR}")
        for idx, target_h in enumerate(orari_target):
            if target_h not in vehiculardata_per_hour.groups: # se l'orario desiderato non ' disponibile
                continue

            timeslot_group = vehiculardata_per_hour.get_group(target_h)


            
            time_window_start = idx * timeslot_seconds
            time_window_end = (idx + 1) * timeslot_seconds
            

            # time_window_start = 0
            # time_window_end = timeslot_seconds*slot_necessari
            print(f"start: {time_window_start}\nend:{time_window_end}")

            trips_inarea = timeslot_group.sort_values("DateTime").groupby("ID_Veh") # raggruppa per singolo veicolo in ordine di tempo
            raw_analyzed_df = []
            logger.info(f"{trips_inarea}")

            for trip_id, trip in trips_inarea: 
                trip = trip.sort_values("DateTime").copy()
                trip["next_TAZ"] = trip["TAZ_ID"].shift(-1)
                trip["same_TAZ"] = trip["TAZ_ID"] == trip["next_TAZ"] # controlla se next e attuale coincidono

                # trip contiene per ogni riga taz e next taz, otre al resto

                for _, trace in trip.iterrows():
                    if pd.notna(trace["next_TAZ"]) and not trace["same_TAZ"]: # scarta i same taz
                        raw_analyzed_df.append([
                            trace["TAZ_ID"],
                            trace["next_TAZ"],
                            trace["DateTime"].day,
                            1
                        ])

            if not raw_analyzed_df:
                continue

            OD_matrix_df = pd.DataFrame(raw_analyzed_df, columns=["from", "to", "date", "count"])
            OD_matrix_df = OD_matrix_df.groupby(["from", "to"], as_index=False)["count"].sum() # raggruppa per from-to e poi fa la somma
            OD_matrix_df = OD_matrix_df.sort_values("count", ascending=False) # mette in ordine di somma

            interval = ET.SubElement(root, 'interval')
            interval.set("id", "car")
            interval.set("begin", str(time_window_start))
            interval.set("end", str(time_window_end))

            for _, row in OD_matrix_df.iterrows():
                tazRelation = ET.SubElement(interval, 'tazRelation')
                tazRelation.set("count", str(row["count"]))
                tazRelation.set("from", str(row["from"]))
                tazRelation.set("to", str(row["to"]))

    # Scrittura finale del file XML
    xmlstr = minidom.parseString(ET.tostring(root)).toprettyxml(indent="   ") # prende tutto l'xml (root) e lo scrive 
    logger.info(f"{xmlstr}")
    with open(predefined_od, "w", encoding="utf-8") as f:
        f.write(xmlstr)

    logging.info(f"OD Matrix written successfully to {predefined_od}")
    return predefined_od
