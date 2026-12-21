from airflow.decorators import task
from task.utils import sumolib, SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary


import os
import sys
BOLOGNA_SHAPEFILES_FOLDER = os.environ.get("BOLOGNA_SHAPEFILES_FOLDER", None)

import logging
import subprocess


logger = logging.getLogger("airflow.task")

#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################


@task(task_id = "generate_taz_poly", multiple_outputs=True, params = {"shapefile_location": None, "layer": 100.0, "color": "red", "fill": True})
def generate_taz_poly(output_dir = None, network_files = None, traffic_files = None, **kwargs):
    """
    This task create the poly object for the TAZ definition.

    Input:
    * output_dir: Directory in which to put the output files
    * network_files: Dictionary containing the files generated for the road network modelling
    * traffic_files: Dictionary containing the files generated for the traffic demand modelling
    * layer: Layer of the poly object in the SUMO network
    * color: Color of the poly object in the SUMO network
    * fill: Wheter to fill the poly object in the SUMO network

    Output:
    * poly_filename: Name of the poly file generated
    """

    logging.info("##################################################")
    logging.info("Task GENERATE POLY")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")

    logging.info("Creating TAZ shapes...")
    polyconvert = sumolib.checkBinary('polyconvert', None)
    GDALPolyconvert = sumolib.checkBinary('polyconvert',"{}/bin".format(NIGHTLY_SUMO_HOME))
    district_cfg =  os.path.join(output_dir, "{}_district.polycfg".format(kwargs["params"]["prefix"]))
    polyfilename = os.path.join(output_dir, "{}_district.poly.xml".format(kwargs["params"]["prefix"]))
    shapefile_location = os.path.join(BOLOGNA_SHAPEFILES_FOLDER, "sezioni-di-censimento-anno-2011")
    districtPolyconvertOpts = [polyconvert]
    districtPolyconvertOpts += ["-n", network_files["network"], "-o", polyfilename, "--shapefile-prefixes", shapefile_location, "--layer", str(kwargs["params"]["layer"]), "--color", kwargs["params"]["color"], "--shapefile.traditional-axis-mapping", "--fill", str(kwargs["params"]["fill"])]

    logging.info("Calling polyconvert with options: {}".format(districtPolyconvertOpts))
    subprocess.call(districtPolyconvertOpts + ["--save-configuration", district_cfg], cwd=output_dir)
    subprocess.call([GDALPolyconvert, "-c", district_cfg], cwd=output_dir)

    

    traffic_files["poly"] = polyfilename
    
    normalize_district_polygons(traffic_files["poly"])
    logging.info("Simulation traffic files: {}".format(traffic_files))

    return {"output_dir": output_dir, "traffic_files": traffic_files}

from xml.etree import ElementTree as ET

def normalize_district_polygons(poly_file):
    """
    Nello Shapefile ISTAT originale, gli ID delle sezioni di censimento nel database .dbf sono numeri puri (es. id="101", id="2045")
    Se due poligoni hanno lo stesso ID duplicato, SUMO va in crash.
    Rende univoci gli id dei poligoni in osm_district.poly.xml
    aggiungendo il prefisso 'district_' quando l'id è solo numerico.
    """
    logging.info("Normalizing district polygon IDs in: %s", poly_file)

    tree = ET.parse(poly_file)
    root = tree.getroot()

    renamed = 0
    seen_ids = set()

    for poly in root.findall("poly"):
        pid = poly.get("id")
        if pid is None:
            continue

        # se l'id è solo numerico, aggiungi un prefisso
        if pid.isdigit():
            new_id = f"district_{pid}"
        else:
            # se esiste già un poligono con lo stesso id, aggiungi un suffisso
            if pid in seen_ids:
                i = 1
                new_id = f"{pid}_{i}"
                while new_id in seen_ids:
                    i += 1
                    new_id = f"{pid}_{i}"
            else:
                new_id = pid

        if new_id != pid:
            logging.info("Renaming polygon id '%s' -> '%s'", pid, new_id)
            poly.set("id", new_id)
            renamed += 1

        seen_ids.add(new_id)

    logging.info("Renamed %d polygon IDs in %s", renamed, poly_file)
    tree.write(poly_file, encoding="UTF-8", xml_declaration=True)

#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################