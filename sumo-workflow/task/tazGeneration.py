from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import os
import sys
import logging
import subprocess

BOLOGNA_SHAPEFILES_FOLDER = os.environ.get("BOLOGNA_SHAPEFILES_FOLDER", None)
sys.path.append(SUMO_TOOLS)

logger = logging.getLogger("airflow.task")

#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################

@task(task_id="generate_taz", multiple_outputs=True, params={})
def generate_taz(output_dir=None, network_files=None, traffic_files=None, **kwargs):
    """
    Questo task crea il file delle zone TAZ (Traffic Assignment Zones).
    """

    logging.info("##################################################")
    logging.info("Task GENERATE TAZ")
    logging.info("Params: {}".format(kwargs.get("params", {})))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")

    prefix = kwargs.get("params", {}).get("prefix", "osm")
    taz_filename = os.path.join(output_dir, "{}_district.taz.xml".format(prefix))
    
    # Generazione TAZ basata su poligoni di quartiere (edgesInDistricts.py)
    # genera l'elenco delle strade che si trovano nei rispettivi quartieri
    is_taz_empty = True
    if traffic_files and "poly" in traffic_files and os.path.exists(traffic_files["poly"]):
        tazOptions = ["python", os.path.join(SUMO_TOOLS, "edgesInDistricts.py")]
        tazOptions += ["-n", network_files["network"], "-t", traffic_files["poly"], "-o", taz_filename, "--verbose", "--shapeinfo"]
        logging.info("Calling edgesInDistricts.py with options: {}".format(tazOptions))

        try:
            subprocess.check_output(tazOptions, cwd=output_dir)
            if os.path.exists(taz_filename):
                with open(taz_filename, "r", encoding="utf-8") as f:
                    content = f.read()
                    # Se ci sono tag <taz >, significa che lo shapefile ha trovato quartieri validi
                    if "<taz " in content:
                        is_taz_empty = False
                        logging.info("[OK] District TAZ generated successfully with polygon shapefile.")
        except Exception as e:
            logging.warning(f"[WARN] edgesInDistricts.py execution issue: {e}")

    # Fallback Automatico su Griglia Spaziale (gridDistricts.py)
    # A COSA SERVE:
    #   Lo shapefile ISTAT predefinito copre solo Bologna. Se l'utente seleziona un'altra
    #   città (es. Porto, Milano, Roma), edgesInDistricts genera un file <tazs></tazs> vuoto.
    # COSA FA:
    #   Se is_taz_empty è True, invoca automaticamente gridDistricts.py per dividere la rete
    #   in una griglia geometrica regolare (es. celle di 500m x 500m), rendendo il sistema
    #   compatibile al 100% con qualsiasi città del mondo senza crash.
    if is_taz_empty:
        logging.warning("[FALLBACK / PATCH] District TAZ is empty. Generating grid-based TAZ with gridDistricts.py...")
        grid_width = kwargs.get("params", {}).get("grid_width", "50")# maggiore la granularità meglio è
        gridOptions = [
            "python", os.path.join(SUMO_TOOLS, "district", "gridDistricts.py"),
            "-n", network_files["network"],
            "-o", taz_filename,
            "-w", str(grid_width)
        ]
        logging.info("Calling gridDistricts.py fallback with options: {}".format(gridOptions))
        try:
            subprocess.check_output(gridOptions, cwd=output_dir)
            logging.info(f"[OK] Fallback grid TAZ generated successfully at {taz_filename}")
        except subprocess.CalledProcessError as e:
            raise Exception("Error during grid TAZ fallback generation: {}".format(e.output))

    traffic_files["taz"] = taz_filename
    logging.info("Simulation traffic files: {}".format(traffic_files))
    
    return {"output_dir": output_dir, "traffic_files": traffic_files}
