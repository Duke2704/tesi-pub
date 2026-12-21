import subprocess
from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import os
import sys
import logging

sys.path.append(SUMO_TOOLS)


logger = logging.getLogger("airflow.task")


#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################

@task(task_id = "generate_network_grid", multiple_outputs=True, params = {"grid_width": "200"})
def generate_network_grid(output_dir = None, network_files = None, **kwargs):
    """
    This task generate divides the network in grid (150m x 150m) from the OSM network

    Input:
    * output_dir: Directory in which to put the output files
    * network_files: Dictionary containing the files generated for the road network modelling

    Output:
    * grid_filename: Generated grid filename
    """

    logging.info("##################################################")
    logging.info("Task GENERATE NETWORK GRID")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("##################################################")

    grid_filename = os.path.join(output_dir, "grid_district.taz.xml")

    gridOptions = ["python", os.path.join(SUMO_TOOLS, "district", "gridDistricts.py")]
    gridOptions += ["-n", network_files["network"]]
    gridOptions += ["-o", grid_filename]
    gridOptions += ["-w", kwargs["params"]["grid_width"]]
    logging.info("Calling gridDistricts.py with options: {}".format(gridOptions))
    ret=subprocess.call(gridOptions, cwd=output_dir)
    
    #AGGIUNTA: CONTROLLO EXTRA
    if ret != 0:
        raise RuntimeError(f"gridDistricts.py failed with code {ret}")
        
    network_files["network_grid"] = grid_filename

    return {"output_dir": output_dir, "network_files": network_files}


#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################