from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary


import os
import sys
BOLOGNA_SHAPEFILES_FOLDER = os.environ.get("BOLOGNA_SHAPEFILES_FOLDER", None)
sys.path.append(SUMO_TOOLS)
import logging
import subprocess

logger = logging.getLogger("airflow.task")

#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################
@task.branch
def choose_output_task(outputs_list, **kwargs): 
    task_list = []
    logging.info("Choosing output task... {}".format(outputs_list))
    
    if "summary" in outputs_list:
        task_list.append("plot_summary_plot")
    
    if "emission" in outputs_list:
        task_list.append("plot_emission_chart")
    if "traffic" in outputs_list:
        task_list.append("plot_traffic_chart")

    logging.info("Task list: {}".format(task_list))
    return task_list


@task(task_id = "sumo_run")
def sumo_run(output_dir=None, simulation_files=None, **kwargs):
    """
    This task execute the SUMO simulation

    Input:
    * simulation_files: Dictionary containing the configuration files generated for the simulation (sumocfg)

    Output:
    *
    """
    # simulation_files["config"] = os.path.join(kwargs["params"]["output_dir"], "osm.sumocfg")
    logging.info("##################################################")
    logging.info("Task EXECUTE SUMO SIMULATION")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Simulation Files: {}".format(simulation_files))
    logging.info("##################################################")

    if simulation_files is None:
        simulation_files = {}

    # se config manca, last resort: ricostruiscila
    if "config" not in simulation_files:
        if output_dir is None:
            raise ValueError("sumo_run: missing both simulation_files['config'] and output_dir")
        simulation_files["config"] = os.path.join(output_dir, "osm.sumocfg")


    logging.info("Executing SUMO simulation...")
    sumo = sumolib.checkBinary('sumo', None)
    sumoOptions = [sumo]
    sumoOptions += ["-c", simulation_files["config"]]

    logging.info("Calling SUMO with options: {}".format(sumoOptions))
    subprocess.call(sumoOptions)

    proc = subprocess.Popen(
        sumoOptions,
        cwd=output_dir,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    for line in proc.stdout:
       logging.info("[SUMO] %s", line.strip())

    return_code = proc.wait()
    logging.info("SUMO return code: %s", return_code)

    # AGGIUNTA
    results_dir = os.path.join(os.path.dirname(simulation_files["config"]), "results")
    # prende il path della config e ci attacca la directory results. (NON LA CREA FISICAMENTE) 
    if "output" not in simulation_files or not simulation_files["output"]:
        # fallback minimale: summary + emission
        simulation_files["output"] = {
            "summary": os.path.join(results_dir, "summary_output.xml"),
            "emission": os.path.join(results_dir, "emission_output.xml"),
        }

    # dice di mettere i due file in result/..

    logging.info("SUMO simulation completed: {}".format(simulation_files["output"]))
    return simulation_files["output"]

#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################