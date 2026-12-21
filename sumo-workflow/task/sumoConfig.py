from airflow.decorators import task
from task.utils import sumolib, SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary


import os
import sys

import logging
import subprocess


logger = logging.getLogger("airflow.task")

results_correspondance = {
    "summary": "--summary",
    "person-summary": "--person-summary-output",
    "statistic": "--statistic-output",
    "raw-dump": "--netstate-dump",
    "emission": "--emission-output",
    "full-output": "--full-output",
    "fcd": "--fcd-output",
    "lanechange": "--lanechange-output",
    "trip-info": "--tripinfo-output",
    "vehicle-route": "--vehroutes",
    "stop": "--stop-output",
    "collisions": "--collision-output",
    "edge-data": "--edgedata-output",
    "lane-data": "--lanedata-output",
}

#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################

#@task(task_id = "generate_sumo_configuration", multiple_outputs=True, params = {})
@task(task_id = "generate_sumo_configuration", multiple_outputs=True)
def generate_sumo_configuration(output_dir = None, network_files = None, traffic_files = None, **kwargs):
    """
    This task create a SUMO .cfg file for running the simulation

    Input:
    * output_dir: Directory in which to put the output files
    * network_files: Dictionary containing the files generated for the road network modelling
    * traffic_files: Dictionary containing the files generated for the traffic demand modelling

    Output:
    * sumo_cfg_filename: SUMO configuration files generated
    """

    logging.info("##################################################")
    logging.info("Task SUMO CONFIGURATION")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")

    network_files, traffic_files, simulation_files = generate_configuration(output_dir, network_files, traffic_files, **kwargs)

    logging.info("Simulation network files: {}".format(network_files))
    logging.info("Simulation traffic files: {}".format(traffic_files))
    logging.info("Simulation SUMO simulation files: {}".format(simulation_files))

    return {"output_dir": output_dir, "traffic_files": traffic_files, "simulation_files": simulation_files, "network_files": network_files}


#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################


def generate_configuration(output_dir, network_files, traffic_files, **kwargs):
    simulation_files = {}
    # FIXED_OUTPUT_DIR = "/opt/airflow/simulation_folder/2026-05-08-13-31-19"
    # output_dir = FIXED_OUTPUT_DIR

    # "Save the configuration for SUMO in a file"
    logging.info("RAW params keys: %s", list(kwargs.get("params", {}).keys()))
    logging.info("RAW params['output'] value: %r", kwargs.get("params", {}).get("output"))
    logging.info("Generating configuration file")

    # --validate is not called for pedestrians
    for vehicle in sorted(kwargs["params"]["vehicles"].keys()):
        if vehicle == "pedestrian":
            network_files["routenames"].append(traffic_files["route"])
        else:
            network_files["routenames"].append(traffic_files["trips"])
            # clean up unused route file (was only used for validation)
            # os.remove(traffic_files["route"])


    simulation_files["guisettings"] = os.path.join(output_dir, "{}.view.xml".format(kwargs["params"]["prefix"]))
    view_xml_content = """<viewsettings>
    <scheme name="real world">
        <vehicles vehicleMode="8" vehicleQuality="2" vehicle_minSize="2.00" vehicle_exaggeration="1.50" vehicle_constantSize="0" showBlinker="1">
            <colorScheme name="given vehicle/type/route color">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="uniform">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="given/assigned vehicle color">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="given/assigned type color">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="given/assigned route color">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="depart position as HSV">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="arrival position as HSV">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="direction/distance as HSV">
                <entry color="yellow"/>
            </colorScheme>
            <colorScheme name="by speed" interpolated="1">
                <entry color="red" threshold="0.00"/>
                <entry color="yellow" threshold="8.33"/>
                <entry color="green" threshold="15.28"/>
                <entry color="blue" threshold="27.78"/>
            </colorScheme>
        </vehicles>
    </scheme>
    <delay value="50"/>
</viewsettings>
"""
    with open(simulation_files["guisettings"], 'w') as f:
        f.write(view_xml_content)
    sumo = sumolib.checkBinary("sumo")

    simulation_files["config"] = os.path.join(output_dir, "{}.sumocfg".format(kwargs["params"]["prefix"]))
    opts = [
        sumo,
        "-n", os.path.basename(network_files["network"]),
        "--gui-settings-file", os.path.basename(simulation_files["guisettings"]),
        "--duration-log.statistics",
        "--device.rerouting.adaptation-interval", "10",
        "--device.rerouting.adaptation-steps", "18",
        "-v", "--no-step-log",
        "--save-configuration", os.path.basename(simulation_files["config"]),
        "--ignore-route-errors",
        "-e", str(kwargs["params"].get("duration", 3600)),
    ]
    # if network_files["routenames"]:
        # network_files["routenames"] = ["fixed_routes.rou.xml"]
        # opts += ["-r", ",".join([os.path.basename(el) for el in network_files["routenames"]])]
    opts += ["-r", os.path.basename(traffic_files["route"])]

    # if len(network_files["additionalFiles"]) > 0 or traffic_files["poly"] or traffic_files["vtype"]:
    #    opts += ["-a", ",".join([os.path.basename(el) for el in network_files["additionalFiles"] + [traffic_files["taz"] + traffic_files["vtype"]]])]

    additional = list(network_files["additionalFiles"])
    # Aggiungo poly / taz se esistono
    if traffic_files.get("taz"):
        additional.append(traffic_files["taz"])
    # Non aggiungiamo vtype.add.xml se route è presente, poiché fixed_routes.rou.xml contiene già il tag <vType>
    if traffic_files.get("vtype") and not traffic_files.get("route"):
        additional.append(traffic_files["vtype"])

    if additional:
        opts += ["-a", ",".join(os.path.basename(el) for el in additional)]

    # Add simulation results
    results_dir = os.path.join(output_dir, "results")
    if not os.path.exists(results_dir):
        os.makedirs(results_dir)

    charts_dir = os.path.join(output_dir, "charts")
    if not os.path.exists(charts_dir):
        os.makedirs(charts_dir)
    output_file_suffix = "_output.xml"

    simulation_files["output"] = {}
    for output in kwargs["params"]["output"]:
        if kwargs["params"]["output"][output]:
            output_file_prefix = output.replace(".", "-")
            complete_file_name = "{}{}".format(output_file_prefix, output_file_suffix)
            osm_correspondant_option = results_correspondance[output].strip()

            opts += [osm_correspondant_option, os.path.join("results", complete_file_name)]
            simulation_files["output"][output] =  os.path.join(results_dir, complete_file_name)


    logger.info("params[output]: %s", kwargs["params"]["output"])
    logger.info("OPTS: %s", opts)
    print("Launching configuration... ", opts)
    subprocess.call(opts, cwd=output_dir)

    return network_files, traffic_files, simulation_files