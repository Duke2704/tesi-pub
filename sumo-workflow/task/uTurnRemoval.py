import subprocess
from airflow.decorators import task
from task.utils import sumolib,SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import logging
import os
import gzip

from xml.dom.minidom import Document, parse


logger = logging.getLogger("airflow.task")

"""
lo stesso risultato nativo in SUMO si potrebbe ottenere anche passando direttamente il flag --no-turnarounds a netconvert durante la fase di osmBuild
"""
#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################

@task(task_id = "remove_u_turn", multiple_outputs=True, params = {})
def remove_u_turn(output_dir = None, network_files = None, **kwargs):
    """
    This task remove u-turns from the network, generating a new one.

    Input:
    * output_dir: Directory in which to put the output files
    * network_files: Dictionary containing the files generated for the road network modelling

    Output:
    * 
    """

    logging.info("##################################################")
    logging.info("Task Remove U-Turn")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("##################################################")


    cfgConn = "{}_uturn.netccfg".format(kwargs["params"]["prefix"])
    netconvert = sumolib.checkBinary('netconvert', None)
    netconvertConnectionOpts = [netconvert]

    connFilePath = generateUTurnConnFile(os.path.join(output_dir, network_files["network"]), output_dir)

    netconvertConnectionOpts += ["-s", network_files["network"]]
    netconvertConnectionOpts += ["--connection-files", connFilePath]
    netconvertConnectionOpts += ["-o", network_files["network"]]

    # Generate configuration specific for U-Turn removal
    subprocess.call(netconvertConnectionOpts + ["--save-configuration", cfgConn], cwd=output_dir)
    # Modify network to remove U-Turn
    subprocess.call([netconvert, "-c", cfgConn], cwd=output_dir)


    return {"output_dir": output_dir, "network_files": network_files}


#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################

def generateUTurnConnFile(sumo_net, output_dir):
    print("Generating connection file for U-Turn removal {} {}".format(sumo_net, output_dir))

    # Handle if sumo_net is a gz file
    if sumo_net.endswith(".gz"):
        with gzip.open(sumo_net, 'rb') as net_file:
            sumo_network = parse(net_file)
    else:
        sumo_network = parse(sumo_net)


    root = Document()

    connection_el = root.createElement("connections")
    connection_el.setAttribute("xmlns:xsi", "http://www.w3.org/2001/XMLSchema-instance")
    connection_el.setAttribute("xsi:noNamespaceSchemaLocation", "https://sumo.dlr.de/xsd/connections_file.xsd")
    
    # Find all edges
    connections = sumo_network.getElementsByTagName("connection")
    for connection in connections:
        original_from_ = connection.getAttribute("from")
        original_to_ = connection.getAttribute("to")
        from_ = original_from_.split("#")[0]
        to_ = original_to_.split("#")[0]
        
        absfrom_ = from_ if "-" not in from_ else from_[1:]
        absto_ = to_ if "-" not in to_ else to_[1:]

        # Check if it is a U-turn
        if absfrom_ == absto_ and abs(len(from_) - len(to_)) == 1:
            delete_el = root.createElement("delete")
            delete_el.setAttribute("from", original_from_)
            delete_el.setAttribute("to", original_to_)

            connection_el.appendChild(delete_el)

    
    root.appendChild(connection_el)

    conn_filename = os.path.join(output_dir, "osm_uturn.conn.xml")
    with open(conn_filename, "w") as conn_file:
        conn_file.write(root.toprettyxml(indent ="\t"))

    return conn_filename