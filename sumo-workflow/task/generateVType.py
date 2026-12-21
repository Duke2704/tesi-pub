import shutil
import subprocess
from airflow.decorators import task
from task.utils import sumolib, SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import os
import csv
import sys
import xml.etree.ElementTree as ET
import logging

@task(task_id = "generate_vtype", multiple_outputs=True, params = {})
def generate_vtype(output_dir = None, traffic_files = None, **kwargs):
    """
    This task generates the definition of the vehicles types for the simulation

    Input:
    * output_dir: Directory in which to put the output files
    * traffic_files: Dictionary containing the files generated for the traffic modelling

    Output:
    * traffic_files: Dict updated with the generated vtype file
    """

    logging.info("##################################################")
    logging.info("Task GENERATE V TYPE")
    logging.info("Params: {}".format(kwargs.get("params", {})))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Traffic Files: {}".format(traffic_files))
    logging.info("##################################################")
    
    if traffic_files is None:
        traffic_files = {}

    root = ET.Element("additional")
    root.set("xmlns:xsi", "http://www.w3.org/2001/XMLSchema-instance")
    root.set("xsi:noNamespaceSchemaLocation", "http://sumo.dlr.de/xsd/additional_file.xsd")

    # Create the vType element for car
    vType = ET.SubElement(root, "vType")
    vType.set("id", "car")
    vType.set("vClass", "passenger")

    tree = ET.ElementTree(root)

    vtype_filename = os.path.join(output_dir, "vtype.add.xml")
    with open(vtype_filename, "wb") as xml_file:
        tree.write(xml_file, encoding="UTF-8", xml_declaration=True)

    traffic_files["vtype"] = vtype_filename

    return {"output_dir": output_dir, "traffic_files": traffic_files}
