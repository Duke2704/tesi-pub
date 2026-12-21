import os
import sys
import logging
import sumolib 

# Configure central logger for Airflow tasks
logger = logging.getLogger("airflow.task")

# Environment Variables
SUMO_HOME = os.environ.get("SUMO_HOME", "/usr/share/sumo")
NIGHTLY_SUMO_HOME = os.environ.get("NIGHTLY_SUMO_HOME", "/usr/share/sumo")

# Key SUMO Directories
SUMO_TOOLS = os.path.join(SUMO_HOME, "tools")
TYPEMAP_DIR = os.path.join(SUMO_HOME, "data", "typemap")

# Ensure SUMO tools are in the Python path
if SUMO_TOOLS not in sys.path:
    sys.path.append(SUMO_TOOLS)

def get_sumo_binary(binary_name="sumo", use_nightly=False):
    """
    Returns the absolute path to a SUMO binary (e.g. 'sumo', 'polyconvert', 'netconvert').
    """
    home = NIGHTLY_SUMO_HOME if use_nightly else SUMO_HOME
    return sumolib.checkBinary(binary_name, os.path.join(home, "bin"))
