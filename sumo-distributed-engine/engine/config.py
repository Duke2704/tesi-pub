import os
import sumolib
from pathlib import Path

# --- General Engine Paths ---
ENGINE_ROOT = Path(os.path.abspath(__file__)).parent
PROJECT_ROOT = ENGINE_ROOT.parent

MANAGEMENT_FOLDER = os.path.join(PROJECT_ROOT, "management_folder")
SIMULATION_FOLDER = os.getenv("SIM_FOLD", os.path.join(PROJECT_ROOT, "simulations", "traci_test_sim"))

CONFIGURATION_FILE = os.getenv("CONF_FILE", os.path.join(SIMULATION_FOLDER, "osm.sumocfg"))
ROUTE_FILE = os.getenv("ROUTE_FILE", os.path.join(SIMULATION_FOLDER, "fixed_routes.rou.xml"))
PREFIX = os.getenv("PREFIX", "osm")

# --- SUMO Commands ---
SUMO_HOME = os.environ.get("SUMO_HOME", "/usr/share/sumo")
NETCONVERT = sumolib.checkBinary('netconvert')
SUMO = sumolib.checkBinary('sumo')
SUMO_GUI = sumolib.checkBinary('sumo-gui')

# --- Partitioning & Simulation Defaults ---
NUM_PARTITIONS = int(os.getenv("NUM_PARTITIONS", 2))
SIMULATION_TIME = int(os.getenv("SIM_TIME", 3600))
CHECK = str(os.getenv("CHECK", "True")).lower() in ("true", "1", "yes")
HOST_IP = os.getenv("HOST_IP", "0.0.0.0")

# --- Networking & Spawners ---
SPAWNER_IP = os.getenv("SPAWNERIP", "0.0.0.0")
SPAWNER_PORT = int(os.getenv("SPAWNERPORT", 3232))
CONTROL_PORT = int(os.getenv("CONTROLPORT", 3233))
REGISTRY_IP = os.getenv("REGISTRYIP", "0.0.0.0")
REGISTRY_PORT = int(os.getenv("REGISTRYPORT", 1111))

# --- Load-Balancing Parameters ---
BALANCING = str(os.getenv("BALANCING", "False")).lower() in ("true", "1", "yes")
BALANCING_THRESHOLD = float(os.getenv("BALANCING_THRESHOLD", 0.25))
BALANCER_UPDATE_PACE = int(os.getenv("BALANCER_UPDATE_PACE", 10000000))

# --- Visualization ---
VISUALIZATION = str(os.getenv("VISUALIZATION", "False")).lower() in ("true", "1", "yes")
