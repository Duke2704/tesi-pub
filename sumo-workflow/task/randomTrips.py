import shutil
from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary


import os
import sys

import logging
import ptlines2flows
import tileGet
import randomTrips

try:
    basestring
    # Allows isinstance(foo, basestring) to work in Python 3
except NameError:
    basestring = str


# common parameters
CP = ["--trip-attributes", 'departLane="best"',
      "--fringe-start-attributes", 'departSpeed="max"',
      "--validate", "--remove-loops"]

# pedestrian parameters
PP = ["--vehicle-class", "pedestrian", "--prefix", "ped", ]

def getParams(vClass, prefix=None):
    if prefix is None:
        prefix = vClass
    return ["--vehicle-class", vClass,  "--vclass", vClass,  "--prefix", prefix]

vehicleParameters = {
    "passenger":   CP + getParams("passenger", "veh") + ["--min-distance", "300", "--min-distance.fringe", "10",
                                                         "--allow-fringe.min-length", "1000", "--lanes"],
    "truck":       CP + getParams("truck")            + ["--min-distance", "600", "--min-distance.fringe", "10"],   # noqa
    "bus":         CP + getParams("bus")              + ["--min-distance", "600", "--min-distance.fringe", "10"],   # noqa
    "motorcycle":  CP + getParams("motorcycle")       + ["--max-distance", "1200"],                                 # noqa
    "bicycle":     CP + getParams("bicycle", "bike")  + ["--max-distance", "8000"],                                 # noqa
    "tram":        CP + getParams("tram")             + ["--min-distance", "1200", "--min-distance.fringe", "10"],  # noqa
    "rail_urban":  CP + getParams("rail_urban")       + ["--min-distance", "1800", "--min-distance.fringe", "10"],  # noqa
    "rail":        CP + getParams("rail")             + ["--min-distance", "2400", "--min-distance.fringe", "10"],  # noqa
    "ship":             getParams("ship") + ["--fringe-start-attributes", 'departSpeed="max"', "--validate"],
    "pedestrian":  PP + ["--pedestrians", "--max-distance", "2000"],
    "persontrips": PP + ["--persontrips", "--trip-attributes", 'modes="public"'],
}

vehicleNames = {
    "passenger": "Cars",
    "truck": "Trucks",
    "bus": "Bus",
    "motorcycle": "Motorcycles",
    "bicycle": "Bicycles",
    "pedestrian": "Pedestrians",
    "tram": "Trams",
    "rail_urban": "Urban Trains",
    "rail": "Trains",
    "ship": "Ships"
}


@task(task_id = "generate_random_trips", multiple_outputs=True, params = {"begin": 0})
def generate_random_trips(output_dir = None, network_files = None, traffic_files = None, **kwargs):
    """
    This task create the route and trips files for traffic demand modelling

    Input:
    * output_dir: Directory in which to put the output files
    * network_files: Dictionary containing the files generated for the road network modelling

    Output:
    * traffic_files: Dict containing the traffic files for the simulation
    """

    logging.info("##################################################")
    logging.info("Task RANDOM TRIPS")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("Network Files: {}".format(network_files))
    logging.info("##################################################")


    network_files, traffic_files = generateTrafficDemand(output_dir, network_files, traffic_files, **kwargs)

    logging.info("Simulation network files: {}".format(network_files))
    logging.info("Simulation traffic files: {}".format(traffic_files))

    return {"output_dir": output_dir, "traffic_files": traffic_files}



#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################

def parseTripOpts(vehicle, options, publicTransport, network_files, traffic_files, args):
    "Return an option list for randomTrips.py for a given vehicle"

    begin = args["begin"]
    opts = ["-n", network_files["network"], "--fringe-factor", options.get("fringeFactor", "1"),
            "--insertion-density", options["count"],
            "-o", traffic_files["trips"],
            "-r", traffic_files["route"],
            "-b", begin,
            "-e", begin + args["duration"]]
    if vehicle == "pedestrian" and publicTransport:
        opts += vehicleParameters["persontrips"]
    else:
        opts += vehicleParameters[vehicle]

    return opts


def quoted_str(s):
    if type(s) == float:
        return "%.6f" % s
    elif type(s) != str:
        return str(s)
    elif '"' in s or ' ' in s:
        return '"' + s.replace('"', '\\"') + '"'
    else:
        return s
    
def getRelative(options, output_dir):
    result = []
    dirname = output_dir
    ld = len(dirname)
    for o in options:
        if isinstance(o, basestring) and o[:ld] == dirname:
            remove = o[:ld+1]
            result.append(o.replace(remove, ''))
        else:
            result.append(o)
    return result


def generateTrafficDemand(output_dir, network_files, traffic_files, **kwargs):

    ptOptions = None
    begin = kwargs["params"]["begin"]
    if kwargs["params"]["publicTransport"]:
        logging.info("Generating public transport schedule")
        traffic_files["pt_stopinfos"] = os.path.join(output_dir, "stopinfos.xml")
        traffic_files["pt_vehroutes"] = os.path.join(output_dir, "vehroutes.xml")
        traffic_files["pt_trips"] = os.path.join(output_dir, "trips.trips.xml")
        ptOptions = [
            "-n", network_files["network"],
            "-b", begin,
            "-e", begin + kwargs["params"]["duration"],
            "-p", "600",
            "--random-begin",
            "--seed", "42",
            "--ptstops", network_files["stops"],
            "--ptlines", network_files["ptlines"],
            "-o", network_files["ptroutes"],
            "--ignore-errors",
            # "--no-vtypes",
            "--vtype-prefix", "pt_",
            "--stopinfos-file", traffic_files["pt_stopinfos"],
            "--routes-file", traffic_files["pt_vehroutes"],
            "--trips-file", traffic_files["pt_trips"],
            "--min-stops", "0",
            "--extend-to-fringe",
            "--verbose",
        ]
        ptlines2flows.main(ptlines2flows.get_options(ptOptions))

    if kwargs["params"]["decal"]:
        logging.info("Downloading background images")
        tileOptions = [
            "-n", network_files["network"],
            "-t", "100",
            "-d", "background_images",
            "-l", "-300",
        ]
        try:
            os.chdir(output_dir)
            os.mkdir("background_images")
            tileGet.get(tileOptions)
            logging.info("Success.")
            traffic_files["decalError"] = False
        except Exception as e:
            os.chdir(output_dir)
            shutil.rmtree("background_images", ignore_errors=True)
            logging.info("Error while downloading background images: %s" % e)
            traffic_files["decalError"] = True

    if kwargs["params"]["vehicles"] or ptOptions:
        # routenames stores all routefiles and will join the items later, will
        # be used by sumo-gui
        randomTripsCalls = []

        # network_files["edges"] = sumolib.net.readNet(os.path.join(output_dir, network_files["network"])).getEdges()

        for vehicle in sorted(kwargs["params"]["vehicles"].keys()):
            options = kwargs["params"]["vehicles"][vehicle]
            logging.info("Processing %s" % vehicleNames[vehicle])

            traffic_files["route"] = os.path.join(output_dir, "{}.{}.rou.xml".format(kwargs["params"]["prefix"], vehicle))
            traffic_files["trips"] = os.path.join(output_dir, "{}.{}.trips.xml".format(kwargs["params"]["prefix"], vehicle))

            try:
                options = parseTripOpts(vehicle, options, kwargs["params"]["publicTransport"], network_files, traffic_files, kwargs["params"])
            except ZeroDivisionError:
                continue

            if vehicle == "pedestrian" and kwargs["params"]["publicTransport"]:
                options += ["--additional-files", ",".join([network_files["stops"], network_files["ptroutes"]])]
                options += ["--persontrip.walk-opposite-factor", "0.8"]

            logging.info("Random Trips opts: {}".format(options))
            randomTrips.main(randomTrips.get_options(options))

            # --validate is not called for pedestrians
            if vehicle == "pedestrian":
                network_files["routenames"].append(traffic_files["route"])
            else:
                network_files["routenames"].append(traffic_files["trips"])
                # clean up unused route file (was only used for validation)
                os.remove(traffic_files["route"])


    return network_files, traffic_files