import shutil

import sumolib
from airflow.decorators import task
from task.utils import SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import os
import logging
import subprocess

logger = logging.getLogger("airflow.task")


vclassRemove = {"passenger": ["--keep-edges.by-vclass", "passenger"],
                "publicTransport": ["--keep-edges.by-vclass", "passenger,bus,tram,rail_urban,rail"],
                "road": ["--remove-edges.by-vclass", "tram,rail_urban,rail_electric,bicycle,pedestrian"],
                "all": []}
possibleVClassOptions = '|'.join(vclassRemove.keys())

DEFAULT_NETCONVERT_OPTS = ('--geometry.remove,--roundabouts.guess,--ramps.guess,--junctions.join,'
                           '--tls.guess-signals,--tls.discard-simple,--tls.join,--output.original-names,'
                           '--junctions.corner-detail,5,--output.street-names,--remove-edges.isolated')

typemaps = {
    "net": os.path.join(TYPEMAP_DIR, "osmNetconvert.typ.xml"),
    "poly": os.path.join(TYPEMAP_DIR, "osmPolyconvert.typ.xml"),
    "urban": os.path.join(TYPEMAP_DIR, "osmNetconvertUrbanDe.typ.xml"),
    "pedestrians": os.path.join(TYPEMAP_DIR, "osmNetconvertPedestrians.typ.xml"),
    "ships": os.path.join(TYPEMAP_DIR, "osmNetconvertShips.typ.xml"),
    "bicycles": os.path.join(TYPEMAP_DIR, "osmNetconvertBicycle.typ.xml"),
    "aerialway": os.path.join(TYPEMAP_DIR, "osmNetconvertAerialway.typ.xml"),
    "bologna": os.path.join(TYPEMAP_DIR, "osmNetconvertUrbanBolognatyp.xml"),
}



#############################################################################################################################################
#                                                                  AIRFLOW TASK
#############################################################################################################################################
@task(task_id = "build_sumo_network", multiple_outputs=True, params = {"typemap" : None, "netconvert_typemap" : None, "oldapi_prefix" : None, "vehicle_classes" : ("all"), "netconvert_options" : DEFAULT_NETCONVERT_OPTS, "pedestrians" : False, "polyconvert_options" : "-v,--osm.keep-full-type", "verbose" : False})
def build_sumo_network(output_dir = None, network_files = None, **kwargs):
    """
    This task creates a SUMO network starting from an OSM network.

    Input:
    * prefix: Prefix for output file
    * osm_file: Full name of the osm file to import
    * typemap: Typemap file for the extraction of colored areas
    * netconvert_typemap: Typemap files for netconverter
    * tiles: Number of tiles used for retrieving OSM-data via the old api
    * vehicle_classes: Extract network for a reduced set of vehicle classes
    * output_directory: Directory in which to put the output files
    * netconvert_options: Comma-separated options for netconvert
    * pedestrians: Add pedestrian infrastructure to the network
    * polyconvert_options: Comma-separated options for polyconvert
    * gzip: Save gzipped network
    * verbose: Enable verbose netconvert output

    Output:
    * network_filename: Full name of the SUMO network file created
    """

    logging.info("##################################################")
    logging.info("Task BUILD SUMO NETWORK")
    logging.info("Params: {}".format(kwargs["params"]))
    logging.info("Output Directory: {}".format(output_dir))
    logging.info("OSM File: {}".format(network_files["osm_file"]))
    logging.info("##################################################")


    # Input Check
    if not os.path.exists(network_files["osm_file"]):
        raise RuntimeError("Download failed")

    simulation_network_files = {}

    buildArgs = kwargs["params"]
    buildArgs["osm_file"] = network_files["osm_file"]
    buildArgs["prefix"] = kwargs["params"]["prefix"]
    buildArgs["output_directory"] = output_dir
    buildArgs["gzip"] = kwargs["params"]["gzip"]

    simulation_network_files["additionalFiles"] = []
    simulation_network_files["routenames"] = []

    if kwargs["params"]["poly"]:
        # output name for the poly file, will be used by osmBuild and sumo-gui
        simulation_network_files["poly"] = os.path.join(output_dir, kwargs["params"]["prefix"] + ".poly.xml" + (".gz" if kwargs["params"]["gzip"] else ""))
        buildArgs["typemap"] = typemaps["poly"]
        # simulation_network_files["network"] = os.path.join(output_dir, network_filename)
        simulation_network_files["additionalFiles"].append(simulation_network_files["poly"])

    # simulation_network_files["taz"] = kwargs["params"]["prefix"] + "_district.taz.xml"
    # simulation_network_files["additionalFiles"].append(simulation_network_files["taz"])

    typefiles = [typemaps["net"]]
    typefiles.append(typemaps["bologna"])
    # leading space ensures that arguments starting with -- are not
    # misinterpreted as options
    netconvertOptions = " " + DEFAULT_NETCONVERT_OPTS
    if kwargs["params"].get("options"):
        netconvertOptions += "," + kwargs["params"]["options"]
    netconvertOptions += ",--tls.default-type,actuated" #attiva semafori intelligenti
    netconvertOptions += ",--junctions.join-dist,5"
    # netconvertOptions += ",--default.spreadtype,roadCenter"
    if "pedestrian" in kwargs["params"]["vehicles"]:
        # sidewalks are already included via typefile
        netconvertOptions += ",--crossings.guess"
        netconvertOptions += ",--osm.sidewalks"
        typefiles.append(typemaps["urban"])
        typefiles.append(typemaps["pedestrians"])
    if "ship" in kwargs["params"]["vehicles"]:
        typefiles.append(typemaps["ships"])
    if "bicycle" in kwargs["params"]["vehicles"]:
        typefiles.append(typemaps["bicycles"])
        netconvertOptions += ",--osm.bike-access"
    # special treatment for public transport
    if kwargs["params"]["publicTransport"]:
        simulation_network_files["stops"] = os.path.join(output_dir, kwargs["params"]["prefix"] + "_stops.add.xml")
        netconvertOptions += ",--ptstop-output,{}".format(simulation_network_files["stops"])
        simulation_network_files["ptlines"] = os.path.join(output_dir, kwargs["params"]["prefix"] + "_ptlines.add.xml")
        simulation_network_files["ptroutes"] = os.path.join(output_dir, kwargs["params"]["prefix"] + "_pt.rou.xml")
        netconvertOptions += ",--ptline-output,{}".format(simulation_network_files["ptlines"])
        simulation_network_files["additionalFiles"].append(simulation_network_files["stops"])
        simulation_network_files["routenames"].append(simulation_network_files["ptroutes"])
        netconvertOptions += ",--railway.topology.repair"
        typefiles.append(typemaps["aerialway"])
    if kwargs["params"]["leftHand"]:
        netconvertOptions += ",--lefthand"
    if kwargs["params"].get("verbose"):
        netconvertOptions += ",--verbose"
    if kwargs["params"]["decal"]:
        # change projection to web-mercator to match the background image projection
        netconvertOptions += ",--proj,+proj=merc +a=6378137 +b=6378137 +lat_ts=0.0 +lon_0=0.0 +x_0=0.0 +y_0=0 +k=1.0 +units=m +nadgrids=@null +wktext +no_defs"  # noqa

    if kwargs["params"]["carOnlyNetwork"]:
        vehicle_classes = []
        if kwargs["params"]["publicTransport"]:
            vehicle_classes += ["publicTransport"]
        else:
            vehicle_classes += ["passenger"]

        buildArgs["vehicle_classes"] = vehicle_classes

    buildArgs["netconvert_typemap"] = ','.join(typefiles)
    buildArgs["netconvert_options"] = netconvertOptions

    logging.info("Converting map data...")

    network_filename = build(**buildArgs)
    simulation_network_files["network"] = os.path.join(output_dir, network_filename)

    logging.info("Simulation network files: {}".format(simulation_network_files))

    return {"output_dir": output_dir, "network_files": simulation_network_files}


#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################

def getRelative(dirname, option):
    ld = len(dirname)
    if option[:ld] == dirname:
        return option[ld+1:]
    else:
        return option


def build(prefix = "osm", osm_file = None, typemap = None, netconvert_typemap = None, oldapi_prefix = None, tiles = 1, vehicle_classes = ("all"), output_directory = None, netconvert_options = DEFAULT_NETCONVERT_OPTS, pedestrians = False, polyconvert_options = "-v,--osm.keep-full-type", gzip = False, verbose = False, bindir=None, **kwargs):
    logger.info("Executing build method with arguments {}".format(locals()))

    if ((oldapi_prefix and osm_file) or not (oldapi_prefix or osm_file)):
        raise Exception("exactly one of the options --osm-file and --oldapi-prefix must be supplied")
    if typemap and not os.path.isfile(typemap.replace("${SUMO_HOME}", SUMO_HOME)):
        raise Exception('typemap file {} not found'.format(typemap))
    if not vehicle_classes or vehicle_classes[0] not in vclassRemove:
        raise Exception('invalid vehicle class {} given'.format(vehicle_classes))
    if not os.path.isdir(output_directory):
        raise Exception('output directory {} does not exist'.format(output_directory))

    netconvert = sumolib.checkBinary('netconvert', bindir)
    polyconvert = sumolib.checkBinary('polyconvert', bindir)

    netconvertOpts = [netconvert]
    if pedestrians:
        netconvertOpts += ['--sidewalks.guess', '--crossings.guess']

    if netconvert_typemap:
        netconvertOpts += ["-t", netconvert_typemap]
    netconvertOpts += netconvert_options.strip().split(',') + ['--osm-files']
    polyconvertOpts = ([polyconvert] + polyconvert_options.split(',') +
                       ['--type-file', typemap, '--osm-files'])

    custom_prefix = oldapi_prefix
    if custom_prefix:  # used old API
        num = tiles
        tiles = ",".join(["%s%s_%s.osm.xml" % (custom_prefix, i, num)
                          for i in range(num)])
        netconvertOpts += [tiles]
        polyconvertOpts += [tiles]
    else:  # used new API
        netconvertOpts += [osm_file]
        polyconvertOpts += [osm_file]
        custom_prefix = os.path.basename(osm_file).replace('.osm.xml', '')

    if prefix:
        custom_prefix = prefix

    netfile = custom_prefix + '.net.xml'
    if gzip:
        netfile += ".gz"
    
    for vehicle_class in vehicle_classes:
        netconvertOpts += vclassRemove[vehicle_class]

    netconvertOpts += ["-o", netfile]

    # write config
    cfg = custom_prefix + ".netccfg"
    # use relative paths where possible
    netconvertOpts = [getRelative(output_directory, o) for o in netconvertOpts]

    cmd_config = netconvertOpts + ["--save-configuration", cfg]
    logger.info("netconvert config command: %s", " ".join(cmd_config))
    ret = subprocess.call(cmd_config, cwd=output_directory)
    logger.info("netconvert config exit code: %s", ret)
    # first generates net condiguration, for repeatability, then uses the config to generate the net

    # Generate first network from OSM
    run_cmd = [netconvert, "-c", cfg]
    logger.info("netconvert run command: %s", " ".join(run_cmd))
    result = subprocess.run(run_cmd, cwd=output_directory, capture_output=True, text=True)
    logger.info("netconvert run exit code: %s", result.returncode)
    if result.returncode != 0: # AGGIUNTA GESTIONE ERROE DI NETCONVERT
        logger.error("netconvert STDOUT: %s", result.stdout)
        logger.error("netconvert STDERR: %s", result.stderr)
        raise RuntimeError(f"netconvert failed with exit code {result.returncode}")

    if typemap: # if typemap is active uses polyconvert to generate osm.poly.xml
        # write config
        cfg = custom_prefix + ".polycfg"
        polyconvertOpts += ["-n", netfile, "-o", custom_prefix + '.poly.xml']
        if gzip:
            polyconvertOpts[-1] += ".gz"
        # use relative paths where possible
        polyconvertOpts = [getRelative(output_directory, o) for o in polyconvertOpts]
        subprocess.call(polyconvertOpts + ["--save-configuration", cfg], cwd=output_directory)
        result_poly = subprocess.run([polyconvert, "-c", cfg], cwd=output_directory, capture_output=True, text=True)
        if result_poly.returncode != 0:
            logger.error("polyconvert STDOUT: %s", result_poly.stdout)
            logger.error("polyconvert STDERR: %s", result_poly.stderr)
            raise RuntimeError(f"polyconvert failed with exit code {result_poly.returncode}")

    return netfile