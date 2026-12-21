import sys
import os
from datetime import datetime
import json
import base64
import ssl
from task.mapCache import get_cached_map, save_to_cache, check_cache_coverage, merge_osm_files, generate_cache_preview
import shutil
import logging
from airflow.decorators import task
import gzip as gz
from datetime import timedelta

logger = logging.getLogger("airflow.task")

#certifi fornisce un bundle di certificati SSL aggiornato
try:
    import certifi
    HAVE_CERTIFI = True
except ImportError:
    HAVE_CERTIFI = False

try:
    import urllib.request as urlopen
    import urllib.parse as urlparse
    import http.client as httplib
except ImportError:
    import urllib as urlopen
    import urlparse
    import httplib

SUMO_HOME = os.environ.get("SUMO_HOME", "/usr/share/sumo")
sys.path.append(os.path.join(SUMO_HOME, "tools"))
import sumolib


@task(task_id="download_osm_network", multiple_outputs=True, retries=3,retry_delay=timedelta(seconds=5), retry_exponential_backoff=False )
def download_osm_network(**kwargs):
    
    network_files = {}
    use_cache = str(kwargs["params"].get("use_cache", True)).lower() in ["true", "1", "yes"] 
    print(f'params: {kwargs["params"]}')
    print(f'use cache: {use_cache}')
    # Read network configuration if provided (only if use_cache is True)
    """
    Se l'utente ha passato esplicitamente un file .osm già pronto nei parametri, riutilizza direttamente quella cartella senza scaricare nulla e termina subito il task.

    """
    if use_cache and "network_files" in kwargs["params"] and kwargs["params"]["network_files"]:
        osm_file = kwargs["params"]["network_files"]["osm_file"]
        parent_folder = os.path.dirname(osm_file)
        logger.info("Simulation directory {} already exists! Reusing.".format(parent_folder))

        with open(os.path.join(parent_folder, "bbox.txt"), "w") as file:
            file.write(str(kwargs["params"]["coords"]))

        network_files = {"osm_file": osm_file}
        return {"output_dir": parent_folder, "network_files": network_files}

    # Create simulation directory
    folder_name = datetime.now().strftime("%Y-%m-%d-%H-%M-%S")
    directory = kwargs["params"]["output_folder"]
    folder_path = os.path.join(directory, folder_name)

    if not os.path.exists(folder_path):
        logger.info("Simulation directory {} does not exists! Creating it".format(folder_path))
        os.makedirs(folder_path)
        logging.info("Folder {} created successfully in {}".format(folder_name, directory))
    else:
        logging.info("Folder {} already exists in {}".format(folder_name, directory))
        raise Exception("Folder {} already exists in {}".format(folder_name, directory))

    with open(os.path.join(folder_path, "bbox.txt"), "w") as file: 
        file.write(str(kwargs["params"]["coords"]))

    coords = kwargs["params"]["coords"]
    prefix = kwargs["params"]["prefix"]
    gzip_flag = kwargs["params"]["gzip"]
    suffix = ".osm.xml.gz" if gzip_flag else ".osm.xml"
    target_osm_name = prefix + "_bbox" + suffix
    
    target_osm_path = os.path.join(folder_path, target_osm_name)
    logger.info(f"target_osm_path: {target_osm_path}")

    if not use_cache:
        logger.info("[MAP CACHE] Cache disabled by user (use_cache=False). Downloading full map from Overpass...")
        osmArgs = dict(kwargs["params"])
        osmArgs["bbox"] = ",".join(map(str, coords))
        osmArgs["prefix"] = prefix
        osmArgs["output_dir"] = folder_path
        osmArgs["gzip"] = gzip_flag
        if kwargs["params"].get("poly"):
            osmArgs["shapes"] = True
        if 'osmMirror' in kwargs["params"]:
            osmArgs["url"] = kwargs["params"]["osmMirror"]
        if 'roadTypes' in kwargs["params"]:
            osmArgs["roadTypes"] = json.dumps(kwargs["params"]["roadTypes"])

        network_files["osm_file"] = get(**osmArgs)
        # generate_cache_preview(requested_coords=coords)
    else:
        exact_subtraction = kwargs["params"].get("exact_subtraction", True)
        coverage = check_cache_coverage(coords, exact_subtraction=exact_subtraction)
        status = coverage["status"]

        if status == "FULL_HIT":
            cached_files = coverage["cached_files"]
            west, south, east, north = coords[0], coords[1], coords[2], coords[3]
            if len(cached_files) == 1:
                cached_file = cached_files[0]
                logger.info(f"[MAP CACHE] Full Coverage HIT (Single File)! Filtering cached file {cached_file} to bbox and writing to {target_osm_path}...")
                filter_osm_to_bbox(cached_file, target_osm_path, west, south, east, north)
            else:
                logger.info(f"[MAP CACHE] Full Coverage HIT (Composite of {len(cached_files)} files)! Merging and filtering to {target_osm_path}...")
                temp_merged = os.path.join(folder_path, "temp_composite_cache.osm.xml")
                merge_osm_files(cached_files, temp_merged)
                filter_osm_to_bbox(temp_merged, target_osm_path, west, south, east, north)
                if os.path.exists(temp_merged):
                    try:
                        os.remove(temp_merged)
                    except Exception:
                        pass
            network_files["osm_file"] = target_osm_path
            generate_cache_preview(requested_coords=coords)

        elif status == "PARTIAL_HIT":
            logger.info(f"[MAP CACHE] Partial Coverage HIT! Fetching {len(coverage['missing_bboxes'])} missing sub-bboxes from Overpass...")
            downloaded_sub_files = []

            for idx, sub_bbox in enumerate(coverage["missing_bboxes"]):
                sub_prefix = f"{prefix}_sub_{idx}"
                osmArgs = dict(kwargs["params"])
                osmArgs["bbox"] = ",".join(map(str, sub_bbox))
                osmArgs["prefix"] = sub_prefix
                osmArgs["output_dir"] = folder_path
                osmArgs["gzip"] = gzip_flag
                if kwargs["params"].get("poly"):
                    osmArgs["shapes"] = True
                if 'osmMirror' in kwargs["params"]:
                    osmArgs["url"] = kwargs["params"]["osmMirror"]
                if 'roadTypes' in kwargs["params"]:
                    osmArgs["roadTypes"] = json.dumps(kwargs["params"]["roadTypes"])

                sub_file = get(**osmArgs)
                downloaded_sub_files.append(sub_file)

            files_to_merge = coverage["cached_files"] + downloaded_sub_files

            # Merge into a FULL (unfiltered) file first — this is what we save to cache
            # so that future runs can reuse the full accumulated area.
            full_merged_path = os.path.join(folder_path, prefix + "_merged_full.osm.xml")
            logger.info(f"[MAP CACHE] Merging {len(files_to_merge)} files into full merged file {full_merged_path}...")
            merge_osm_files(files_to_merge, full_merged_path)

            # Save the FULL merged file to cache (full coverage for future runs)
            save_to_cache(coords, full_merged_path)
            generate_cache_preview(requested_coords=coords)

            # Now filter the merged file to ONLY the requested bbox for this simulation
            west, south, east, north = coords[0], coords[1], coords[2], coords[3]
            logger.info(f"[MAP CACHE] Filtering merged file to requested bbox [{west},{south},{east},{north}]...")
            filter_osm_to_bbox(full_merged_path, target_osm_path, west, south, east, north)
            network_files["osm_file"] = target_osm_path

        else: # MISS
            logger.info("[MAP CACHE] Full Cache MISS. Downloading full map from Overpass...")
            osmArgs = dict(kwargs["params"])
            osmArgs["bbox"] = ",".join(map(str, coords))
            osmArgs["prefix"] = prefix
            osmArgs["output_dir"] = folder_path
            osmArgs["gzip"] = gzip_flag
            if kwargs["params"].get("poly"):
                osmArgs["shapes"] = True
            if 'osmMirror' in kwargs["params"]:
                osmArgs["url"] = kwargs["params"]["osmMirror"]
            if 'roadTypes' in kwargs["params"]:
                osmArgs["roadTypes"] = json.dumps(kwargs["params"]["roadTypes"])

            network_files["osm_file"] = get(**osmArgs)
            save_to_cache(coords, network_files["osm_file"])
            generate_cache_preview(requested_coords=coords)

    logging.info("osm_network_filename: {}".format(network_files["osm_file"]))
    logging.info("output_dir: {}".format(folder_path))

    return {"output_dir": folder_path, "network_files": network_files, "coords": coords}


#############################################################################################################################################
#                                                          OSM BBOX FILTER (Python puro)
#############################################################################################################################################

def filter_osm_to_bbox(input_path, output_path, west, south, east, north):
    """
    Filtra un file OSM XML mantenendo solo i nodi dentro il bounding box richiesto
    e le strade (way) che hanno almeno un nodo dentro il bbox.
    I nodi fuori bbox ma referenziati da strade mantenute vengono comunque inclusi
    (per evitare strade troncate).

    Args:
        input_path:  file OSM sorgente (puo' coprire area piu' grande del bbox)
        output_path: file OSM destinazione (solo elementi nel bbox)
        west, south, east, north: bbox in WGS84
    """
    import xml.etree.ElementTree as ET

    logger.info(f"[OSM Filter] Input: {input_path}")
    logger.info(f"[OSM Filter] Bbox: west={west} south={south} east={east} north={north}")

    tree = ET.parse(input_path)
    root = tree.getroot()

    # --- Passo 1: individua i nodi dentro il bbox ---
    nodes_in_bbox = set() # per definizione senza duplicati
    all_node_ids  = set()
    for node_elem in root.findall('node'):
        nid = node_elem.get('id')
        all_node_ids.add(nid)
        try:
            lat = float(node_elem.get('lat', 0))
            lon = float(node_elem.get('lon', 0))
        except (TypeError, ValueError):
            continue
        if south <= lat <= north and west <= lon <= east:
            nodes_in_bbox.add(nid)

    # semplicemete estrae tutti i nodi della box grande e poi fa il test di quelli che stanno nei confini fi quella piccola

    logger.info(f"[OSM Filter] Nodi totali: {len(all_node_ids)}, dentro bbox: {len(nodes_in_bbox)}")

    # --- Passo 2: trova le way (strade) con almeno un nodo nel bbox ---
    ways_to_keep  = set()
    extra_node_ids = set()  # nodi fuori bbox referenziati da way mantenute
    for way_elem in root.findall('way'):
        nd_refs = [nd.get('ref') for nd in way_elem.findall('nd')] # per ogni way trova tutti i nodi ref, ovvero una strada come sequenza di nodi
        if any(ref in nodes_in_bbox for ref in nd_refs): # controlla se anche solo uno dei nodi ref è in quelli da tenere
            ways_to_keep.add(way_elem.get('id')) # se si allora tiene tutti i nodi ref che compongono la way
            for ref in nd_refs:
                if ref not in nodes_in_bbox:
                    extra_node_ids.add(ref) # i nodi che non fanno parte della box sono messi come extra, ma comunque tenuti

    logger.info(f"[OSM Filter] Way da mantenere: {len(ways_to_keep)}, nodi extra (fuori bbox ma referenziati): {len(extra_node_ids)}")

    all_nodes_to_keep = nodes_in_bbox | extra_node_ids # unione

    # --- Passo 3: rimuovi gli elementi non necessari ---
    to_remove = []
    for elem in list(root):
        tag = elem.tag
        if tag == 'node':
            if elem.get('id') not in all_nodes_to_keep:
                to_remove.append(elem)
        elif tag == 'way':
            if elem.get('id') not in ways_to_keep:
                to_remove.append(elem)
        elif tag == 'relation':
            # Le relation (restrizioni di svolta ecc.) vengono mantenute solo
            # se referenziano esclusivamente way/nodi mantenuti.
            member_ids = {m.get('ref') for m in elem.findall('member')}
            way_members = {m.get('ref') for m in elem.findall('member') if m.get('type') == 'way'}
            if not way_members.issubset(ways_to_keep):
                to_remove.append(elem)

    for elem in to_remove:
        root.remove(elem)

    # --- Aggiorna il bounds element ---
    bounds_elem = root.find('bounds')
    if bounds_elem is not None:
        bounds_elem.set('minlat', str(south))
        bounds_elem.set('minlon', str(west))
        bounds_elem.set('maxlat', str(north))
        bounds_elem.set('maxlon', str(east))
    # nuova bbox

    # --- Scrivi il file filtrato ---
    tree.write(output_path, encoding='unicode', xml_declaration=True)
    logger.info(f"[OSM Filter] File filtrato scritto in: {output_path}")
    logger.info(f"[OSM Filter] Nodi mantenuti: {len(all_nodes_to_keep)}, Way mantenute: {len(ways_to_keep)}")



#############################################################################################################################################
#                                                                  SUMO FUNCTIONS
#############################################################################################################################################


def readCompressed(conn, urlpath, query, roadTypesJSON, getShapes, filename):
    # generate query string for each road-type category
    queryStringNode = []
    logger.info("readCompressed executed with arguments : {}".format(locals()))

    commonQueryStringNode = """
    <query type="nwr">
        <has-kv k="highway"/>
        <has-kv k="highway" modv="not" regv="footway|cycleway|path|service|pedestrian|steps|bridleway|proposed|construction|elevator|platform|raceway|access|abandoned"/>
        {query}
    </query>
    """

    if roadTypesJSON:
        for key in roadTypesJSON:
            for val in roadTypesJSON[key]:
                queryStringNode.append(commonQueryStringNode.format(
                    query=query + '<has-kv k="%s" v="%s"/>' % (key, val)))

    else:
        queryStringNode.append(commonQueryStringNode.format(query=query))

    queryStringNode = "".join(queryStringNode)

    unionQueryString = f"""
    <union>
        <union>
            {queryStringNode}
        </union>
        <recurse type="down"/>
    </union>
    """

    full_query = f"""
        <osm-script timeout="240" element-limit="1073741824"> 
        {unionQueryString}
        <print mode="meta"/>
        </osm-script>"""
    # tempo massimo 4 minuti e 1GB di RAM per Overpass
    logger.info("Overpass full query:\n%s", full_query)

    headers = {
        'Accept-Encoding': 'gzip',
        'User-Agent': 'unibo-sumo-workflow/1.0 (tesi fdelduca)',
        'From': 'filippo.delduca@studio.unibo.it' #alcuni mirror bloccano richieste anonime o senza identificazione
    }

    conn.request("POST", "/" + urlpath, full_query, headers=headers)

    response = conn.getresponse()
    if response.status != 200:
        body_preview = response.read(500).decode("utf-8", errors="ignore")
        logger.error("Overpass error %s, body: %s", response.status, body_preview)
        raise RuntimeError(f"Overpass download failed with status {response.status}")

    print(response.status, response.reason)
    if response.status == 200:
        content_encoding = response.getheader("Content-Encoding")
        is_gzipped = content_encoding and "gzip" in content_encoding # abbiamo messo accept encoding gzip, quindi sarà True

        with open(filename, "wb") as out:
            if filename.endswith(".gz"):
                if is_gzipped:
                    out.write(response.read())
                else:
                    with gz.GzipFile(fileobj=out, mode="wb") as f:
                        f.write(response.read())
            else:
                if is_gzipped:
                    out.write(gz.decompress(response.read()))
                else:
                    out.write(response.read())


def get(prefix="osm", bbox=None, tiles=1, output_dir=None, area=None, polygon=None, url="https://overpass-api.de/api/interpreter", wikidata=False, roadTypes=None, shapes=False, gzip=False, **kwargs):
    logger.info("Executing get method with arguments {}".format(locals())) # locals() restituisce un dizionario con tutte le variabili locali correnti nello scope della funzione
    logger.info("{}".format(url))
    if polygon: # da poligono complesso a box
        west = 1e400 # infinito positivo, in modo che al primo confronto siano sempre aggiornati
        south = 1e400
        east = -1e400 # infinito negativo
        north = -1e400
        for area in sumolib.output.parse_fast(polygon, 'poly', ['shape']):
            for coord in area.shape.split():
                point = tuple(map(float, coord.split(',')))
                west = min(point[0], west)
                south = min(point[1], south)
                east = max(point[0], east)
                north = max(point[1], north)
    if bbox:
        west, south, east, north = [float(v) for v in bbox.split(',')]

    if output_dir:
        prefix = os.path.join(output_dir, prefix)

    endpoint_urls = []
    if isinstance(url, str):
        endpoint_urls.append(url)
    elif hasattr(url, "geturl"):
        endpoint_urls.append(url.geturl())

    fallback_endpoints = [
        "https://overpass-api.de/api/interpreter",
        "https://lz4.overpass-api.de/api/interpreter",
        "https://overpass.kumi.systems/api/interpreter"
    ]
    for ep in fallback_endpoints:
        if ep not in endpoint_urls:
            endpoint_urls.append(ep)

    roadTypesJSON = json.loads(roadTypes.replace("\'", "\"").lower()) if roadTypes else {} # sotituisce apici singoli con doppi
    suffix = ".osm.xml.gz" if gzip else ".osm.xml"

    last_error = None
    for current_url in endpoint_urls:
        logger.info(f"Attempting to download map from Overpass mirror: {current_url}")
        parsed_url = urlparse.urlparse(current_url) if "http" in current_url else urlparse.urlparse("https://" + current_url)
        # Per ogni URL candidato, lo fa passare per urlparse per estrarne componenti separati (hostname, port, scheme, path)
        try:
            if os.environ.get("https_proxy") is not None:
                headers = {}
                proxy_url = urlparse.urlparse(os.environ.get("https_proxy"))
                if proxy_url.username and proxy_url.password:
                    auth = '%s:%s' % (proxy_url.username, proxy_url.password)
                    headers['Proxy-Authorization'] = 'Basic ' + base64.b64encode(auth)
                conn = httplib.HTTPSConnection(proxy_url.hostname, proxy_url.port)
                conn.set_tunnel(parsed_url.hostname, 443, headers)
            else:
                if parsed_url.scheme == "https":
                    if HAVE_CERTIFI:
                        context = ssl.create_default_context(cafile=certifi.where())
                        conn = httplib.HTTPSConnection(parsed_url.hostname, parsed_url.port, context=context)
                    else:
                        conn = httplib.HTTPSConnection(parsed_url.hostname, parsed_url.port)
                else:
                    conn = httplib.HTTPConnection(parsed_url.hostname, parsed_url.port)

            if area:
                if area < 3600000000:
                    area += 3600000000
                readCompressed(conn, parsed_url.path, '<area-query ref="%s"/>' %
                               area, roadTypesJSON, shapes, prefix + "_city" + suffix)
            if bbox or polygon:
                if tiles == 1: # 1 o più richieste a seconda di tiles
                    readCompressed(conn, parsed_url.path, '<bbox-query n="%s" s="%s" w="%s" e="%s"/>' %
                                   (north, south, west, east), roadTypesJSON,
                                   shapes,
                                   prefix + "_bbox" + suffix)
                else:
                    num = tiles
                    b = west
                    for i in range(num):
                        e = b + (east - west) / float(num)
                        readCompressed(conn, parsed_url.path, '<bbox-query n="%s" s="%s" w="%s" e="%s"/>' % (
                            north, south, b, e), roadTypesJSON, shapes,
                            "%s%s_%s%s" % (prefix, i, num, suffix))
                        b = e
            conn.close()
            logger.info("Download succeeded from: {}".format(current_url))
            if bbox or polygon:
                if tiles == 1:
                    return prefix + "_bbox" + suffix
            if area:
                return prefix + "_city" + suffix
            return prefix + suffix
        except Exception as e:
            logger.warning("Overpass download from {} failed: {}".format(current_url, e))
            last_error = e
            try:
                conn.close()
            except Exception:
                pass
            continue

    raise RuntimeError("All Overpass API mirrors failed. Last error: {}".format(last_error))
