import os
import json
import shutil
import logging
import gzip
import xml.etree.ElementTree as ET
import shapely.geometry
from shapely.ops import unary_union
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.patches as patches
import contextily as cx

logger = logging.getLogger("airflow.task")
# CONTEXTILY_PROVIDER = cx.providers.Esri.WorldImagery
# CONTEXTILY_PROVIDER = cx.providers.Esri.WorldGrayCanvas
CONTEXTILY_PROVIDER = cx.providers.Esri.WorldImagery
if os.path.exists("/opt/airflow"):
    CACHE_DIR = "/opt/airflow/cache"
else:
    CACHE_DIR = "/home/fdelduca/tesi/sumo-workflow/cache"
METADATA_FILE = os.path.join(CACHE_DIR, "metadata.json")
PREVIEW_IMAGE_PATH = os.path.join(CACHE_DIR, "cache_overview.png")

def init_cache():
    if not os.path.exists(CACHE_DIR):
        os.makedirs(CACHE_DIR, exist_ok=True)
    if not os.path.exists(METADATA_FILE):
        with open(METADATA_FILE, "w") as f:
            json.dump([], f)

def get_cached_map(coords):
    """
    Checks if a cached map fully contains the requested bounding box coordinates [west, south, east, north].
    If found, returns the path to the cached file.
    """
    init_cache()
    try:
        with open(METADATA_FILE, "r") as f:
            cache_list = json.load(f)
    except Exception:
        cache_list = []

    req_w, req_s, req_e, req_n = coords

    for entry in cache_list:
        cache_w, cache_s, cache_e, cache_n = entry["coords"]
        file_name = entry["file_name"]
        
        # Check if requested bbox is fully contained within cached bbox
        if req_w >= cache_w and req_e <= cache_e and req_s >= cache_s and req_n <= cache_n:
            cached_file_path = os.path.join(CACHE_DIR, file_name)
            if os.path.exists(cached_file_path):
                logger.info(f"[MAP CACHE] Full Cache HIT! BBox {coords} is contained inside cached BBox {entry['coords']} ({file_name})")
                return cached_file_path

    return None


def check_cache_coverage(coords, exact_subtraction=True):
    """
    Analyzes coverage of requested coords [west, south, east, north] against cache.
    Returns a dict with:
      - 'status': 'FULL_HIT' | 'PARTIAL_HIT' | 'MISS'
      - 'cached_files': list of file paths that cover part of the requested area
      - 'missing_bboxes': list of [west, south, east, north] sub-bboxes that need to be fetched from Overpass
    """
    init_cache()
    req_w, req_s, req_e, req_n = coords
    req_geom = shapely.geometry.box(req_w, req_s, req_e, req_n) # crea un oggetto poligono per potere avere metodi come la differenza, intersezione..

    try:
        with open(METADATA_FILE, "r") as f:
            cache_list = json.load(f)
    except Exception:
        cache_list = []

    cached_geoms = []
    relevant_files = []

    for entry in cache_list:
        cw, cs, ce, cn = entry["coords"]
        c_file = os.path.join(CACHE_DIR, entry["file_name"])
        if os.path.exists(c_file):
            c_geom = shapely.geometry.box(cw, cs, ce, cn)
            if req_geom.intersects(c_geom): # if the entry is even partially intersecting, it is relevant and we keep it
                cached_geoms.append(c_geom)
                relevant_files.append(c_file)

    if not cached_geoms: # if none of the cached maps is relevant it's a MISS-> full request to OVERPASS
        logger.info(f"[MAP CACHE] Coverage MISS for BBox {coords}")
        return {
            "status": "MISS",
            "cached_files": [],
            "missing_bboxes": [coords]
        }

    union_cached = unary_union(cached_geoms) # Return the union of a sequence of geometries in one single gemometry
    diff = req_geom.difference(union_cached) # difference betweeen the requested geom and the cached union
    
    if diff.is_empty:
        logger.info(f"[MAP CACHE] Full Coverage HIT for BBox {coords}")
        # Find single best file if fully covered by one, or return relevant_files
        full_hit_file = get_cached_map(coords) # gets the first map that covers all the requested one, not the best
        return {
            "status": "FULL_HIT",
            "cached_files": [full_hit_file] if full_hit_file else relevant_files,
            "missing_bboxes": []
        }

    # Extract bounding boxes for missing parts
    missing_bboxes = []
    if diff.geom_type == 'Polygon':
        missing_bboxes.append(list(diff.bounds))
    elif diff.geom_type == 'MultiPolygon':
        for poly in diff.geoms:
            missing_bboxes.append(list(poly.bounds))

    logger.info(f"[MAP CACHE] Partial Coverage HIT! Covered by {len(relevant_files)} files. Missing {len(missing_bboxes)} sub-bboxes.")
    return {
        "status": "PARTIAL_HIT",
        "cached_files": relevant_files,
        "missing_bboxes": missing_bboxes
    }


def merge_osm_files(input_files, output_file):
    """
    Merges multiple OSM XML / OSM.GZ files into a single unified OSM XML file,
    deduplicating nodes, ways, and relations by ID.
    """
    seen_nodes = set() # to avoid duplicates between overlapping areas
    seen_ways = set()
    seen_relations = set()

    osm_root = ET.Element("osm", version="0.6", generator="SimOps_Map_Cache_Merger")
    nodes_list = []
    ways_list = []
    relations_list = []

    for file_path in input_files:
        if not os.path.exists(file_path):
            continue
        
        opener = gzip.open if file_path.endswith(".gz") else open
        try:
            with opener(file_path, "rt", encoding="utf-8", errors="ignore") as f:
                tree = ET.parse(f)
                root = tree.getroot()
                
                for child in root:
                    elem_type = child.tag
                    elem_id = child.attrib.get("id")
                    
                    if elem_type == "node":
                        if elem_id not in seen_nodes:
                            seen_nodes.add(elem_id)
                            nodes_list.append(child)
                    elif elem_type == "way":
                        if elem_id not in seen_ways:
                            seen_ways.add(elem_id)
                            ways_list.append(child)
                    elif elem_type == "relation":
                        if elem_id not in seen_relations:
                            seen_relations.add(elem_id)
                            relations_list.append(child)
        except Exception as e:
            logger.error(f"[MAP CACHE] Error merging OSM file {file_path}: {e}")

    # Enforce correct OSM XML ordering: nodes first, then ways, then relations
    for n in nodes_list:
        osm_root.append(n)
    for w in ways_list:
        osm_root.append(w)
    for r in relations_list:
        osm_root.append(r)

    # Write merged result
    tree = ET.ElementTree(osm_root)
    if output_file.endswith(".gz"):
        with gzip.open(output_file, "wb") as f:
            tree.write(f, encoding="utf-8", xml_declaration=True)
    else:
        with open(output_file, "wb") as f:
            tree.write(f, encoding="utf-8", xml_declaration=True)

    logger.info(f"[MAP CACHE] Successfully merged {len(input_files)} OSM files into {output_file} (Nodes: {len(seen_nodes)}, Ways: {len(seen_ways)})")


def save_to_cache(coords, file_path):
    """
    Saves a downloaded map file to the cache directory and records its coordinates.
    """
    init_cache()
    if not os.path.exists(file_path):
        logger.warning(f"[MAP CACHE] Cannot save to cache: source file {file_path} does not exist")
        return

    req_w, req_s, req_e, req_n = coords
    suffix = ".osm.xml.gz" if file_path.endswith(".gz") else ".osm.xml"
    file_name = f"map_{req_w:.4f}_{req_s:.4f}_{req_e:.4f}_{req_n:.4f}{suffix}"
    dest_path = os.path.join(CACHE_DIR, file_name)

    try:
        shutil.copy(file_path, dest_path)
        
        with open(METADATA_FILE, "r") as f:
            cache_list = json.load(f)
            
        if not any(entry["file_name"] == file_name for entry in cache_list):
            cache_list.append({
                "coords": coords,
                "file_name": file_name
            })
            with open(METADATA_FILE, "w") as f:
                json.dump(cache_list, f, indent=4)
        logger.info(f"[MAP CACHE] Successfully saved map to cache: {file_name}")
    except Exception as e:
        logger.error(f"[MAP CACHE] Failed to save file to cache: {e}")

    generate_cache_preview(requested_coords=coords)


def generate_cache_preview(requested_coords=None):
    """
    Generates a static PNG image showing all cached BBoxes (green) and optional requested BBox (blue).
    Saves image to CACHE_DIR and web_page/images/ if available.
    """
    init_cache()
    try:
        with open(METADATA_FILE, "r") as f:
            cache_list = json.load(f)
    except Exception:
        cache_list = []

    fig, ax = plt.subplots(figsize=(10, 8))
    ax.set_title("SimOps - Mappe in Cache (Geographic BBoxes)", fontsize=14, fontweight='bold')
    ax.set_xlabel("Longitudine (West / East)")
    ax.set_ylabel("Latitudine (South / North)")
    ax.grid(True, linestyle="--", alpha=0.5)

    all_w, all_s, all_e, all_n = [], [], [], []

    for idx, entry in enumerate(cache_list):
        cw, cs, ce, cn = entry["coords"]
        all_w.append(cw)
        all_e.append(ce)
        all_s.append(cs)
        all_n.append(cn)
        
        rect = patches.Rectangle((cw, cs), ce - cw, cn - cs, linewidth=1.5, edgecolor='green', facecolor='green', alpha=0.18, label='Mappa in Cache' if idx == 0 else "")
        ax.add_patch(rect)
        ax.text((cw + ce)/2.0, (cs + cn)/2.0, f"Cache #{idx+1}", color='darkgreen', fontsize=9, ha='center', va='center', fontweight='bold')

    if requested_coords and len(requested_coords) >= 4:
        rw, rs, re, rn = requested_coords
        all_w.append(rw)
        all_e.append(re)
        all_s.append(rs)
        all_n.append(rn)
        rect_req = patches.Rectangle((rw, rs), re - rw, rn - rs, linewidth=2.5, edgecolor='blue', facecolor='none', linestyle='--', label='Richiesta Corrente')
        ax.add_patch(rect_req)

    if all_w and all_s:
        min_w, max_e = min(all_w), max(all_e)
        min_s, max_n = min(all_s), max(all_n)
        pad_w = max(0.01, (max_e - min_w) * 0.15)
        pad_h = max(0.01, (max_n - min_s) * 0.15)
        ax.set_xlim(min_w - pad_w, max_e + pad_w)
        ax.set_ylim(min_s - pad_h, max_n + pad_h)
    else:
        ax.set_xlim(11.30, 11.40)
        ax.set_ylim(44.40, 44.52)

    # Imposta un aspect-ratio corretto per le coordinate geografiche (WGS84)
    # in base alla latitudine media dell'area per evitare distorsioni.
    import math
    if all_s:
        avg_lat = sum(all_s + all_n) / (2.0 * len(all_s))
    else:
        avg_lat = 44.5
    ax.set_aspect(1.0 / math.cos(math.radians(avg_lat))) # calcola il fattore di correzione basato sul coseno della latitudine media 

    # Add real OpenStreetMap background tiles under the plot
    try:
        import contextily as cx
        cx.add_basemap(ax, crs="EPSG:4326", source=CONTEXTILY_PROVIDER)
        logger.info("[MAP CACHE] Added OpenStreetMap basemap tiles to preview image")
    except Exception as e:
        logger.warning(f"[MAP CACHE] Could not add OpenStreetMap basemap tiles: {e}")

    ax.legend(loc='upper right')
    plt.tight_layout()

    # Save preview image
    try:
        plt.savefig(PREVIEW_IMAGE_PATH, dpi=150)
        logger.info(f"[MAP CACHE] Generated cache preview image at {PREVIEW_IMAGE_PATH}")
        
        # Also copy to web_page/images/ if directory exists
        web_img_dir = "/home/fdelduca/tesi/sumo-workflow/web_page/images"
        if os.path.exists(web_img_dir):
            dest_file = os.path.join(web_img_dir, "cache_overview.png")
            try:
                if not os.path.samefile(PREVIEW_IMAGE_PATH, dest_file):
                    shutil.copy(PREVIEW_IMAGE_PATH, dest_file)
                    logger.info(f"[MAP CACHE] Copied preview image to {web_img_dir}/cache_overview.png")
                else:
                    logger.info(f"[MAP CACHE] Preview image already linked via symlink, skipping copy")
            except Exception as e:
                logger.warning(f"[MAP CACHE] Symlink/copy check bypassed: {e}")
    except Exception as e:
        logger.error(f"[MAP CACHE] Failed to save cache preview image: {e}")
    finally:
        plt.close(fig)
