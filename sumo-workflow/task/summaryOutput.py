import subprocess

from airflow.decorators import task
from task.utils import sumolib, SUMO_HOME, SUMO_TOOLS, NIGHTLY_SUMO_HOME, TYPEMAP_DIR, logger, get_sumo_binary

import os
import logging
import pandas as pd
import xml.etree.ElementTree as ET

from matplotlib import pyplot as plt

logger = logging.getLogger("airflow.task")

@task(task_id = "plot_summary_plot", params = {"summary_chart_filename": "summary"})
def plot_summary_plot(output_dir = None, simulation_outputs = None, charts_dir = None, **kwargs):
    logging.info("##################################################")
    logging.info("Task PLOT SUMMARY PLOT")
    logging.info("Params: {}".format(kwargs.get("params", {})))
    logging.info("Simulation Output: {}".format(simulation_outputs))
    logging.info("##################################################")

    # FIX: Creazione cartella charts sicura
    target_charts_dir = os.path.join(output_dir, charts_dir) if charts_dir else output_dir
    os.makedirs(target_charts_dir, exist_ok=True)

    chart_filename = kwargs.get("params", {}).get("summary_chart_filename", "summary")
    output_png = os.path.join(target_charts_dir, f"{chart_filename}.png")
    # 3. Percorso del file summary_output.xml e dello script di SUMO
    input_xml = simulation_outputs["summary"]
    script_path = os.path.join(SUMO_TOOLS, "visualization", "plotXMLAttributes.py")
    # 4. Composizione del comando esatto
    cmd = [
        "python3", script_path,
        "-x", "time",
        "-y", "running,teleports,waiting",
        "-o", output_png,
        "--legend",
        "-b", input_xml
    ]
    logging.info(f"[SUMMARY PLOT] Esecuzione comando: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True)
        logging.info(f"[SUMMARY PLOT] Grafico generato con successo in: {output_png}")
    except Exception as e:
        logger.error(f"[SUMMARY PLOT] Errore durante l'esecuzione di plotXMLAttributes: {e}")
        raise e
    return output_png













#     logging.info("Generating summary plot...")
#     try:
#         generate_summary_plot(simulation_outputs["summary"], target_charts_dir, kwargs.get("params", {}).get("summary_chart_filename", "summary"), **kwargs)
#     except Exception as e:
#         logger.warning(f"[SUMMARY] Errore non-bloccante nella generazione del grafico di summary: {e}")

#     return {}


# def parse_summary_xml(xml_file):
#     if not os.path.exists(xml_file) or os.path.getsize(xml_file) == 0:
#         return pd.DataFrame()

#     time_list = []
#     loaded_list = []
#     inserted_list = []
#     running_list = []
#     waiting_list = []
#     ended_list = []
#     arrived_list = []
#     collisions_list = []
#     teleports_list = []
#     halting_list = []
#     stopped_list = []
#     mean_waiting_time_list = []
#     mean_travel_time_list = []
#     mean_speed_list = []
#     mean_speed_relative_list = []
#     duration_list = []

#     try:
#         # FIX: proper iterparse to avoid memory leaks
#         context = ET.iterparse(xml_file, events=('start', 'end'))
#         context = iter(context)
#         event, root = next(context)
        
#         for event, elem in context:
#             if event == 'end' and elem.tag == 'step':
#                 time_list.append(float(elem.attrib.get('time', 0.0)))
#                 loaded_list.append(int(elem.attrib.get('loaded', 0)))
#                 inserted_list.append(int(elem.attrib.get('inserted', 0)))
#                 running_list.append(int(elem.attrib.get('running', 0)))
#                 waiting_list.append(int(elem.attrib.get('waiting', 0)))
#                 ended_list.append(int(elem.attrib.get('ended', 0)))
#                 arrived_list.append(int(elem.attrib.get('arrived', 0)))
#                 collisions_list.append(int(elem.attrib.get('collisions', 0)))
#                 teleports_list.append(int(elem.attrib.get('teleports', 0)))
#                 halting_list.append(int(elem.attrib.get('halting', 0)))
#                 stopped_list.append(int(elem.attrib.get('stopped', 0)))
#                 mean_waiting_time_list.append(float(elem.attrib.get('meanWaitingTime', 0.0)))
#                 mean_travel_time_list.append(float(elem.attrib.get('meanTravelTime', 0.0)))
#                 mean_speed_list.append(float(elem.attrib.get('meanSpeed', 0.0)))
#                 mean_speed_relative_list.append(float(elem.attrib.get('meanSpeedRelative', 0.0)))
#                 duration_list.append(int(elem.attrib.get('duration', 0)))
                
#                 # Free memory
#                 root.clear()
#     except Exception as e:
#         logger.warning(f"[SUMMARY] Iterparse completato parzialmente con {len(time_list)} step recuperati (avviso: {e})")

#     df = pd.DataFrame({
#         'Time': time_list,
#         'Loaded': loaded_list,
#         'Inserted': inserted_list,
#         'Running': running_list,
#         'Waiting': waiting_list,
#         'Ended': ended_list,
#         'Arrived': arrived_list,
#         'Collisions': collisions_list,
#         'Teleports': teleports_list,
#         'Halting': halting_list,
#         'Stopped': stopped_list,
#         'MeanWaitingTime': mean_waiting_time_list,
#         'MeanTravelTime': mean_travel_time_list,
#         'MeanSpeed': mean_speed_list,
#         'MeanSpeedRelative': mean_speed_relative_list,
#         'Duration': duration_list
#     })
#     return df


# def generate_summary_plot(summary_output_filename, target_charts_dir, chart_filename, **kwargs):
#     xml_file_path = os.path.join(summary_output_filename)
#     summary_df = parse_summary_xml(xml_file_path)

#     if summary_df.empty or "Time" not in summary_df.columns:
#         logger.warning(f"[SUMMARY] Nessun dato disponibile in {summary_output_filename}")
#         return

#     summary_df = summary_df.set_index("Time")
#     summary_df = summary_df[["Running", "Waiting", "Teleports"]]
#     fig, ax = plt.subplots(figsize=(10, 6))
#     summary_df.plot(ax=ax)

#     ax.set_xlabel("Simulation time (s)")
#     ax.set_ylabel("Number of vehicles")
#     plt.legend(ncol=3, bbox_to_anchor=(1.0, 1.15))
#     plt.tight_layout()
#     plt.savefig(os.path.join(target_charts_dir, chart_filename + ".png"))
#     plt.close(fig)
