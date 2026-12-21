#!/usr/bin/env python3
"""
Script: plot.py
Genera per ogni singolo task della pipeline un grafico a barre dedicato con confronto tra mappe,
un grafico a barre impilate (stacked bar chart) per la scomposizione temporale dei task,
e salva tutti i file nella sottocartella <simulation_folder>/plots/.
"""

import os
import sys
import argparse
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt

# Elenco ordinato dei task della pipeline
TASKS_TO_PLOT = [
    "download_osm_network",
    "compute_partitions",
    "build_sumo_network",
    "remove_u_turn",
    "generate_network_grid",
    "generate_taz_poly",
    "generate_taz",
    "generate_od_matrix",
    "generate_vtype",
    "generate_trips",
    "generate_sumo_configuration",
    "run_distributed_simulation",
    "choose_output_task",
    "plot_summary_plot",
    "plot_emission_chart",
    "plot_traffic_chart"
]

TASK_TITLES = {
    "download_osm_network": "Download OSM Network",
    "compute_partitions": "Compute Partitions",
    "build_sumo_network": "Build SUMO Network ",
    "remove_u_turn": "Remove U-Turns",
    "generate_network_grid": "Generate Network Grid",
    "generate_taz_poly": "Generate TAZ Polygons",
    "generate_taz": "Generate TAZ",
    "generate_od_matrix": "Generate OD Matrix",
    "generate_vtype": "Generate Vehicle Types (vType)",
    "generate_trips": "Generate Trips (DUA / Duarouter)",
    "generate_sumo_configuration": "Generate SUMO Configuration",
    "run_distributed_simulation": "Run Distributed SUMO Simulation",
    "choose_output_task": "Choose Output Task",
    "plot_summary_plot": "Plot Summary Chart",
    "plot_emission_chart": "Plot Emission Chart",
    "plot_traffic_chart": "Plot Traffic Chart",
    "Wall_Clock_Duration_s": "Durata Totale Pipeline"
}

MAP_COLORS = {
    "Centro Storico": "#3498DB",                   # Blu
    "Bologna Intera": "#E74C3C",                   # Rosso
    "Mappa 1 (Piccola - Centro)": "#3498DB",       # Blu
    "Mappa 2 (Media - Urbano)": "#2ECC71",         # Verde
    "Mappa 3 (Grande - Metropolitano)": "#E74C3C"  # Rosso
}
DEFAULT_PALETTE = ['#3498DB', '#E74C3C', '#2ECC71', '#9B59B6', '#F39C12', '#1ABC9C']

# Palette a 16 colori distinti e armoniosi per i singoli task nella pila
TASK_PALETTE = [
    "#4E79A7", "#A0CBE8", "#F28E2B", "#FFBE7D",
    "#59A14F", "#8CD17D", "#B6992D", "#F1CE63",
    "#499894", "#86BCB6", "#E15759", "#FF9D9A",
    "#79706E", "#BAB0AC", "#D37295", "#FABFD2"
]


def parse_args():
    latest_candidates = [
        "/home/fdelduca/tesi/completo_mono/latest_benchmark_dir.txt",
        "/home/fdelduca/tesi/benchmarks/latest_benchmark_dir.txt",
        "/home/fdelduca/tesi/latest_benchmark_dir.txt"
    ]
    default_dir = "/home/fdelduca/tesi/completo_mono"
    for lf in latest_candidates:
        if os.path.exists(lf):
            try:
                with open(lf, "r") as f:
                    content = f.read().strip()
                    if content and os.path.exists(content):
                        default_dir = content
                        break
            except Exception:
                pass

    parser = argparse.ArgumentParser(description="Plot: Generazione grafici individuali e stacked per task in <simulation_folder>/plots/")
    parser.add_argument("--dir", type=str, default=default_dir, help=f"Cartella del benchmark contenente benchmark_stats.csv (default: {default_dir})")
    parser.add_argument("--csv", type=str, default=None, help="Percorso diretto a un file CSV alternativo")
    parser.add_argument("--format", type=str, choices=["png", "pdf", "both"], default="png", help="Formato immagine (default: png)")
    return parser.parse_args()


def compute_statistics_accurately(df, task_name):
    """
    Calcola Media e Deviazione Standard campionaria (ddof=1) in modo matematicamente rigoroso.
    """
    map_order = ["Centro Storico", "Bologna Intera"]
    mappe = [m for m in map_order if m in df['Mappa'].unique()] + [m for m in sorted(df['Mappa'].unique()) if m not in map_order]
    means = []
    stds = []
    
    for m in mappe:
        series = df[df['Mappa'] == m][task_name].dropna()
        k = len(series)
        
        if k == 0:
            means.append(0.0)
            stds.append(0.0)
        elif k == 1:
            means.append(float(series.iloc[0]))
            stds.append(0.0)
        else:
            mean_val = float(series.mean())
            std_val = float(series.std(ddof=1))
            means.append(mean_val)
            stds.append(std_val if not np.isnan(std_val) else 0.0)
            
    return mappe, means, stds


def plot_single_task(task_name, df, output_plots_dir, idx, img_format="png"):
    mappe, means, stds = compute_statistics_accurately(df, task_name)
    
    fig, ax = plt.subplots(figsize=(8, 6))
    bar_colors = [MAP_COLORS.get(m, DEFAULT_PALETTE[i % len(DEFAULT_PALETTE)]) for i, m in enumerate(mappe)]
    x_pos = np.arange(len(mappe))
    
    bars = ax.bar(
        x_pos, 
        means, 
        yerr=stds, 
        capsize=6, 
        color=bar_colors, 
        edgecolor='black', 
        linewidth=1.2,
        alpha=0.85,
        width=0.55
    )
    
    max_val = max([m + s for m, s in zip(means, stds)]) if means else 1.0
    for bar, mean_val, std_val in zip(bars, means, stds):
        yval = bar.get_height()
        label_y = yval + (std_val if not np.isnan(std_val) else 0) + (max_val * 0.02)
        std_str = f" ± {std_val:.2f}" if std_val > 0 else ""
        ax.text(
            bar.get_x() + bar.get_width() / 2.0, 
            label_y, 
            f"{mean_val:.2f}s{std_str}", 
            ha='center', 
            va='bottom', 
            fontsize=10, 
            fontweight='bold'
        )
        
    title_label = TASK_TITLES.get(task_name, task_name.replace("_", " ").title())
    ax.set_title(f"{title_label}", fontsize=14, fontweight='bold', pad=15)
    ax.set_ylabel("Durata (Secondi)", fontsize=12, fontweight='bold')
    ax.set_xticks(x_pos)
    ax.set_xticklabels(mappe, fontsize=11, fontweight='medium')
    ax.set_ylim(0, max_val * 1.18 if max_val > 0 else 1.0)
    ax.grid(axis='y', linestyle='--', alpha=0.6)
    ax.set_axisbelow(True)
    
    plt.tight_layout()
    
    prefix = f"{idx:02d}_{task_name}"
    saved_paths = []
    
    if img_format in ["png", "both"]:
        png_path = os.path.join(output_plots_dir, f"{prefix}.png")
        plt.savefig(png_path, dpi=300)
        saved_paths.append(png_path)
        
    if img_format in ["pdf", "both"]:
        pdf_path = os.path.join(output_plots_dir, f"{prefix}.pdf")
        plt.savefig(pdf_path, dpi=300)
        saved_paths.append(pdf_path)
        
    plt.close(fig)
    return saved_paths


def plot_stacked_tasks(df, output_plots_dir, img_format="png"):
    """
    Genera un grafico a barre impilate (stacked bar chart) con tutti i task colorati diversamente,
    sia in valore assoluto (secondi) che in percentuale di incidenza (100%).
    """
    map_order = ["Centro Storico", "Bologna Intera"]
    mappe = [m for m in map_order if m in df['Mappa'].unique()] + [m for m in sorted(df['Mappa'].unique()) if m not in map_order]
    if len(mappe) == 0:
        return []

    available_tasks = [t for t in TASKS_TO_PLOT if t in df.columns]
    
    # Calcola la media di ciascun task per mappa
    task_means = {t: [] for t in available_tasks}
    for m in mappe:
        sub = df[df['Mappa'] == m]
        for t in available_tasks:
            task_means[t].append(float(sub[t].mean()) if t in sub.columns else 0.0)

    x = np.arange(len(mappe))
    width = 0.45
    
    # Colori per i task
    colors = [TASK_PALETTE[i % len(TASK_PALETTE)] for i in range(len(available_tasks))]

    # -------------------------------------------------------------
    # 1. Grafico a barre impilate: DURATA ASSOLUTA (Secondi)
    # -------------------------------------------------------------
    fig, ax = plt.subplots(figsize=(11, 7.5))
    bottom = np.zeros(len(mappe))

    for i, t in enumerate(available_tasks):
        vals = np.array(task_means[t])
        title = TASK_TITLES.get(t, t)
        ax.bar(
            x, vals, width, 
            bottom=bottom, 
            label=title, 
            color=colors[i], 
            edgecolor='black', 
            linewidth=0.6,
            alpha=0.9
        )
        # Etichetta sul segmento solo se sufficientemente spesso (>= 25s)
        for j in range(len(mappe)):
            if vals[j] >= 25.0:
                ax.text(
                    x[j], bottom[j] + vals[j] / 2.0, 
                    f"{vals[j]:.1f}s", 
                    ha='center', va='center', 
                    fontsize=10, fontweight='bold', 
                    color='white' if i in (11, 14) else 'black'
                )
        bottom += vals

    # Etichetta totale in cima a ciascuna barra
    for j in range(len(mappe)):
        ax.text(
            x[j], bottom[j] + (max(bottom) * 0.02), 
            f"Totale: {bottom[j]:.1f}s", 
            ha='center', va='bottom', 
            fontsize=11, fontweight='bold'
        )

    ax.set_title("Scomposizione dei Tempi di Esecuzione per Task (Barre Impilate)", fontsize=14, fontweight='bold', pad=18)
    ax.set_ylabel("Durata Media Complessiva (Secondi)", fontsize=12, fontweight='bold')
    ax.set_xticks(x)
    ax.set_xticklabels(mappe, fontsize=12, fontweight='bold')
    ax.set_ylim(0, max(bottom) * 1.15)
    ax.grid(axis='y', linestyle='--', alpha=0.5)
    ax.set_axisbelow(True)

    # Legenda ordinata fuori dal grafico a destra
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(
        reversed(handles), reversed(labels), 
        bbox_to_anchor=(1.03, 1), loc='upper left', 
        fontsize=9, framealpha=0.95, 
        title="Task della Pipeline", title_fontsize=10
    )

    plt.tight_layout()
    saved = []
    prefix1 = "00_stacked_tasks_breakdown"
    if img_format in ["png", "both"]:
        p1 = os.path.join(output_plots_dir, f"{prefix1}.png")
        plt.savefig(p1, dpi=300, bbox_inches='tight')
        saved.append(p1)
    if img_format in ["pdf", "both"]:
        p2 = os.path.join(output_plots_dir, f"{prefix1}.pdf")
        plt.savefig(p2, dpi=300, bbox_inches='tight')
        saved.append(p2)
    plt.close(fig)

    # -------------------------------------------------------------
    # 2. Grafico a barre impilate: PERCENTUALE RELATIVA (100%)
    # -------------------------------------------------------------
    fig2, ax2 = plt.subplots(figsize=(11, 7.5))
    bottom_pct = np.zeros(len(mappe))

    for i, t in enumerate(available_tasks):
        vals = np.array(task_means[t])
        pct_vals = np.where(bottom > 0, (vals / bottom) * 100.0, 0.0)
        title = TASK_TITLES.get(t, t)
        ax2.bar(
            x, pct_vals, width, 
            bottom=bottom_pct, 
            label=title, 
            color=colors[i], 
            edgecolor='black', 
            linewidth=0.6,
            alpha=0.9
        )
        # Etichetta percentuale sui segmenti significativi (>= 7%)
        for j in range(len(mappe)):
            if pct_vals[j] >= 7.0:
                ax2.text(
                    x[j], bottom_pct[j] + pct_vals[j] / 2.0, 
                    f"{pct_vals[j]:.1f}%", 
                    ha='center', va='center', 
                    fontsize=9, fontweight='bold', 
                    color='white' if i in (0, 2, 8, 10, 11, 14) else 'black'
                )
        bottom_pct += pct_vals

    ax2.set_title("Incidenza Percentuale di Ciascun Task sul Totale (100% Normalized)", fontsize=14, fontweight='bold', pad=18)
    ax2.set_ylabel("Quota sul Totale Pipeline (%)", fontsize=12, fontweight='bold')
    ax2.set_xticks(x)
    ax2.set_xticklabels(mappe, fontsize=12, fontweight='bold')
    ax2.set_ylim(0, 102)
    ax2.grid(axis='y', linestyle='--', alpha=0.5)
    ax2.set_axisbelow(True)

    handles2, labels2 = ax2.get_legend_handles_labels()
    ax2.legend(
        reversed(handles2), reversed(labels2), 
        bbox_to_anchor=(1.03, 1), loc='upper left', 
        fontsize=9, framealpha=0.95, 
        title="Task della Pipeline", title_fontsize=10
    )

    plt.tight_layout()
    prefix2 = "00_stacked_tasks_percentage"
    if img_format in ["png", "both"]:
        p3 = os.path.join(output_plots_dir, f"{prefix2}.png")
        plt.savefig(p3, dpi=300, bbox_inches='tight')
        saved.append(p3)
    if img_format in ["pdf", "both"]:
        p4 = os.path.join(output_plots_dir, f"{prefix2}.pdf")
        plt.savefig(p4, dpi=300, bbox_inches='tight')
        saved.append(p4)
    plt.close(fig2)

    return saved


def main():
    args = parse_args()
    
    if args.csv:
        csv_file = args.csv
        base_dir = os.path.dirname(csv_file)
    else:
        csv_file = os.path.join(args.dir, "benchmark_stats.csv")
        if not os.path.exists(csv_file):
            csv_file = os.path.join(args.dir, "benchmark_api_stats_30runs.csv")
        base_dir = args.dir

    if not os.path.exists(csv_file):
        print(f"[ERROR] Impossibile trovare il file CSV in: {csv_file}")
        sys.exit(1)

    output_plots_dir = os.path.join(base_dir, "plots")
    os.makedirs(output_plots_dir, exist_ok=True)

    print("=" * 90)
    print("GENERAZIONE GRAFICI BENCHMARK (INDIVIDUALI + STACKED)")
    print(f"CSV Sorgente:       {csv_file}")
    print(f"Destinazione Plots: {output_plots_dir}")
    print("=" * 90)

    df = pd.read_csv(csv_file)

    # 1. Grafici a Barre Impilate (Stacked)
    print("\n>>> [1/2] Generazione Grafici a Barre Impilate (Stacked Breakdown & 100% Normalized)...")
    stacked_paths = plot_stacked_tasks(df, output_plots_dir, img_format=args.format)
    for sp in stacked_paths:
        print(f"  [OK] Creato grafico stacked: {os.path.basename(sp)}")

    # 2. Grafici Individuali per Task
    print("\n>>> [2/2] Generazione Grafici Individuali per Task...")
    available_tasks = [t for t in TASKS_TO_PLOT if t in df.columns]
    for total_col in ["Wall_Clock_Duration_s", "Durata_Totale_DAG (s)", "total_duration"]:
        if total_col in df.columns and total_col not in available_tasks:
            available_tasks.append(total_col)
            break

    for idx, task in enumerate(available_tasks, 1):
        paths = plot_single_task(task, df, output_plots_dir, idx, img_format=args.format)
        print(f"  [{idx:02d}/{len(available_tasks)}] {task} -> {os.path.basename(paths[0])}")

    print("\n" + "=" * 90)
    print(f"[SUCCESS] Generati con successo tutti i grafici ({len(stacked_paths)} stacked + {len(available_tasks)} per-task)!")
    print(f"Cartella plots: {output_plots_dir}")
    print("=" * 90)


if __name__ == "__main__":
    main()
