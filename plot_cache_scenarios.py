#!/usr/bin/env python3
"""
plot_cache_scenarios.py
Genera le illustrazioni ad alta risoluzione degli scenari di Spatial Caching
con mappa reale di Bologna (Esri WorldTopoMap via contextily) per la tesi.

Correzione distorsioni geometriche:
- Utilizzo della proiezione nativa Web Mercator (EPSG:3857) con aspect='equal' per
  garantire fedeltà cartografica assoluta (zero distorsione su strade, viali e testi).
- Assi graduati in gradi geografici WGS84 (Longitudine °E, Latitudine °N) per rigore scientifico.
- Design minimale e pulito: solo tipo di hit, quante richieste Overpass, Cache / No Cache.
- Legenda unificata in tutte le figure: solo 'Cache', 'No Cache', 'Richiesta' (zero Overpass1/2).
- Nel pannello 2x2: figure ingrandite al massimo, zero spazio vuoto tra le righe.
"""

import os
import math
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.patches as patches
import contextily as cx
import pyproj

# Palette colori accademica
COLOR_CACHE = '#1E8449'        # Verde scuro bordo cache
COLOR_CACHE_BG = '#2ECC71'     # Verde chiaro riempimento cache
COLOR_REQ = '#1B4F72'          # Blu scuro bordo richiesta
COLOR_REQ_BG = '#3498DB'       # Blu chiaro riempimento overlap
COLOR_MISS = '#C0392B'         # Rosso/Arancio scuro bordo no-cache
COLOR_MISS_BG = '#E67E22'      # Arancione riempimento no-cache

# Trasformatore di coordinate da WGS84 (EPSG:4326) a Web Mercator nativo (EPSG:3857)
t_to_3857 = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

# Limiti mappa ottimizzati per inquadrare perfettamente Bologna senza distorsioni
LON_MIN, LON_MAX = 11.290, 11.430
LAT_MIN, LAT_MAX = 44.468, 44.524

def to_xy(lon, lat):
    return t_to_3857.transform(lon, lat)

def to_rect_params(w, s, e, n):
    x0, y0 = to_xy(w, s)
    x1, y1 = to_xy(e, n)
    return x0, y0, x1 - x0, y1 - y0

def setup_ax(ax, title, title_color, provider, map_alpha=0.72, is_quad=False):
    x_min, y_min = to_xy(LON_MIN, LAT_MIN)
    x_max, y_max = to_xy(LON_MAX, LAT_MAX)
    ax.set_xlim(x_min, x_max)
    ax.set_ylim(y_min, y_max)
    
    # In EPSG:3857 l'aspect='equal' è conforme: angoli e proporzioni reali sono preservati esattamente
    ax.set_aspect('equal')
    
    # Basemap nativa senza warping: massima nitidezza ed esatta geometria
    cx.add_basemap(ax, source=provider, alpha=map_alpha, attribution=False)
    
    # Ticks graduati in gradi geografici reali
    lon_ticks = [11.30, 11.32, 11.34, 11.36, 11.38, 11.40, 11.42]
    lat_ticks = [44.47, 44.48, 44.49, 44.50, 44.51, 44.52]
    
    x_tick_pos = [to_xy(lon, 44.495)[0] for lon in lon_ticks]
    y_tick_pos = [to_xy(11.360, lat)[1] for lat in lat_ticks]
    
    ax.set_xticks(x_tick_pos)
    ax.set_xticklabels([f"{lon:.2f}" for lon in lon_ticks])
    ax.set_yticks(y_tick_pos)
    ax.set_yticklabels([f"{lat:.2f}" for lat in lat_ticks])
    
    title_size = 14.8 if is_quad else 13.0
    label_size = 11.2 if is_quad else 9.5
    
    ax.set_title(title, fontsize=title_size, fontweight='bold', pad=7, color=title_color)
#     ax.set_xlabel("Longitudine (°E)", fontsize=label_size, fontweight='bold', labelpad=4)
#     ax.set_ylabel("Latitudine (°N)", fontsize=label_size, fontweight='bold', labelpad=4)
    ax.tick_params(axis='both', which='major', labelsize=label_size - 1.0)
    ax.grid(True, linestyle=':', color='#7f8c8d', alpha=0.45)

# =============================================================================
# 1. FULL HIT (0 Richieste Overpass)
# =============================================================================
def draw_full_hit(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Full Hit — Richieste Overpass: 0", '#1E8449', provider, map_alpha, is_quad)
    badge_size = 12.8 if is_quad else 10.5
    
    cw, cs, ce, cn = 11.305, 44.472, 11.415, 44.518
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor=COLOR_CACHE_BG, alpha=0.25,
                                label='Cache')
    ax.add_patch(r_cache)
    
    # Label Cache posizionata in alto (offset in metri: ~650m)
    cx_mid, cy_top = to_xy((cw + ce)/2.0, cn)
    ax.text(cx_mid, cy_top - 650.0, "Cache", 
            color='#145A32', fontsize=badge_size, fontweight='bold', ha='center', va='top',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    rw, rs, re, rn = 11.332, 44.488, 11.368, 44.504
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.6, edgecolor=COLOR_REQ, facecolor=COLOR_REQ_BG, alpha=0.35, linestyle='--',
                              label='Richiesta')
    ax.add_patch(r_req)
    
    rq_mid_x, rq_mid_y = to_xy((rw + re)/2.0, (rs + rn)/2.0)
    ax.text(rq_mid_x, rq_mid_y, "Richiesta\n(in Cache)", 
            color='#0B5345', fontsize=badge_size - 0.5, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='#E8F8F5', edgecolor='#117A65', alpha=0.95, linewidth=1.2))
    
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(loc='upper left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# 2. PARTIAL HIT MONOLATERALE (1 Richiesta Overpass)
# =============================================================================
def draw_partial_single(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Partial Hit (Monolaterale) — Richieste Overpass: 1", '#B9770E', provider, map_alpha, is_quad)
    badge_size = 13.2 if is_quad else 10.5
    
    cw, cs, ce, cn = 11.298, 44.474, 11.365, 44.516
    rw, rs, re, rn = 11.298, 44.474, 11.422, 44.516
    
    # Cache
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor=COLOR_CACHE_BG, alpha=0.30,
                                label='Cache')
    ax.add_patch(r_cache)
    c_mid_x, c_mid_y = to_xy((cw + ce)/2.0, (cs + cn)/2.0)
    ax.text(c_mid_x, c_mid_y, "Cache", 
            color='#145A32', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    # No Cache (1 richiesta Overpass)
    mw, ms, me, mn = ce, rs, re, rn
    mx, my, mw_box, mh_box = to_rect_params(mw, ms, me, mn)
    r_missing = patches.Rectangle((mx, my), mw_box, mh_box,
                                  linewidth=2.4, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.45, hatch='///',
                                  label='No Cache')
    ax.add_patch(r_missing)
    m_mid_x, m_mid_y = to_xy((mw + me)/2.0, (ms + mn)/2.0)
    ax.text(m_mid_x, m_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95, linewidth=1.3))
    
    # Perimetro richiesta B_req
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.8, edgecolor=COLOR_REQ, facecolor='none', linestyle='--',
                              label='Richiesta')
    ax.add_patch(r_req)
    
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(loc='upper left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# 3. PARTIAL HIT ANGOLARE (1 Richiesta Overpass)
# =============================================================================
def draw_partial_corner(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Partial Hit (Angolare) — Richieste Overpass: 1", '#D35400', provider, map_alpha, is_quad)
    badge_size = 13.2 if is_quad else 10.5
    
    cw, cs, ce, cn = 11.298, 44.474, 11.365, 44.506
    rw, rs, re, rn = 11.298, 44.474, 11.422, 44.522
    
    # Cache
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor=COLOR_CACHE_BG, alpha=0.30,
                                label='Cache')
    ax.add_patch(r_cache)
    c_mid_x, c_mid_y = to_xy((cw + ce)/2.0, (cs + cn)/2.0)
    ax.text(c_mid_x, c_mid_y, "Cache", 
            color='#145A32', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    # No Cache (zona a L, 1 singola richiesta Overpass)
    l_vertices_geo = [(cw, cn), (ce, cn), (ce, cs), (re, cs), (re, rn), (cw, rn)]
    l_vertices_xy = [to_xy(lon, lat) for lon, lat in l_vertices_geo]
    poly_l = patches.Polygon(l_vertices_xy, closed=True,
                             linewidth=2.4, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.45, hatch='///',
                             label='No Cache')
    ax.add_patch(poly_l)
    m_mid_x, m_mid_y = to_xy((ce + re)/2.0, (cn + rn)/2.0)
    ax.text(m_mid_x, m_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95, linewidth=1.3))
    
    # Perimetro richiesta B_req
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.8, edgecolor=COLOR_REQ, facecolor='none', linestyle='--',
                              label='Richiesta')
    ax.add_patch(r_req)
    
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(loc='lower left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# 4. PARTIAL HIT BILATERALE (2 Richieste Overpass)
# =============================================================================
def draw_partial_multipolygon(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Partial Hit (Bilaterale) — Richieste Overpass: 2", '#8E44AD', provider, map_alpha, is_quad)
    badge_size = 13.2 if is_quad else 10.5
    
    cw, cs, ce, cn = 11.335, 44.474, 11.385, 44.516
    rw, rs, re, rn = 11.295, 44.474, 11.425, 44.516
    
    # Cache
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor=COLOR_CACHE_BG, alpha=0.30,
                                label='Cache')
    ax.add_patch(r_cache)
    c_mid_x, c_mid_y = to_xy((cw + ce)/2.0, (cs + cn)/2.0)
    ax.text(c_mid_x, c_mid_y, "Cache", 
            color='#145A32', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    # No Cache 1 (Ovest) - unica voce No Cache per la legenda
    wx, wy, ww, wh = to_rect_params(rw, rs, cw, rn)
    r_miss_west = patches.Rectangle((wx, wy), ww, wh,
                                    linewidth=2.4, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.45, hatch='///',
                                    label='No Cache')
    ax.add_patch(r_miss_west)
    w_mid_x, w_mid_y = to_xy((rw + cw)/2.0, (rs + rn)/2.0)
    ax.text(w_mid_x, w_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.26', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95, linewidth=1.3))
    
    # No Cache 2 (Est) - nessuna label per non duplicare la voce in legenda
    ex, ey, ew, eh = to_rect_params(ce, rs, re, rn)
    r_miss_east = patches.Rectangle((ex, ey), ew, eh,
                                    linewidth=2.4, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.45, hatch='\\\\\\')
    ax.add_patch(r_miss_east)
    e_mid_x, e_mid_y = to_xy((ce + re)/2.0, (rs + rn)/2.0)
    ax.text(e_mid_x, e_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.26', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95, linewidth=1.3))
    
    # Perimetro richiesta B_req
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.8, edgecolor=COLOR_REQ, facecolor='none', linestyle='--',
                              label='Richiesta')
    ax.add_patch(r_req)
    
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(loc='upper left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# 5. PARTIAL HIT INGRANDIMENTO (4 Richieste Overpass)
# =============================================================================
def draw_partial_expansion(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Partial Hit (Ingrandimento) — Richieste Overpass: 4", '#2E4053', provider, map_alpha, is_quad)
    badge_size = 11.8 if is_quad else 9.5
    
    rw, rs, re, rn = 11.295, 44.470, 11.425, 44.522
    cw, cs, ce, cn = 11.335, 44.486, 11.380, 44.506
    
    # Cache centrale
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor='#A9DFBF', alpha=0.92,
                                label='Cache')
    ax.add_patch(r_cache)
    c_mid_x, c_mid_y = to_xy((cw + ce)/2.0, (cs + cn)/2.0)
    ax.text(c_mid_x, c_mid_y, "Cache", 
            color='#145A32', fontsize=badge_size + 1.5, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    # Fascia Nord: Overpass 1 (unica con label='No Cache' per la legenda)
    nx, ny, nw, nh = to_rect_params(rw, cn, re, rn)
    r_op_nord = patches.Rectangle((nx, ny), nw, nh,
                                  linewidth=1.8, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.40, hatch='///',
                                  label='No Cache')
    ax.add_patch(r_op_nord)
    n_mid_x, n_mid_y = to_xy(11.382, (cn + rn)/2.0)
    ax.text(n_mid_x, n_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.24', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95))
    
    # Fascia Sud: Overpass 2
    sx, sy, sw, sh = to_rect_params(rw, rs, re, cs)
    r_op_sud = patches.Rectangle((sx, sy), sw, sh,
                                 linewidth=1.8, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.40, hatch='///')
    ax.add_patch(r_op_sud)
    s_mid_x, s_mid_y = to_xy((rw + re)/2.0, (rs + cs)/2.0)
    ax.text(s_mid_x, s_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.24', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95))
    
    # Fascia Ovest: Overpass 3
    ox, oy, ow, oh = to_rect_params(rw, cs, cw, cn)
    r_op_ovest = patches.Rectangle((ox, oy), ow, oh,
                                   linewidth=1.8, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.40, hatch='\\\\\\')
    ax.add_patch(r_op_ovest)
    o_mid_x, o_mid_y = to_xy((rw + cw)/2.0, (cs + cn)/2.0)
    ax.text(o_mid_x, o_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size - 0.5, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.24', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95))
    
    # Fascia Est: Overpass 4
    ex, ey, ew, eh = to_rect_params(ce, cs, re, cn)
    r_op_est = patches.Rectangle((ex, ey), ew, eh,
                                 linewidth=1.8, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.40, hatch='\\\\\\')
    ax.add_patch(r_op_est)
    e_mid_x, e_mid_y = to_xy((ce + re)/2.0, (cs + cn)/2.0)
    ax.text(e_mid_x, e_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size - 0.5, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.24', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95))
    
    # Perimetro richiesta B_req
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.8, edgecolor=COLOR_REQ, facecolor='none', linestyle='--',
                              label='Richiesta')
    ax.add_patch(r_req)
    
    # Ordinamento esplicito degli elementi in legenda: Cache, No Cache, Richiesta
    handles = [r_cache, r_op_nord, r_req]
    labels = ['Cache', 'No Cache', 'Richiesta']
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(handles=handles, labels=labels, loc='upper left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# 6. FULL MISS (1 Richiesta Overpass)
# =============================================================================
def draw_full_miss(ax, provider, map_alpha=0.72, is_quad=False):
    setup_ax(ax, "Full Miss — Richieste Overpass: 1", '#78281F', provider, map_alpha, is_quad)
    badge_size = 13.2 if is_quad else 10.5
    
    cw, cs, ce, cn = 11.295, 44.495, 11.345, 44.522
    rx, ry, rw_box, rh_box = to_rect_params(cw, cs, ce, cn)
    r_cache = patches.Rectangle((rx, ry), rw_box, rh_box,
                                linewidth=2.4, edgecolor=COLOR_CACHE, facecolor=COLOR_CACHE_BG, alpha=0.25,
                                label='Cache')
    ax.add_patch(r_cache)
    c_mid_x, c_mid_y = to_xy((cw + ce)/2.0, (cs + cn)/2.0)
    ax.text(c_mid_x, c_mid_y, "Cache", 
            color='#145A32', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='white', edgecolor=COLOR_CACHE, alpha=0.95, linewidth=1.3))
    
    rw, rs, re, rn = 11.375, 44.470, 11.428, 44.496
    rqx, rqy, rqw, rqh = to_rect_params(rw, rs, re, rn)
    r_req = patches.Rectangle((rqx, rqy), rqw, rqh,
                              linewidth=2.4, edgecolor=COLOR_MISS, facecolor=COLOR_MISS_BG, alpha=0.45, hatch='///',
                              label='No Cache')
    ax.add_patch(r_req)
    r_mid_x, r_mid_y = to_xy((rw + re)/2.0, (rs + rn)/2.0)
    ax.text(r_mid_x, r_mid_y, "No Cache", 
            color='#78281F', fontsize=badge_size, fontweight='bold', ha='center', va='center',
            bbox=dict(boxstyle='round,pad=0.28', facecolor='#FDEDEC', edgecolor=COLOR_MISS, alpha=0.95, linewidth=1.3))
    
    leg_size = 11.2 if is_quad else 9.5
    ax.legend(loc='upper left', fontsize=leg_size, framealpha=0.95)

# =============================================================================
# GENERATORI IMMAGINI
# =============================================================================
def generate_single_figure(draw_fn, out_base_path, provider, map_alpha=0.72):
    fig, ax = plt.subplots(figsize=(9.2, 5.8))
    draw_fn(ax, provider, map_alpha, is_quad=False)
    plt.tight_layout()
    png_path = out_base_path + ".png"
    pdf_path = out_base_path + ".pdf"
    plt.savefig(png_path, dpi=300, bbox_inches='tight')
    plt.savefig(pdf_path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f"[OK] Generata figura singola: {png_path} e {pdf_path}")

def generate_partial_hits_quad_figure(out_base_path, provider, map_alpha=0.72):
    # Dimensione calibrata (18.0 x 10.4 in, h_pad=0.2) in proiezione nativa:
    # Ciascun subplot occupa oltre 8.0 x 4.5 pollici con zero distorsione e spazio inter-riga minimo
    fig, axes = plt.subplots(2, 2, figsize=(18.0, 10.4))
    plt.subplots_adjust(wspace=0.2, hspace=0.4)
    draw_partial_single(axes[0, 0], provider, map_alpha, is_quad=True)
    draw_partial_corner(axes[0, 1], provider, map_alpha, is_quad=True)
    draw_partial_multipolygon(axes[1, 0], provider, map_alpha, is_quad=True)
    draw_partial_expansion(axes[1, 1], provider, map_alpha, is_quad=True)
    plt.tight_layout(pad=0.8, h_pad=0.2, w_pad=0.8)
    png_path = out_base_path + ".png"
    pdf_path = out_base_path + ".pdf"
    plt.savefig(png_path, dpi=300, bbox_inches='tight')
    plt.savefig(pdf_path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f"[OK] Generato pannello 2x2 Partial Hits: {png_path} e {pdf_path}")

def generate_scenarios_figure(out_base_path, provider, map_alpha=0.72):
    fig, axes = plt.subplots(1, 3, figsize=(25.0, 5.8))
    draw_full_hit(axes[0], provider, map_alpha, is_quad=False)
    draw_partial_single(axes[1], provider, map_alpha, is_quad=False)
    draw_full_miss(axes[2], provider, map_alpha, is_quad=False)
    plt.tight_layout(pad=1.2)
    png_path = out_base_path + ".png"
    pdf_path = out_base_path + ".pdf"
    plt.savefig(png_path, dpi=300, bbox_inches='tight')
    plt.savefig(pdf_path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f"[OK] Generato pannello 1x3 Scenari: {png_path} e {pdf_path}")

def main():
    provider = cx.providers.Esri.WorldTopoMap
    out_dir = "/home/fdelduca/tesi/figure"
    os.makedirs(out_dir, exist_ok=True)
    
    print("=== AVVIO GENERAZIONE ILLUSTRAZIONI CACHE (UNDISTORTED NATIVE EPSG:3857) ===")
    generate_single_figure(draw_full_hit, os.path.join(out_dir, "caching_case_full_hit"), provider)
    generate_single_figure(draw_partial_single, os.path.join(out_dir, "caching_case_partial_single"), provider)
    generate_single_figure(draw_partial_corner, os.path.join(out_dir, "caching_case_partial_corner"), provider)
    generate_single_figure(draw_partial_multipolygon, os.path.join(out_dir, "caching_case_partial_multi"), provider)
    generate_single_figure(draw_partial_expansion, os.path.join(out_dir, "caching_case_partial_expansion"), provider)
    generate_single_figure(draw_full_miss, os.path.join(out_dir, "caching_case_full_miss"), provider)
    generate_partial_hits_quad_figure(os.path.join(out_dir, "caching_partial_hits_quad"), provider)
    generate_scenarios_figure(os.path.join(out_dir, "caching_scenarios"), provider)
    print("=== GENERAZIONE COMPLETATA CON SUCCESSO! ===")

if __name__ == '__main__':
    main()
