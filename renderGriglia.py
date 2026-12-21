import xml.etree.ElementTree as ET
import matplotlib.pyplot as plt
from matplotlib.patches import Polygon
import os

# Percorsi dei file (modificali se necessario)
net_file = "sumo-workflow/simulation_folder/2026-09-06-16-05-43/osm.net.xml"
taz_file = "sumo-workflow/simulation_folder/2026-09-06-16-05-43/grid_district.taz.xml"
output_image = "sumo-workflow/cache/griglia.png"

print("Inizio rendering della mappa e della griglia su sfondo bianco...")
fig, ax = plt.subplots(figsize=(16, 16))

# Sfondo bianco puro
ax.set_facecolor('#ffffff')

# -------------------------------------------------------------
# 1. DISEGNA LA RETE STRADALE (Sottofondo)
# -------------------------------------------------------------
if os.path.exists(net_file):
    print("Lettura della rete stradale...")
    context = ET.iterparse(net_file, events=('end',))
    for event, elem in context:
        if elem.tag == 'lane':
            shape_str = elem.get('shape')
            lane_id = elem.get('id', '')
            if shape_str and not lane_id.startswith(':'):
                try:
                    coords = [tuple(map(float, p.split(','))) for p in shape_str.strip().split()]
                    x, y = zip(*coords)
                    # Strade grigio scuro sottili e nitide sul bianco
                    ax.plot(x, y, color='#343a40', linewidth=0.6, zorder=1)
                except ValueError:
                    pass
        elem.clear()
else:
    print(f"Attenzione: File della rete {net_file} non trovato. Salto questo passaggio.")

# -------------------------------------------------------------
# 2. DISEGNA LA GRIGLIA TAZ (Tutte azzurro polvere uniforme)
# -------------------------------------------------------------
if os.path.exists(taz_file):
    print("Lettura della griglia TAZ...")
    tree = ET.parse(taz_file)
    root = tree.getroot()

    # Colore azzurro polvere sobrio [R, G, B] da 0.0 a 1.0
    colore_unico_rgb = [0.35, 0.55, 0.75] 
    
    # Riempimento leggero (opacità 18%) per non coprire i dettagli stradali
    face_color = colore_unico_rgb + [0.18]  
    # Bordo azzurrato coordinato, visibile sul bianco ma discreto
    edge_color = '#9bc1e4'  

    for taz in root.findall('taz'):
        shape_str = taz.get('shape')
        
        if shape_str:
            try:
                points = [tuple(map(float, p.split(','))) for p in shape_str.strip().split()]
                
                # Disegna il quadrato uniforme
                poly = Polygon(points, closed=True, facecolor=face_color, edgecolor=edge_color, linewidth=0.6, zorder=2)
                ax.add_patch(poly)
            except Exception as e:
                pass
else:
    print(f"Errore: File TAZ {taz_file} non trovato.")

# -------------------------------------------------------------
# 3. OTTIMIZZAZIONE E SALVATAGGIO
# -------------------------------------------------------------
ax.autoscale_view()
ax.set_aspect('equal', adjustable='box')

# Rimuoviamo gli assi per mantenere il layout pulito da cartografia
ax.axis('off')

plt.title("Mappa Stradale e Zone di Traffico (TAZ)", color='#212529', fontsize=16, pad=20, weight='bold')
print(f"Salvataggio dell'immagine in corso...")

# Salvataggio forzando lo sfondo bianco anche nel file finale esportato
plt.savefig(output_image, dpi=200, bbox_inches='tight', facecolor='#ffffff')
plt.close()

print(f"Fatto! Immagine minimalista su sfondo bianco generata in: {output_image}")
