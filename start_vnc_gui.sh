#!/usr/bin/env bash
# =============================================================================
# SimOps Robust VNC & SUMO‑GUI Auto‑Healing Launcher
# Garantisce che vncserver (:1/5901), websockify (6080) e sumo‑gui siano
# sempre attivi, stabili e raggiungibili da noVNC in modo permanente.
# =============================================================================

SUMOCFG_PATH="${1:-}"
LOG_FILE="/tmp/start_vnc_gui.log"

echo "[$(date +'%Y-%m-%d %H:%M:%S')] ==========================================" >> "${LOG_FILE}"
echo "[$(date +'%Y-%m-%d %H:%M:%S')] Avvio start_vnc_gui.sh (sumocfg='${SUMOCFG_PATH}')" >> "${LOG_FILE}"

# ---- 1. Controllo / Ripristino VNC Server (:1 su 5901) ---------------------
is_vnc_alive() {
    if pgrep -f "Xtigervnc.*:1" >/dev/null 2>&1 && (ss -tulpn 2>/dev/null | grep -q ":5901"); then
        return 0
    fi
    return 1
}

if is_vnc_alive; then
    echo "[$(date +'%H:%M:%S')] [VNC] Server VNC :1 già attivo e in ascolto su 5901." >> "${LOG_FILE}"
else
    echo "[$(date +'%H:%M:%S')] [VNC] Server VNC non attivo. Pulizia e avvio..." >> "${LOG_FILE}"
    vncserver -kill :1 >> "${LOG_FILE}" 2>&1 || true
    pkill -9 -f "Xtigervnc.*:1" >> "${LOG_FILE}" 2>&1 || true
    rm -f /tmp/.X1-lock /tmp/.X11-unix/X1 >> "${LOG_FILE}" 2>&1 || true
    sleep 1

    vncserver :1 -geometry 1920x1080 -depth 24 -localhost yes -SecurityTypes None -AlwaysShared=1 -DisconnectClients=0 >> "${LOG_FILE}" 2>&1

    for i in {1..10}; do
        if ss -tulpn 2>/dev/null | grep -q ":5901"; then
            echo "[$(date +'%H:%M:%S')] [VNC] Server VNC avviato con successo su :1." >> "${LOG_FILE}"
            break
        fi
        sleep 0.5
    done
fi

# ---- 2. Controllo / Ripristino Websockify (6080 -> 5901) -------------------
is_websockify_alive() {
    if pgrep -f "websockify.*6080" >/dev/null 2>&1 && (ss -tulpn 2>/dev/null | grep -q ":6080"); then
        return 0
    fi
    return 1
}

if is_websockify_alive; then
    echo "[$(date +'%H:%M:%S')] [Websockify] Servizio attivo su porta 6080." >> "${LOG_FILE}"
else
    echo "[$(date +'%H:%M:%S')] [Websockify] Non attivo o non in ascolto. Pulizia e avvio..." >> "${LOG_FILE}"
    pkill -9 -f "websockify.*6080" >> "${LOG_FILE}" 2>&1 || true
    sleep 1

    nohup /usr/bin/python3 /usr/bin/websockify \
        --web=/usr/share/novnc/ \
        --heartbeat=15 \
        6080 localhost:5901 \
        >> /tmp/websockify.log 2>&1 &

    for i in {1..10}; do
        if ss -tulpn 2>/dev/null | grep -q ":6080"; then
            echo "[$(date +'%H:%M:%S')] [Websockify] Avviato con successo sulla porta 6080." >> "${LOG_FILE}"
            break
        fi
        sleep 0.5
    done
fi

# ---- 3. Auto-Discovery dell'ultimo scenario se non passato -------------------
if [[ -z "${SUMOCFG_PATH}" || ! -f "${SUMOCFG_PATH}" ]]; then
    LATEST_CFG="$(ls -td /home/fdelduca/tesi/sumo-workflow/simulation_folder/*/osm.sumocfg 2>/dev/null | head -n 1)"
    if [[ -n "${LATEST_CFG}" && -f "${LATEST_CFG}" ]]; then
        SUMOCFG_PATH="${LATEST_CFG}"
        echo "[$(date +'%H:%M:%S')] [SUMO-GUI] Trovato automaticamente l'ultimo scenario: ${SUMOCFG_PATH}" >> "${LOG_FILE}"
    fi
fi

# ---- 4. Gestione SUMO‑GUI ---------------------------------------------------
pkill -9 -x sumo-gui >> "${LOG_FILE}" 2>&1 || true
sleep 0.5

if [[ -n "${SUMOCFG_PATH}" && -f "${SUMOCFG_PATH}" ]]; then
    HOST_DIR="$(dirname "${SUMOCFG_PATH}")"
    echo "[$(date +'%H:%M:%S')] [SUMO-GUI] Lancio sumo-gui per: ${SUMOCFG_PATH}..." >> "${LOG_FILE}"
    export DISPLAY=:1
    export SUMO_HOME=/usr/share/sumo
    cd "${HOST_DIR}" || exit 1

    nohup sumo-gui -c "${SUMOCFG_PATH}" --delay 100 --summary /dev/null --emission-output /dev/null --vehroute-output /dev/null >> /tmp/sumo_gui.log 2>&1 &
    sleep 1
    echo "[$(date +'%H:%M:%S')] [SUMO-GUI] sumo-gui avviato in background con PID $!." >> "${LOG_FILE}"
else
    echo "[$(date +'%H:%M:%S')] [SUMO-GUI] Nessun percorso .sumocfg fornito o file non trovato. Ambiente VNC pronto." >> "${LOG_FILE}"
fi

echo "[$(date +'%Y-%m-%d %H:%M:%S')] start_vnc_gui.sh terminato con successo." >> "${LOG_FILE}"
exit 0
