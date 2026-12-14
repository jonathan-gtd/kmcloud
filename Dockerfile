# =============================================================================
#  kmcloud — cloud local des caméras JUAN/EseeCloud sur batterie (KM01)
#
#  Remplace le cloud dvr163 pour la puce Wi-Fi de la caméra : annuaire HTTP,
#  WebSocket de maintien pendant la veille, réveil à distance (bouton HA par MQTT),
#  page web de réglage (synchronisée avec HA par MQTT).
#  Bibliothèque standard Python seulement : la vidéo va directement de la caméra à go2rtc.
#  Le serveur de maintien a sa propre adresse sur le réseau local (seconde adresse
#  du NUC) : la puce garde pour elle tout le trafic venant de cette adresse.
#
#  Base épinglée : une montée de version ne doit jamais surprendre.
# =============================================================================
FROM python:3.15.2-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# tzdata : sans lui, TZ=Europe/Paris retombe sur UTC (journaux décalés).
RUN apt-get update \
 && apt-get install -y --no-install-recommends tzdata \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY kmcloud.py /app/
COPY web/ /app/web/

# Port 80 sans root : net.ipv4.ip_unprivileged_port_start=0 (sysctl du conteneur, compose).
USER 1000:1000
EXPOSE 80 8081 19000
HEALTHCHECK --interval=60s --timeout=5s --start-period=10s \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1/etat', timeout=4)"]
ENTRYPOINT ["python", "/app/kmcloud.py"]
