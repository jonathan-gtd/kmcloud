# kmcloud

Cloud local pour les caméras JUAN/EseeCloud sur batterie (testé sur la KM01 : SoC Anyka AK3918,
puce Wi-Fi AIC8800M40B). Il remplace les serveurs dvr163 pour la puce Wi-Fi, qui garde une
connexion pendant que le reste de la caméra dort, et rallume la caméra sur demande.

- **Annuaire** (HTTP, port 80) : `POST /address/deviceV3` → adresse du serveur de maintien.
- **Maintien** (WebSocket, port 19000) : trames ARQ `AB BC CD DE` + 7 × u32 ; ouverture, identification,
  maintien toutes les 60 s, réveil (`0x12d` puis `0x00e`), état de la caméra (`0x259`).
- **Home Assistant** (MQTT, découverte) : bouton « Réveiller », liaison de veille, état ; une commande
  de HA pour une caméra endormie (`<appareil>/+/set`) la réveille.
- **Contrôle** : `POST /reveil/<id>`, `GET /etat`, réservés au préfixe `--controle`.

La vidéo ne passe pas par kmcloud : la caméra pousse elle-même son flux RTSP vers go2rtc (Frigate).
Sa page web de réglage et son SSH de secours passent par un tunnel inversé standard (dropbear) vers un
serveur SSH, pas par ici.

La puce garde pour elle tout le trafic qui vient de l'adresse de son serveur de maintien : kmcloud doit
avoir une adresse à lui (seconde adresse de l'hôte, par exemple), et le DNS de la caméra doit renvoyer
`*.dvr163.com` vers cette adresse.
Firmware de la caméra : [km01-firmware](https://github.com/jonathan-gtd/km01-firmware) (kmpower : séquence
d'appairage de la puce, `cloud.conf`).

Lancement : `python kmcloud.py --ip=<adresse dédiée> --mqtt-hote=<courtier> --appareil=<id de la puce>=km01`
(mot de passe MQTT dans `KMCLOUD_MQTT_MDP`), ou l'image Docker (`Dockerfile`).

Licence : GPL-2.0-or-later.
