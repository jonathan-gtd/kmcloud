#!/usr/bin/env python3
"""kmcloud : serveur local qui remplace le cloud dvr163 (kp2p) pour la puce Wi-Fi AIC8800M40B
des caméras JUAN/EseeCloud sur batterie (KM01). Bibliothèque standard seulement.

Ce que la puce fait d'elle-même, une fois appairée (PT SetPairInfo 01 01) et identifiée (SetP2PParam) :
  1. POST http://ngw-*.dvr163.com/address/deviceV3?sn=JA…  → JSON {ipv4, tcpport, …}
  2. WebSocket ws://<ipv4>:<tcpport>/index.html?key=…&version=2&timeout=180, trames binaires
     « ARQ » : en-tête AB BC CD DE + 7 × u32 LE (type, drapeau, compteur, sid, 0, 0, longueur).
  3. Maintien toutes les 60 s (0x132 → 0x133) ; elle le garde pendant que le SoC dort.
  4. Réveil : le serveur envoie 0x12d puis 0x00e ; la puce acquitte (0x00f) et rallume le SoC
     (cause Rmt). Elle signale ensuite son état (0x259 : 1 réveillée, 3 en veille).

Le DNS de la caméra doit renvoyer *.dvr163.com vers ce serveur (réécriture AdGuard limitée au
client). Commande de réveil : HTTP POST http://<contrôle>/reveil/<id> (id = chiffres de l'eseeid),
GET /etat pour la liste des puces connectées.

Avec MQTT : bouton Réveiller et état de la liaison dans Home Assistant, et réveil de la caméra
endormie quand HA lui laisse une commande (<appareil>/<objet>/set, retenue, lue à son réveil).
La vidéo et la page web de réglage ne passent pas par ici : la caméra pousse elle-même son flux vers
go2rtc (Frigate) et sert sa page (tunnel SSH inversé vers le proxy web).
"""
import argparse
import asyncio
import base64
import hashlib
import json
import logging
import os
import re
import struct
import time

MAGIC = b"\xab\xbc\xcd\xde"
FLAG = 0x01000000
# réponses fixes du cloud d'origine (capture du 11/12/2026), reprises telles quelles
CLE_0x001 = b"dsafdasxdasfdtq43fsafdsafdsafdsadafdafdafdaf3232ffdsafdasfad\0\0\0\0"
REP_0x003 = bytes.fromhex("785634125f4cc3000000000000000000")
REP_0x005 = bytes.fromhex("604cc300")

log = logging.getLogger("kmcloud")
puces = {}          # id → Puce connectée
mqtt = None         # client MQTT (Home Assistant), facultatif
appareils = {}      # id de la puce → identifiant d'appareil HA (--appareil 1000123456789=km01)


class Mqtt:
    """Client MQTT 3.1.1 minimal : découverte HA, états retenus, commande « Réveiller »."""

    def __init__(self, cfg):
        self.cfg, self.w, self.annonces = cfg, None, set()

    @staticmethod
    def _chaine(t):
        b = t.encode()
        return struct.pack(">H", len(b)) + b

    @staticmethod
    def _longueur(n):
        out = b""
        while True:
            o, n = n % 128, n // 128
            out += bytes([o | (0x80 if n else 0)])
            if not n:
                return out

    def _paquet(self, entete, corps):
        return bytes([entete]) + self._longueur(len(corps)) + corps

    def publier(self, sujet, charge, retenu=True):
        if self.w:
            self.w.write(self._paquet(0x31 if retenu else 0x30, self._chaine(sujet) + charge.encode()))

    def annoncer(self, ident):
        """Entités HA de la puce, sur l'appareil de la caméra (même identifiant que son firmware)."""
        if ident in self.annonces or not self.w:
            return
        self.annonces.add(ident)
        nom = appareils.get(ident, ident)
        dev = {"identifiers": [nom], "name": f"Caméra {nom}"}
        base = f"kmcloud/{ident}"
        cfgs = {
            f"homeassistant/button/{nom}_reveil/config": {
                "name": "Réveiller", "unique_id": f"{nom}_reveil", "command_topic": f"{base}/reveil",
                "icon": "mdi:alarm-light-outline", "device": dev},
            f"homeassistant/binary_sensor/{nom}_liaison/config": {
                "name": "Liaison de veille", "unique_id": f"{nom}_liaison", "state_topic": f"{base}/liaison",
                "device_class": "connectivity", "entity_category": "diagnostic", "device": dev},
            f"homeassistant/sensor/{nom}_etat/config": {
                "name": "État", "unique_id": f"{nom}_etat", "state_topic": f"{base}/etat",
                "icon": "mdi:sleep", "device": dev},
        }
        for sujet, c in cfgs.items():
            self.publier(sujet, json.dumps(c, ensure_ascii=False, separators=(",", ":")))
        self.publier(f"homeassistant/sensor/{nom}_dernier_clip/config", "")   # entité de la version 1

    async def tourner(self):
        while True:
            try:
                r, self.w = await asyncio.open_connection(self.cfg.mqtt_hote, self.cfg.mqtt_port)
                corps = (self._chaine("MQTT") + bytes([4, 0xC2]) + struct.pack(">H", 60) + self._chaine(self.cfg.mqtt_id)
                         + self._chaine(self.cfg.mqtt_utilisateur) + self._chaine(os.environ.get("KMCLOUD_MQTT_MDP", "")))
                self.w.write(self._paquet(0x10, corps))
                await self.w.drain()
                ack = await asyncio.wait_for(r.readexactly(4), 10)
                if ack[3] != 0:
                    raise ConnectionError(f"CONNACK {ack[3]}")
                filtres = ["kmcloud/+/reveil"] + [f"{nom}/+/set" for nom in appareils.values()]
                self.w.write(self._paquet(0x82, struct.pack(">H", 1)
                                          + b"".join(self._chaine(f) + b"\0" for f in filtres)))
                self.annonces.clear()
                for ident, p in puces.items():
                    self.annoncer(ident)
                    self.publier(f"kmcloud/{ident}/liaison", "ON")
                    self.publier(f"kmcloud/{ident}/etat", {1: "réveillée", 3: "en veille"}.get(p.etat, "inconnu"))
                log.info("mqtt : connecté à %s", self.cfg.mqtt_hote)
                await asyncio.gather(self._lire(r), self._pinguer())
            except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError) as e:
                log.info("mqtt : %s, nouvelle tentative dans 15 s", e)
            if self.w:
                self.w.close()
            self.w = None
            await asyncio.sleep(15)

    async def _pinguer(self):
        while self.w:
            await asyncio.sleep(30)
            self.w.write(b"\xc0\x00")
            await self.w.drain()

    async def _lire(self, r):
        while True:
            t = (await r.readexactly(1))[0]
            n, mult = 0, 1
            while True:
                o = (await r.readexactly(1))[0]
                n += (o & 0x7F) * mult
                mult *= 128
                if not o & 0x80:
                    break
            corps = await r.readexactly(n)
            if t >> 4 == 3:                                     # PUBLISH (QoS 0)
                lg = struct.unpack(">H", corps[:2])[0]
                sujet = corps[2:2 + lg].decode(errors="replace")
                charge = corps[2 + lg + ((t >> 1) & 3 and 2):]
                if sujet.endswith("/set") and not sujet.startswith("kmcloud/"):
                    # commande de HA pour la caméra (lumière…) : la réveiller si elle dort, elle lira
                    # la commande retenue à son réveil ; une commande effacée (vide) ne réveille pas
                    nom = sujet.split("/")[0]
                    ident = next((i for i, n in appareils.items() if n == nom), "")
                    p = puces.get(ident)
                    if charge and p and p.etat == 3:
                        log.info("mqtt : %s → réveil de %s pour sa commande", sujet, ident)
                        p.reveil(self.cfg.ip, self.cfg.port_ws)
                        await p.w.drain()
                    continue
                ident = sujet.split("/")[1] if sujet.count("/") == 2 else ""
                p = puces.get(ident)
                if sujet.endswith("/reveil") and p:
                    p.reveil(self.cfg.ip, self.cfg.port_ws)
                    await p.w.drain()
                elif sujet.endswith("/reveil"):
                    log.info("mqtt : réveil de %s impossible, puce non connectée", ident)


def signaler(ident, sujet, valeur):
    if mqtt and ident:
        mqtt.annoncer(ident)
        mqtt.publier(f"kmcloud/{ident}/{sujet}", valeur)


def arq(ftype, payload=b"", ctr=0, sid=0):
    return MAGIC + struct.pack("<7I", ftype, FLAG, ctr, sid, 0, 0, len(payload)) + payload


def ws_trame(data):
    n = len(data)
    if n < 126:
        h = bytes([0x82, n])
    elif n < 65536:
        h = bytes([0x82, 126]) + struct.pack(">H", n)
    else:
        h = bytes([0x82, 127]) + struct.pack(">Q", n)
    return h + data


async def ws_lire(r):
    b0, b1 = await r.readexactly(2)
    n = b1 & 0x7F
    if n == 126:
        n = struct.unpack(">H", await r.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack(">Q", await r.readexactly(8))[0]
    masque = await r.readexactly(4) if b1 & 0x80 else None
    data = await r.readexactly(n)
    if masque:
        data = bytes(c ^ masque[i % 4] for i, c in enumerate(data))
    return b0 & 0x0F, data


class Puce:
    def __init__(self, w, pair):
        self.w, self.pair, self.id, self.etat, self.vu = w, pair, None, None, time.time()

    def envoyer(self, ftype, payload=b"", ctr=0, sid=0):
        self.w.write(ws_trame(arq(ftype, payload, ctr, sid)))

    def reveil(self, relais_ip, relais_port):
        sid = int.from_bytes(os.urandom(4), "little") & 0x7FFFFFFF
        uid = self.id.encode()[:31].ljust(32, b"\0")
        corps = struct.pack("<I", sid) + uid + struct.pack("<I", 1) + bytes(map(int, relais_ip.split(".")))[::-1]
        corps = corps.ljust(60, b"\0") + struct.pack("<I", relais_port)   # u32 au décalage 60
        self.envoyer(0x12D)
        self.envoyer(0x00E, corps, ctr=int(time.time()), sid=sid)
        log.info("%s : réveil envoyé (sid %#x)", self.id, sid)


async def ws_session(r, w, pair):
    p = Puce(w, pair)
    try:
        while True:
            op, data = await ws_lire(r)
            if op == 8:
                break
            if op == 9:
                w.write(bytes([0x8A, len(data)]) + data)
                continue
            while len(data) >= 32 and data[:4] == MAGIC:
                ft, _fl, ctr, sid, _f4, _f5, n = struct.unpack_from("<7I", data, 4)
                corps, data = data[32:32 + n], data[32 + n:]
                p.vu = time.time()
                if ft == 0x000:
                    p.envoyer(0x001, CLE_0x001, ctr, sid)
                elif ft == 0x002:
                    p.envoyer(0x003, REP_0x003, ctr, sid)
                elif ft == 0x258:
                    p.id = corps[32:64].split(b"\0")[0].decode(errors="replace")
                    ancien = puces.get(p.id)
                    if ancien and ancien is not p:
                        ancien.w.close()
                    puces[p.id] = p
                    p.envoyer(0x005, REP_0x005, ctr, sid)
                    signaler(p.id, "liaison", "ON")
                    log.info("%s : connectée depuis %s:%s", p.id, *pair)
                elif ft == 0x132:
                    p.envoyer(0x133, corps[:4] + struct.pack("<I", int(time.time()) & 0xFFFFFFFF))
                    log.debug("%s : maintien %d", p.id, struct.unpack_from("<I", corps)[0])
                elif ft == 0x259:
                    p.etat = struct.unpack_from("<I", corps)[0]
                    signaler(p.id, "etat", {1: "réveillée", 3: "en veille"}.get(p.etat, str(p.etat)))
                    log.info("%s : état %s", p.id, {1: "réveillée", 3: "en veille"}.get(p.etat, p.etat))
                elif ft == 0x00F:
                    log.info("%s : réveil acquitté", p.id)
                else:
                    log.info("%s : trame inconnue %#x (%d octets) %s", p.id, ft, n, corps[:32].hex())
            await w.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        if p.id and puces.get(p.id) is p:
            del puces[p.id]
            log.info("%s : déconnectée", p.id)
            signaler(p.id, "liaison", "OFF")
            signaler(p.id, "etat", "hors ligne")
        w.close()


async def http_lire(r):
    tete = await r.readuntil(b"\r\n\r\n")
    lignes = tete.decode(errors="replace").split("\r\n")
    methode, chemin, _ = (lignes[0].split(" ") + ["", ""])[:3]
    h = {k.strip().lower(): v.strip() for k, _, v in (l.partition(":") for l in lignes[1:] if l)}
    corps = await r.readexactly(int(h.get("content-length", 0) or 0))
    return methode, chemin, h, corps


def http_rep(w, code, corps, ctype="application/json"):
    w.write(f"HTTP/1.1 {code}\r\nContent-Type: {ctype}\r\nContent-Length: {len(corps)}\r\n"
            f"Connection: close\r\n\r\n".encode() + corps)


async def sur_ws(r, w):
    pair = w.get_extra_info("peername")[:2]
    try:
        methode, chemin, h, _ = await http_lire(r)
        cle = h.get("sec-websocket-key", "")
        acc = base64.b64encode(hashlib.sha1((cle + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        w.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                b"Sec-WebSocket-Accept: " + acc + b"\r\nSec-WebSocket-Version: 13\r\n\r\n")
        await w.drain()
        await ws_session(r, w, pair)
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
        w.close()


async def sur_http(r, w, cfg):
    """Annuaire (ngw-*.dvr163.com) et contrôle local, sur le même port."""
    try:
        methode, chemin, h, corps = await http_lire(r)
        if chemin.startswith("/address/device"):
            sn = re.search(r"sn=([A-Za-z0-9]+)", chemin + "&" + corps.decode(errors="replace"))
            m = re.search(r"(\d{13})$", sn.group(1)) if sn else None   # JAB1E1 + 1000123456789
            ident = m.group(1) if m else ""
            rep = {"ipv4": cfg.ip, "ipv6": "", "udpport": str(cfg.port_ws), "tcpport": str(cfg.port_ws),
                   "sslport": cfg.port_ws + 1, "pconv": int(ident[:-2] or 0) if ident.isdigit() else 0,
                   "id": ident, "tconv": int.from_bytes(os.urandom(3), "big"),
                   "stun": {"ipv4": cfg.ip, "ipv6": "::1", "port": "3478"}, "random": "0", "forcetcp": 1}
            log.info("annuaire : %s → %s:%d", sn.group(1) if sn else "?", cfg.ip, cfg.port_ws)
            http_rep(w, "200 OK", json.dumps(rep, separators=(",", ":")).encode(), "text/html; charset=UTF-8")
        elif not w.get_extra_info("peername")[0].startswith(tuple(cfg.controle.split(","))):
            http_rep(w, "403 Forbidden", b"")               # contrôle réservé aux conteneurs (HA…)
        elif methode == "POST" and chemin.startswith("/reveil/"):
            p = puces.get(chemin.split("/")[2])
            if not p:
                http_rep(w, "404 Not Found", b'{"erreur":"puce non connectee"}')
            else:
                p.reveil(cfg.ip, cfg.port_ws)
                await p.w.drain()
                http_rep(w, "200 OK", b'{"reveil":"envoye"}')
        elif chemin.startswith("/etat"):
            etat = {k: {"etat": v.etat, "vu": int(v.vu), "depuis": "%s:%s" % v.pair} for k, v in puces.items()}
            http_rep(w, "200 OK", json.dumps(etat).encode())
        else:
            log.info("http : %s %s (non traité)", methode, chemin)
            http_rep(w, "404 Not Found", b"")
        await w.drain()
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
        pass
    finally:
        w.close()


async def main():
    a = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    a.add_argument("--ip", required=True, help="adresse de ce serveur, donnée à la puce")
    a.add_argument("--port-http", type=int, default=80)
    a.add_argument("--port-ws", type=int, default=19000)
    a.add_argument("--controle", default="127.", help="préfixes d'adresse autorisés pour /reveil et /etat, séparés par des virgules")
    a.add_argument("--mqtt-hote", default="", help="courtier MQTT pour Home Assistant (vide : sans MQTT)")
    a.add_argument("--mqtt-port", type=int, default=1883)
    a.add_argument("--mqtt-id", default="kmcloud", help="identifiant du client MQTT")
    a.add_argument("--mqtt-utilisateur", default="kmcloud", help="mot de passe : variable KMCLOUD_MQTT_MDP")
    a.add_argument("--appareil", action="append", default=[], help="id_puce=appareil_HA, ex. 1000123456789=km01")
    a.add_argument("-v", action="store_true")
    cfg = a.parse_args()
    logging.basicConfig(level=logging.DEBUG if cfg.v else logging.INFO, format="%(asctime)s %(message)s")
    global mqtt
    appareils.update(dict(a.split("=", 1) for a in cfg.appareil))
    if cfg.mqtt_hote:
        mqtt = Mqtt(cfg)
        asyncio.get_running_loop().create_task(mqtt.tourner())
    s1 = await asyncio.start_server(lambda r, w: sur_http(r, w, cfg), "0.0.0.0", cfg.port_http)
    s2 = await asyncio.start_server(sur_ws, "0.0.0.0", cfg.port_ws)
    log.info("annuaire et contrôle sur :%d, maintien sur :%d", cfg.port_http, cfg.port_ws)
    await asyncio.gather(s1.serve_forever(), s2.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
