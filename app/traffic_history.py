"""Storico del traffico di ogni in-out, minuto per minuto, per i report (15, 30 e 60 minuti).

Conta gli stessi pacchetti del traffico in tempo reale (traffic.py), ma con un client MQTT dedicato:
non dipende dall'archivio (ingest.py), che si ferma quando il database non risponde e poi recupera la coda
tutta insieme. I conteggi stanno in local.sqlite3 e sopravvivono ai riavvii del pannello.
"""
import os
import ssl
import threading
import time
import uuid
from dataclasses import dataclass

import paho.mqtt.client as mqtt

from . import broker, config, local, pki, traffic, tunnel_codec

PERIODS = (15, 30, 60)
KINDS = {"pesate": "Pesate", "web": "Pagine, API e stato macchina", "ws": "Websocket", "ssh": "SSH e file"}
FLUSH_SECONDS = 5
KEEP_MINUTES = 24 * 60


def classify(topic: str, payload: bytes) -> tuple[str, str, int] | None:
    """(dispositivo, tipo, direzione), con gli stessi tipi di traffic.py. None per i comandi, che non si contano."""
    device_id, _, rest = topic.partition("/")
    if rest == config.CONTROL_SUFFIX:
        return None
    if rest not in (config.TUNNEL_REQ_SUFFIX, config.TUNNEL_RES_SUFFIX):
        return device_id, "pesate", traffic.UP
    try:
        header = tunnel_codec.decode_header(payload)
    except ValueError:
        return None
    return device_id, traffic.tunnel_kind(header), traffic.DOWN if rest == config.TUNNEL_REQ_SUFFIX else traffic.UP


class History:
    def __init__(self):
        self.connected = False
        self.client: mqtt.Client | None = None
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        # (minuto, dispositivo, tipo) -> [byte inviati, byte ricevuti dall'in-out]
        self._counts: dict[tuple[int, str, str], list[int]] = {}
        self._stop = threading.Event()

    def start(self) -> None:
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"__traffic-{os.getpid()}-{uuid.uuid4().hex[:6]}",
            clean_session=True,
        )
        client.tls_set(
            ca_certs=str(pki.CA_CRT),
            certfile=str(pki.MONITOR_CRT),
            keyfile=str(pki.MONITOR_KEY),
            cert_reqs=ssl.CERT_REQUIRED,
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=10)
        client.connect_async("localhost", config.BROKER_INTERNAL_PORT, keepalive=30)
        client.loop_start()
        self.client = client
        threading.Thread(target=self._run, name="traffic", daemon=True).start()

    def stop(self) -> None:
        self._stop.set()
        if self.client:
            self.client.disconnect()
            self.client.loop_stop()
        self._try_flush()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        self.connected = not reason_code.is_failure
        if self.connected:
            client.subscribe("#", qos=0)

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.connected = False

    def _on_message(self, client, userdata, msg: mqtt.MQTTMessage):
        if msg.retain:
            return  # copia conservata dal broker, inviata alla nostra iscrizione: non è traffico
        found = classify(msg.topic, msg.payload)
        if found is None:
            return
        device_id, kind, direction = found
        if direction == traffic.DOWN and broker.presence_ref and not broker.presence_ref.is_online(device_id):
            return  # in-out scollegato: il broker non gli consegna nulla
        # Le pesate arrivano dall'in-out con QoS 1 (qui la copia è a QoS 0)
        self.add(device_id, kind, direction,
                 traffic.packet_size(msg.topic, len(msg.payload), 1 if kind == "pesate" else 0))

    def add(self, device_id: str, kind: str, direction: int, size: int) -> None:
        key = (int(time.time() // 60), device_id, kind)
        with self._lock:
            self._counts.setdefault(key, [0, 0])[direction] += size

    # ------------------------------------------------------------------
    def flush(self) -> None:
        with self._flush_lock:
            with self._lock:
                counts, self._counts = self._counts, {}
            minute = int(time.time() // 60)
            if self.connected:
                # Riga senza dispositivo: in questo minuto la misura era attiva
                counts.setdefault((minute, "", ""), [0, 0])
            try:
                local.traffic_add([(*k, *v) for k, v in counts.items()], minute - KEEP_MINUTES)
            except Exception:
                with self._lock:
                    for k, (up, down) in counts.items():
                        c = self._counts.setdefault(k, [0, 0])
                        c[0] += up
                        c[1] += down
                raise

    def _try_flush(self) -> None:
        try:
            self.flush()
        except Exception as e:
            print(f"[traffic-history] {e}", flush=True)

    def _run(self) -> None:
        while not self._stop.wait(FLUSH_SECONDS):
            self._try_flush()


# ----------------------------------------------------------------------
# Riepiloghi
# ----------------------------------------------------------------------
@dataclass
class Report:
    period: int                             # minuti richiesti
    start: int                              # primo minuto (epoch / 60)
    minutes: list[tuple[int, int] | None]   # (inviati, ricevuti); None = misura non attiva
    kinds: dict[str, tuple[int, int]]
    devices: dict[str, tuple[int, int]]

    @property
    def measured(self) -> int:
        return sum(1 for m in self.minutes if m is not None)

    @property
    def up(self) -> int:
        return sum(m[0] for m in self.minutes if m)

    @property
    def down(self) -> int:
        return sum(m[1] for m in self.minutes if m)

    def avg(self, n: int) -> float:
        """Media in bit al secondo sui minuti misurati."""
        return n * 8 / (self.measured * 60) if self.measured else 0

    @property
    def peak_up(self) -> float:
        return max((m[0] for m in self.minutes if m), default=0) * 8 / 60

    @property
    def peak_down(self) -> float:
        return max((m[1] for m in self.minutes if m), default=0) * 8 / 60


def report(period: int, device_id: str | None = None, now: float | None = None) -> Report:
    """Ultimi `period` minuti conclusi, di un in-out o (senza `device_id`) di tutti."""
    end = int((time.time() if now is None else now) // 60)
    start = end - period
    minutes: list[tuple[int, int] | None] = [None] * period
    kinds = {k: (0, 0) for k in KINDS}
    devices: dict[str, tuple[int, int]] = {}
    for minute, dev, kind, up, down in local.traffic_rows(start, end):
        i = minute - start
        minutes[i] = minutes[i] or (0, 0)
        if not dev or (device_id is not None and dev != device_id):
            continue
        minutes[i] = (minutes[i][0] + up, minutes[i][1] + down)
        k = kinds.get(kind, (0, 0))
        kinds[kind] = (k[0] + up, k[1] + down)
        d = devices.get(dev, (0, 0))
        devices[dev] = (d[0] + up, d[1] + down)
    return Report(period, start, minutes, kinds, devices)


def reports(device_id: str | None = None) -> list[Report]:
    now = time.time()
    return [report(p, device_id, now) for p in PERIODS]


def fmt_rate(bps: float) -> str:
    if bps >= 1_000_000:
        return f"{bps / 1_000_000:.2f} Mbit/s".replace(".", ",")
    if 0 < bps < 50:
        return "< 0,1 kbit/s"
    return f"{bps / 1000:.1f} kbit/s".replace(".", ",")
