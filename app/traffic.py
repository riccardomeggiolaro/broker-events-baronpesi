"""Traffico in tempo reale di ogni in-out, misurato sul broker.

Si contano i pacchetti MQTT che l'in-out scambia con il broker mentre passano da qui: pesate
(`ingest.py`) e accesso remoto, cioè pagine e API, websocket, SSH e file (`tunnel.py`). Agli in-out
non si chiede nulla, quindi la misura non aggiunge traffico sulla loro rete.

Sono esclusi TLS, TCP/IP, keepalive, conferme, comandi e registrazione: sulla linea passa qualcosa
in più. Un messaggio si conta quando è arrivato per intero: uno grande compare tutto in un secondo
anche se la linea ha impiegato di più a trasmetterlo.

I contatori stanno in memoria (pannello e proxy remoto sono lo stesso processo) e ripartono da
zero al riavvio.
"""
import threading
import time
from datetime import datetime, timezone

KINDS = ("pesate", "web", "ws", "ssh")
UP, DOWN = 0, 1          # dall'in-out al broker, dal broker all'in-out

SERIES_SECONDS = 120     # storia al secondo, per il grafico
RATE_SECONDS = 5         # la velocità "adesso" è la media degli ultimi secondi completi
HOUR_MINUTES = 60

_TUNNEL_KINDS = {
    "http": "web", "info": "web",
    "ws_open": "ws", "ws_msg": "ws", "ws_close": "ws",
    "w": "ws", "=": "ws", "w_again": "ws",   # peso in forma breve
    "ssh_open": "ssh", "ssh_data": "ssh", "ssh_close": "ssh",
}


def tunnel_kind(header: dict) -> str:
    return _TUNNEL_KINDS.get(str(header.get("t")), "web")


def packet_size(topic: str, payload_len: int, qos: int = 0) -> int:
    """Byte del pacchetto MQTT PUBLISH, intestazione compresa: conta per i messaggi websocket piccoli."""
    rest = 2 + len(topic.encode()) + (2 if qos else 0) + payload_len
    length_bytes = 1 if rest < 128 else 2 if rest < 16384 else 3 if rest < 2097152 else 4
    return 1 + length_bytes + rest


def _empty() -> list[list[int]]:
    """Per ogni tipo: byte inviati, byte ricevuti, messaggi inviati, messaggi ricevuti."""
    return [[0, 0, 0, 0] for _ in KINDS]


def _sum(slots) -> list[list[int]]:
    out = _empty()
    for slot in slots:
        for total, values in zip(out, slot):
            for i, v in enumerate(values):
                total[i] += v
    return out


class _Device:
    def __init__(self):
        self.seconds: dict[int, list[list[int]]] = {}
        self.minutes: dict[int, list[list[int]]] = {}
        self.total = _empty()


class Traffic:
    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._devices: dict[str, _Device] = {}
        self.since = datetime.now(timezone.utc).isoformat(timespec="seconds")

    def add(self, device_id: str, kind: str, direction: int, size: int) -> None:
        """Chiamabile da qualsiasi thread."""
        now = int(self._clock())
        k = KINDS.index(kind)
        with self._lock:
            d = self._devices.setdefault(device_id, _Device())
            for slots, key, keep in ((d.seconds, now, SERIES_SECONDS), (d.minutes, now // 60, HOUR_MINUTES)):
                if key not in slots:
                    for old in [x for x in slots if x < key - keep]:
                        del slots[old]
                    slots[key] = _empty()
                slots[key][k][direction] += size
                slots[key][k][2 + direction] += 1
            d.total[k][direction] += size
            d.total[k][2 + direction] += 1

    def snapshot(self, device_id: str) -> dict:
        """Stato per la pagina del dispositivo. Il secondo in corso è incompleto e resta fuori dalle velocità."""
        now = int(self._clock())
        with self._lock:
            d = self._devices.get(device_id) or _Device()
            recent = _sum(s for t, s in d.seconds.items() if now - RATE_SECONDS <= t < now)
            hour = _sum(s for t, s in d.minutes.items() if t > now // 60 - HOUR_MINUTES)
            series = []
            for t in range(now - SERIES_SECONDS, now):
                slot = d.seconds.get(t)
                series.append([sum(v[UP] for v in slot), sum(v[DOWN] for v in slot)] if slot else [0, 0])
            total = [list(v) for v in d.total]
        return {
            "since": self.since,
            "rate": {k: [round(x / RATE_SECONDS, 1) for x in v] for k, v in zip(KINDS, recent)},
            "hour": dict(zip(KINDS, hour)),
            "total": dict(zip(KINDS, total)),
            "series": series,
        }


meter = Traffic()
