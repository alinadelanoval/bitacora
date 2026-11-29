"""Servidor web del observatorio: una página, un flujo SSE con el estado y una
API pequeña de acciones. Solo biblioteca estándar."""

import json
import signal
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc

from observatorio.clients import Consumer, Producer
from prototype.gateway.server import pb, pb_grpc

HERE = Path(__file__).resolve().parent
SIGNALS = {"kill": signal.SIGKILL, "pause": signal.SIGSTOP, "resume": signal.SIGCONT}


class Observatory:
    def __init__(self, cluster):
        self.cluster = cluster
        self.events = deque(maxlen=300)
        self.producers: dict[str, Producer] = {}
        self.consumers: dict[str, Consumer] = {}
        self.state: dict = {}
        self._prev: dict = {}
        self._file_pos: dict[Path, int] = {}
        self._lock = threading.Lock()

    # --- Línea de tiempo --------------------------------------------------------------

    def emit(self, source: str, text: str) -> None:
        with self._lock:
            self.events.append({"t": time.time(), "source": source, "text": text})

    def _tail_event_files(self) -> None:
        """Eventos que escribe el propio prototipo: cambios de líder e ISR (Controller)
        y transiciones de grupo (coordinadores)."""
        for path in self.cluster.event_files():
            if not path.exists():
                continue
            pos = self._file_pos.get(path, 0)
            with open(path) as f:
                f.seek(pos)
                for line in f:
                    try:
                        e = json.loads(line)
                    except ValueError:
                        continue
                    fields = {k: v for k, v in e.items() if k not in ("ts", "event")}
                    self.emit("prototipo", f"{e.get('event')} {json.dumps(fields, ensure_ascii=False)}")
                self._file_pos[path] = f.tell()

    def _diff(self, new: dict) -> None:
        """Cambios observados entre dos lecturas: procesos, papeles e ISR."""
        def procs(s):
            out = {"gateway": s["gateway"]["state"], "controller": s["controller"]["state"]}
            for c in s["coordinators"]:
                out[c["key"]] = c["state"]
            for t in s["topics"]:
                for p in t["partitions"]:
                    for r in p["replicas"]:
                        out[r["key"]] = r["state"]
                        out[r["key"] + " papel"] = r["role"] or "sin respuesta"
                    out[f"{t['name']}/{p['partition']} ISR"] = ",".join(p["isr"])
            return out
        old, cur = procs(self._prev), procs(new)
        for key, value in cur.items():
            if key in old and old[key] != value:
                self.emit("observado", f"{key}: {old[key]} → {value}")

    def poll_forever(self) -> None:
        while True:
            try:
                new = self.cluster.snapshot()
                if self._prev:
                    self._diff(new)
                self._prev = new
                self._tail_event_files()
                with self._lock:
                    new["producers"] = [p.view() for p in self.producers.values()]
                    new["consumers"] = [c.view() for c in self.consumers.values()]
                    new["events"] = list(self.events)[-120:]
                    self.state = new
            except Exception as error:          # el observatorio no debe caerse por una lectura
                self.emit("observatorio", f"error al leer el estado: {error!r}")
            time.sleep(0.5)

    # --- Acciones ---------------------------------------------------------------------

    def act(self, action: str, a: dict) -> str:
        if action == "create_topic":
            stub = pb_grpc.AdminStub(grpc.insecure_channel(self.cluster.endpoint))
            resp = stub.CreateTopic(pb.CreateTopicRequest(
                request_id=f"web-{a['topic']}", topic=a["topic"], partitions=int(a["partitions"]),
                replication_factor=int(a["replication_factor"])), timeout=30)
            return f"CreateTopic {a['topic']}: {pb.ErrorCode.Name(resp.error)}"
        if action == "start_producer":
            name = f"p{len(self.producers) + 1}"
            p = Producer(name, self.cluster, self.emit, a["topic"], int(a["partition"]), a["acks"],
                         float(a["rate"]))
            self.producers[name] = p
            p.start()
            return f"productor {name} en {a['topic']}/{a['partition']} con acks={a['acks']}"
        if action == "start_consumer":
            name = f"c{len(self.consumers) + 1}"
            c = Consumer(name, self.cluster, self.emit, a["group"], a["topic"])
            self.consumers[name] = c
            c.start()
            return f"consumidor {name} entra en el grupo {a['group']}"
        if action == "client":
            client = self.producers.get(a["name"]) or self.consumers.get(a["name"])
            if client is None:
                return f"no existe {a['name']}"
            client.mode = {"pause": "pausado", "resume": "en marcha", "stop": "parado",
                           "crash": "caído"}[a["op"]]
            return f"{a['name']}: {client.mode}"
        if action == "signal_node":
            return f"{a['op']} → {self.cluster.signal_node(a['node'], SIGNALS[a['op']])}"
        if action == "signal":
            return f"{a['op']} → {self.cluster.signal(a['key'], SIGNALS[a['op']])}"
        if action == "reset":
            clients = [*self.producers.values(), *self.consumers.values()]
            for c in clients:                   # se cortan sin avisar: todo va a desaparecer
                c.mode = "caído"
            for c in clients:
                c.join(timeout=10)
            msg = self.cluster.reset()
            with self._lock:
                self.producers.clear()
                self.consumers.clear()
                self.events.clear()
                self._prev = {}
                self._file_pos = {}
            return msg
        if action == "restart_gateway":
            if self.cluster.gateway and self.cluster.gateway.poll() is None:
                return "el gateway sigue vivo: mátalo antes de relanzarlo"
            self.cluster.start_gateway()
            return f"gateway relanzado en {self.cluster.endpoint}"
        return f"acción desconocida: {action}"


def make_handler(obs: Observatory):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):          # sin ruido en la terminal
            pass

        def _send(self, code, body: bytes, ctype):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/":
                return self._send(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")
            if self.path == "/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                try:
                    while True:
                        data = json.dumps(obs.state, ensure_ascii=False)
                        self.wfile.write(f"data: {data}\n\n".encode())
                        self.wfile.flush()
                        time.sleep(0.5)
                except (BrokenPipeError, ConnectionResetError):
                    return
            self._send(404, b"no existe", "text/plain")

        def do_POST(self):
            if not self.path.startswith("/api/"):
                return self._send(404, b"no existe", "text/plain")
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            try:
                msg = obs.act(self.path[len("/api/"):], body)
            except Exception as error:
                msg = f"error: {error!r}"
            obs.emit("tú", msg)
            self._send(200, json.dumps({"message": msg}, ensure_ascii=False).encode(), "application/json")

    return Handler


def serve(obs: Observatory, port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(obs))
    server.daemon_threads = True
    threading.Thread(target=obs.poll_forever, daemon=True).start()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
