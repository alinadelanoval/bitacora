"""Arranque del clúster y lectura de su estado, sin modificar el prototipo.

El observatorio arranca el nodo Ray (con los recursos n1..n3, como el gateway)
y lanza el gateway como proceso aparte unido a ese nodo. Así se puede matar y
relanzar el gateway sin que caiga Ray. El estado se lee con los métodos de
lectura que ya tienen los actores (status, describe_topic, describe, metrics)
y con los archivos de la carpeta de datos; el PID de cada actor se obtiene con
__ray_call__, que ejecuta una función en el proceso del actor sin añadirle
métodos.
"""

import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

# Un proceso que se une a un nodo Ray necesita su token (~/.ray/auth_token),
# como en test_three_nodes.py. Ray lee este modo al importarse: va antes.
os.environ.setdefault("RAY_AUTH_MODE", "token")

import ray  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from prototype.actors.controller import CONTROLLER_NAME, EVENTS_FILE  # noqa: E402
from prototype.actors.group_coordinator import SHARDS, coordinator_name, events_file_name  # noqa: E402
from prototype.actors.partition_replica import replica_actor_name  # noqa: E402
from prototype.config import NAMESPACE  # noqa: E402

NODE_RESOURCES = {"node:n1": 1, "node:n2": 1, "node:n3": 1}
POLL_TIMEOUT = 0.4   # s: una consulta más lenta se muestra como «sin respuesta»


def _getpid(actor_self):
    return os.getpid()


def _topics(controller_self):
    """Se ejecuta dentro del Controller: sus temas, solo lectura."""
    return [controller_self.describe_topic(name) for name in controller_self.list_topics()]


def _stat(pid) -> list[str] | None:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except OSError:
        return None


def start_ticks(pid: int) -> int:
    """Momento de arranque de un proceso (campo 22 de /proc/<pid>/stat)."""
    fields = _stat(pid)
    return int(fields[19]) if fields else 0


def kill_orphan_agents(since_ticks: int) -> int:
    """Ray deja agentes huérfanos (DashboardAgent, RuntimeEnvAgent) al apagarse;
    algunos nacen incluso cuando el proceso ya ha salido. Se cierran solo los
    que cumplen las dos condiciones: su padre no es un raylet (cuelgan de init)
    y nacieron durante esta sesión del observatorio. El Ray de nadie más se toca."""
    killed = 0
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            name = (proc / "cmdline").read_bytes().split(b"\0")[0].decode(errors="replace")
        except OSError:
            continue
        if name not in ("ray::DashboardAgent", "ray::RuntimeEnvAgent"):
            continue
        fields = _stat(proc.name)
        if not fields or int(fields[19]) < since_ticks:
            continue
        try:
            parent = Path(f"/proc/{fields[1]}/cmdline").read_bytes()
        except OSError:
            parent = b""
        if b"raylet" in parent:
            continue
        try:
            os.kill(int(proc.name), signal.SIGKILL)
            killed += 1
        except OSError:
            pass
    return killed


def process_state(pid: int | None) -> str:
    """viva | pausada | muerta | desconocida, leyendo /proc (solo Linux)."""
    if not pid:
        return "desconocida"
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return "muerta"
    state = stat.rsplit(")", 1)[1].split()[0]
    return {"T": "pausada", "t": "pausada", "Z": "muerta", "X": "muerta"}.get(state, "viva")


class Cluster:
    """El nodo Ray, el gateway y la lectura periódica del estado."""

    def __init__(self, base_dir: Path, replication_timeout_ms: int | None = None):
        # Cada prueba usa su propia carpeta (run-1, run-2…): un reset no borra la anterior.
        self.base_dir = base_dir
        self.run = 1
        self.data_dir = base_dir / "run-1"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.env = {**os.environ, "BITACORA_DATA_DIR": str(self.data_dir), "PYTHONPATH": str(ROOT)}
        if replication_timeout_ms:
            self.env["BITACORA_REPLICATION_TIMEOUT_MS"] = str(replication_timeout_ms)
        self.gateway: subprocess.Popen | None = None
        self.endpoint: str | None = None
        self.pids: dict[str, int] = {}          # clave del actor → último PID conocido
        self.pending: dict[str, ray.ObjectRef] = {}
        self.topics: list = []                  # última respuesta del Controller
        self.lock = threading.Lock()

    # --- Arranque -------------------------------------------------------------------

    def start(self) -> None:
        ray.init(num_cpus=2, resources=NODE_RESOURCES, namespace=NAMESPACE,
                 include_dashboard=False, log_to_driver=False)
        self.env["RAY_ADDRESS"] = ray.get_runtime_context().gcs_address
        self.start_gateway()

    def start_gateway(self) -> None:
        self.gateway = subprocess.Popen(
            [sys.executable, "-u", "-m", "prototype.gateway", "--listen", "127.0.0.1:0",
             "--ray-address", self.env["RAY_ADDRESS"]],
            cwd=ROOT, env=self.env, stdout=subprocess.PIPE,
            stderr=open(self.data_dir / "gateway.log", "a"), text=True)
        deadline = time.monotonic() + 120
        for line in self.gateway.stdout:
            if line.startswith("listening "):
                self.endpoint = line.split()[1]
                return
            if time.monotonic() > deadline:
                break
        raise RuntimeError("el gateway no arrancó; mira gateway.log en la carpeta de datos")

    def _stop_gateway(self) -> None:
        if self.gateway and self.gateway.poll() is None:
            self.gateway.send_signal(signal.SIGCONT)
            self.gateway.terminate()
            try:
                self.gateway.wait(timeout=30)
            except subprocess.TimeoutExpired:
                self.gateway.kill()
                self.gateway.wait()

    def _resume_all(self) -> None:
        for pid in self.pids.values():      # un actor pausado no se apagaría nunca
            try:
                os.kill(pid, signal.SIGCONT)
            except OSError:
                pass

    def stop(self) -> None:
        self._stop_gateway()
        self._resume_all()
        ray.shutdown()
        # Un limpiador independiente, porque algunos agentes nacen cuando este
        # proceso ya ha salido: espera y cierra los huérfanos de esta sesión.
        subprocess.Popen([sys.executable, "-m", "observatorio", "--limpiar-huerfanos",
                          str(start_ticks(os.getpid()))], cwd=ROOT, start_new_session=True,
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def reset(self) -> str:
        """Empieza de cero sin reiniciar Ray: para el gateway, elimina todos los
        actores con nombre (sin que Ray los reinicie) y arranca un gateway nuevo
        sobre una carpeta de datos nueva, que creará su Controller y sus
        coordinadores desde cero."""
        with self.lock:
            self._resume_all()
            self._stop_gateway()
            names = ray.util.list_named_actors()
            for name in names:
                try:
                    ray.kill(ray.get_actor(name, namespace=NAMESPACE), no_restart=True)
                except ValueError:
                    pass
            deadline = time.monotonic() + 30
            while ray.util.list_named_actors() and time.monotonic() < deadline:
                time.sleep(0.2)
            left = ray.util.list_named_actors()
            self.pids.clear()
            self.pending.clear()
            self.topics = []
            self.run += 1
            self.data_dir = self.base_dir / f"run-{self.run}"
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self.env["BITACORA_DATA_DIR"] = str(self.data_dir)
            self.start_gateway()
        note = f"; quedaron {len(left)} actores sin eliminar" if left else ""
        return f"reset: {len(names)} actores eliminados{note}; datos nuevos en {self.data_dir}"

    # --- Actores --------------------------------------------------------------------

    @staticmethod
    def _actor(name: str):
        try:
            return ray.get_actor(name, namespace=NAMESPACE)
        except ValueError:
            return None

    def actor_for(self, key: str):
        """Clave → actor: 'controller', 'coordinator/<shard>', 'replica/<tema>/<p>/<nodo>'."""
        kind, *rest = key.split("/")
        if kind == "controller":
            return self._actor(CONTROLLER_NAME)
        if kind == "coordinator":
            return self._actor(coordinator_name(int(rest[0])))
        if kind == "replica":
            topic, partition, node = rest
            return self._actor(replica_actor_name(topic, int(partition), node))
        return None

    def signal(self, key: str, sig: int) -> str:
        """Envía una señal al proceso de un actor o del gateway."""
        if key == "gateway":
            if not self.gateway or self.gateway.poll() is not None:
                return "el gateway no está en marcha"
            os.kill(self.gateway.pid, sig)
            return f"gateway (pid {self.gateway.pid})"
        pid = self.pids.get(key)
        if not pid:
            return f"no conozco el PID de {key} todavía"
        os.kill(pid, sig)
        return f"{key} (pid {pid})"

    def node_keys(self, node: str) -> list[str]:
        """Procesos de un nodo lógico: sus réplicas, el Controller (vive en n1) y el
        coordinador del fragmento que le corresponde (fragmento k en n(k+1))."""
        keys = [f"replica/{info.name}/{p}/{node}"
                for info in self.topics for p, nodes in info.assignment.items() if node in nodes]
        if node == "n1":
            keys.append("controller")
        keys.append(f"coordinator/{int(node[1:]) - 1}")
        return [k for k in keys if self.pids.get(k)]

    def signal_node(self, node: str, sig: int) -> str:
        """La misma señal a todos los procesos del nodo, seguidas: como perder la máquina."""
        keys = self.node_keys(node)
        for key in keys:
            try:
                os.kill(self.pids[key], sig)
            except OSError:
                pass
        return f"nodo {node}: {len(keys)} procesos ({', '.join(k.replace('replica/', '') for k in keys)})"

    # --- Lectura del estado -----------------------------------------------------------

    def _ask(self, key: str, handle, call):
        """Lanza una consulta si no hay otra pendiente para ese actor (un actor
        pausado acumularía consultas en su cola) y si su proceso no está pausado."""
        if handle is None or process_state(self.pids.get(key)) == "pausada":
            return None
        if key not in self.pending:
            self.pending[key] = call(handle)
        return self.pending[key]

    def _collect(self, refs: dict[str, ray.ObjectRef]) -> dict:
        live = [r for r in refs.values() if r is not None]
        ready = set()
        if live:
            done, _ = ray.wait(live, num_returns=len(live), timeout=POLL_TIMEOUT)
            ready = set(done)
        out = {}
        for key, ref in refs.items():
            if ref is None or ref not in ready:
                continue
            self.pending.pop(key, None)
            try:
                out[key] = ray.get(ref)
            except Exception as error:          # actor muerto o reiniciándose
                out[key] = error
        return out

    def snapshot(self) -> dict:
        with self.lock:
            return self._snapshot()

    def _snapshot(self) -> dict:
        controller = self._actor(CONTROLLER_NAME)
        got = self._collect({"controller": self._ask("controller", controller,
                                                     lambda h: h.__ray_call__.remote(_topics))})
        if isinstance(got.get("controller"), list):
            self.topics = got["controller"]
        topics = self.topics                    # sin respuesta: la última conocida

        # Una consulta por actor: estado (réplicas) o métricas (coordinadores), y su PID.
        refs, pid_refs = {}, {}
        for info in topics:
            for p, nodes in info.assignment.items():
                for node in nodes:
                    key = f"replica/{info.name}/{p}/{node}"
                    handle = self._actor(replica_actor_name(info.name, p, node))
                    refs[key] = self._ask(key, handle, lambda h: h.status.remote())
                    pid_refs["pid:" + key] = self._ask("pid:" + key, handle,
                                                       lambda h: h.__ray_call__.remote(_getpid))
        for shard in range(SHARDS):
            key = f"coordinator/{shard}"
            handle = self._actor(coordinator_name(shard))
            refs[key] = self._ask(key, handle, lambda h: h.metrics.remote())
            pid_refs["pid:" + key] = self._ask("pid:" + key, handle, lambda h: h.__ray_call__.remote(_getpid))
        pid_refs["pid:controller"] = self._ask("pid:controller", controller,
                                               lambda h: h.__ray_call__.remote(_getpid))
        results = self._collect({**refs, **pid_refs})
        for key, value in results.items():
            if key.startswith("pid:") and isinstance(value, int):
                self.pids[key[4:]] = value

        def proc(key):
            pid = self.pids.get(key)
            return {"pid": pid, "state": process_state(pid)}

        view_topics = []
        for info in topics:
            parts = []
            for p in sorted(info.assignment):
                replicas = []
                for node in info.assignment[p]:
                    key = f"replica/{info.name}/{p}/{node}"
                    status = results.get(key)
                    ok = isinstance(status, dict)
                    replicas.append({"key": key, "node": node, **proc(key),
                                     "answered": ok,
                                     "role": status["role"] if ok else None,
                                     "leo": status["leo"] if ok else None,
                                     "hw": status["hw"] if ok else None})
                parts.append({"partition": p, "leader": info.leaders.get(p),
                              "isr": list(info.isr.get(p, [])), "replicas": replicas})
            view_topics.append({"name": info.name, "partitions": parts})

        coordinators = []
        groups = {}
        for shard in range(SHARDS):
            key = f"coordinator/{shard}"
            metrics = results.get(key)
            coordinators.append({"key": key, "shard": shard, **proc(key),
                                 "answered": isinstance(metrics, dict),
                                 "metrics": metrics if isinstance(metrics, dict) else None})
        for path in sorted(self.data_dir.glob("group-*.json")):
            try:
                state = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            groups[path.stem[len("group-"):]] = state

        gw = self.gateway
        gateway_pid = gw.pid if gw and gw.poll() is None else None
        return {
            "ts": time.time(),
            "endpoint": self.endpoint,
            "gateway": {"key": "gateway", "pid": gateway_pid, "state": process_state(gateway_pid)},
            "controller": {"key": "controller", **proc("controller")},
            "coordinators": coordinators,
            "topics": view_topics,
            "groups_on_disk": groups,
        }

    # --- Eventos escritos por el prototipo -----------------------------------------------

    def event_files(self) -> list[Path]:
        return [self.data_dir / EVENTS_FILE] + [self.data_dir / events_file_name(s) for s in range(SHARDS)]
