#!/usr/bin/env python3
"""Ejecuta contracttest/ contra cinco procesos bitacorad (`make contract-native`).

Compila bitacorad, arranca cinco nodos en puertos libres de 127.0.0.1, cada uno
con su carpeta de datos temporal y sin autenticación (perfil básico), y espera
a que los cinco se registren en el controlador. Después ejecuta la suite de Go
con BITACORA_ENDPOINTS apuntando al primero: la suite envía Produce, Fetch y
ListOffsets al líder de cada partición con las direcciones que anuncia
GetMetadata. Al terminar detiene los cinco nodos. El código de salida es el de
`go test`; las operaciones que bitacorad aún no implementa fallan con
Unimplemented (docs/contract.md, «Estado de conformidad»).
"""

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NODES = ("n1", "n2", "n3", "n4", "n5")
READY_TIMEOUT = 30  # s: elegir controlador y registrar los cinco nodos


def free_ports(n: int) -> list[int]:
    """Reserva n puertos libres. Se liberan antes de arrancar los nodos, así que
    otro programa podría ocuparlos entre medias; en una máquina de pruebas es
    improbable."""
    sockets = []
    for _ in range(n):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        sockets.append(s)
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def available(log_path: Path, node_id: str) -> bool:
    """Indica si el nodo anotó que está registrado y disponible."""
    try:
        lines = log_path.read_bytes().splitlines()
    except FileNotFoundError:
        return False
    for line in lines:
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if record.get("msg") == "nodo disponible" and record.get("node") == node_id:
            return True
    return False


def main() -> int:
    go = os.environ.get("GO", "go")
    with tempfile.TemporaryDirectory(prefix="bitacora-contract-native-") as tmp:
        work = Path(tmp)
        binary = work / "bitacorad"
        subprocess.run([go, "build", "-o", str(binary), "./cmd/bitacorad"], cwd=ROOT, check=True)

        ports = free_ports(2 * len(NODES))
        raft = {node: f"127.0.0.1:{ports[i]}" for i, node in enumerate(NODES)}
        client = {node: f"127.0.0.1:{ports[len(NODES) + i]}" for i, node in enumerate(NODES)}
        processes = []
        try:
            for node in NODES:
                peers = ",".join(f"{other}={raft[other]}" for other in NODES if other != node)
                log = (work / f"{node}.log").open("wb")
                processes.append(subprocess.Popen(
                    [str(binary), "--node-id", node, "--cluster-id", "contract", "--raft-addr", raft[node],
                     "--addr", client[node], "--peers", peers, "--data-dir", str(work / node), "--init"],
                    cwd=ROOT, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT))
                log.close()  # el proceso hijo conserva su copia del descriptor

            deadline = time.monotonic() + READY_TIMEOUT
            pending = set(NODES)
            while pending:
                if any(p.poll() is not None for p in processes):
                    raise RuntimeError("un nodo terminó mientras arrancaba el clúster")
                pending = {n for n in pending if not available(work / f"{n}.log", n)}
                if pending and time.monotonic() > deadline:
                    raise RuntimeError(f"nodos sin registrar a los {READY_TIMEOUT} s: {', '.join(sorted(pending))}")
                time.sleep(0.1)
            print(f"cinco nodos bitacorad disponibles; endpoint {client['n1']}", flush=True)

            test_env = {**os.environ, "BITACORA_ENDPOINTS": client["n1"], "BITACORA_PROFILE": "basic"}
            return subprocess.call([go, "test", "-count=1", "-v", "./contracttest/..."], cwd=ROOT, env=test_env)
        finally:
            for p in processes:
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
            for p in processes:
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"contract-native: {error}", file=sys.stderr)
        sys.exit(1)
