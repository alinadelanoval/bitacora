#!/usr/bin/env python3
"""Ejecuta contracttest/ contra cinco procesos bitacorad (`make contract-native`).

Compila bitacorad, arranca cinco nodos en puertos libres de 127.0.0.1, cada uno
con su carpeta de datos temporal, y espera a que los cinco se registren en el
controlador. Después ejecuta la suite de Go con BITACORA_ENDPOINTS apuntando al
primero: la suite envía Produce, Fetch y ListOffsets al líder de cada partición
con las direcciones que anuncia GetMetadata. Al terminar detiene los cinco
nodos. Las operaciones que bitacorad aún no implementa fallan con Unimplemented
(docs/contract.md, «Estado de conformidad»).

Sin opciones, los nodos no autentican ni dan identidades de productor
(--producer-ids=false), como una implementación básica, y la suite declara el
perfil básico. Con
--auth (`make contract-native-auth`), el script genera un token por rol de
cliente y un token de clúster, arranca los nodos con --tokens y
--cluster-token-file y ejecuta la suite con el perfil completo y los tokens en
BITACORA_TOKEN_PRODUCER, BITACORA_TOKEN_CONSUMER y BITACORA_TOKEN_ADMIN. Al
terminar busca los tokens y sus hashes en los logs de los nodos y en la salida
de la suite: si aparece alguno, falla aunque la suite haya pasado
(comprobación 10: sin exponer credenciales en logs).

El código de salida es el de `go test`, o 1 si se encontró una credencial.
"""

import argparse
import hashlib
import json
import os
import random
import secrets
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
ROLES = ("producer", "consumer", "admin")


# Puertos de los nodos: fuera del rango efímero del sistema, el que usa para
# bind(0) y como puerto de origen de las conexiones salientes. free_ports suelta
# los puertos antes de lanzar los nodos y, si fueran de ese rango, en el hueco
# el sistema podría dárselos a una conexión de un nodo que ya arrancó, y el que
# los esperaba no podría escuchar. Igual que tests/cluster/ports.go.
MIN_PORT = 20000
DEFAULT_EPHEMERAL_LOW = 32768  # Linux por defecto; por debajo, también fuera del de macOS
EPHEMERAL_RANGE_FILE = Path("/proc/sys/net/ipv4/ip_local_port_range")


def ephemeral_low() -> int:
    """Primer puerto del rango efímero del sistema."""
    try:
        return int(EPHEMERAL_RANGE_FILE.read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return DEFAULT_EPHEMERAL_LOW


def free_ports(n: int) -> list[int]:
    """Reserva n puertos libres de 127.0.0.1 entre MIN_PORT y el rango
    efímero, empezando en uno al azar. Se liberan antes de arrancar los nodos;
    fuera del rango efímero, solo podría ocuparlos quien los pida por número."""
    high = ephemeral_low()
    span = high - MIN_PORT
    if span < n:
        raise RuntimeError(f"el rango efímero empieza en {high}: no quedan {n} puertos desde {MIN_PORT}")
    start = random.randrange(span)
    sockets, ports = [], []
    try:
        for i in range(span):
            if len(ports) == n:
                break
            port = MIN_PORT + (start + i) % span
            s = socket.socket()
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                s.close()
                continue  # ocupado
            sockets.append(s)
            ports.append(port)
    finally:
        for s in sockets:
            s.close()
    if len(ports) < n:
        raise RuntimeError(f"solo {len(ports)} de {n} puertos libres entre {MIN_PORT} y {high}")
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


def write_credentials(work: Path) -> tuple[dict[str, str], str, list[str]]:
    """Genera un token por rol y el de clúster, y escribe el archivo de tokens
    (solo hashes) y el del token de clúster (modo 600). Devuelve los tokens de
    cliente, el de clúster y las opciones de bitacorad que los cargan."""
    tokens = {role: secrets.token_hex(32) for role in ROLES}
    cluster = secrets.token_hex(32)
    principals = [{"name": f"contract-{role}", "role": role,
                   "token_sha256": hashlib.sha256(token.encode()).hexdigest()} for role, token in tokens.items()]
    tokens_file = work / "tokens.json"
    tokens_file.write_text(json.dumps({"principals": principals}))
    cluster_file = work / "cluster-token"
    fd = os.open(cluster_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(cluster)
    return tokens, cluster, ["--tokens", str(tokens_file), "--cluster-token-file", str(cluster_file)]


def leaked(secret_values: list[str], texts: dict[str, bytes]) -> list[str]:
    """Devuelve, sin mostrar ninguna credencial, dónde aparece cada token o su
    hash SHA-256."""
    needles = {}
    for i, value in enumerate(secret_values, 1):
        needles[f"credencial {i}"] = value.encode()
        needles[f"hash de la credencial {i}"] = hashlib.sha256(value.encode()).hexdigest().encode()
    return [f"{label} en {where}" for where, text in texts.items() for label, needle in needles.items()
            if needle in text]


def run_suite(go: str, env: dict[str, str]) -> tuple[int, bytes]:
    """Ejecuta la suite, mostrando su salida mientras la guarda."""
    proc = subprocess.Popen([go, "test", "-count=1", "-v", "./contracttest/..."], cwd=ROOT, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    output = bytearray()
    for line in proc.stdout:
        sys.stdout.buffer.write(line)
        sys.stdout.flush()
        output += line
    return proc.wait(), bytes(output)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--auth", action="store_true",
                        help="autenticar con tokens y ejecutar la suite con el perfil completo")
    args = parser.parse_args()
    go = os.environ.get("GO", "go")
    with tempfile.TemporaryDirectory(prefix="bitacora-contract-native-") as tmp:
        work = Path(tmp)
        binary = work / "bitacorad"
        subprocess.run([go, "build", "-o", str(binary), "./cmd/bitacorad"], cwd=ROOT, check=True)
        tokens, cluster, auth_flags = write_credentials(work) if args.auth else ({}, "", [])
        # El perfil básico no da identidades de productor (InitProducerId
        # responde UNIMPLEMENTED); el completo, sí.
        profile_flags = auth_flags if args.auth else ["--producer-ids=false"]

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
                     "--addr", client[node], "--peers", peers, "--data-dir", str(work / node), "--init",
                     *profile_flags],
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

            test_env = {**os.environ, "BITACORA_ENDPOINTS": client["n1"],
                        "BITACORA_PROFILE": "complete" if args.auth else "basic"}
            for role, token in tokens.items():
                test_env[f"BITACORA_TOKEN_{role.upper()}"] = token
            code, output = run_suite(go, test_env)
        finally:
            for p in processes:
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
            for p in processes:
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
        if not args.auth:
            return code
        logs = {f"{node}.log": (work / f"{node}.log").read_bytes() for node in NODES}
        denied = sum(text.count(b'"event":"denied"') for text in logs.values())
        if denied == 0:
            print("contract-native: los nodos no anotaron ningún rechazo; ¿se aplicó la autenticación?",
                  file=sys.stderr)
            return 1
        found = leaked([*tokens.values(), cluster], {**logs, "la salida de la suite": output})
        for where in found:
            print(f"contract-native: {where}", file=sys.stderr)
        if found:
            return 1
        print(f"contract-native: {denied} rechazos auditados; ningún token ni hash en los logs ni en la salida",
              flush=True)
        return code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"contract-native: {error}", file=sys.stderr)
        sys.exit(1)
