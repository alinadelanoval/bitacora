#!/usr/bin/env python3

import argparse
import hashlib
import json
import os
import secrets
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
STATE_DIR = ROOT / "data" / "dev" / "cluster"
STATE_FILE = STATE_DIR / "processes.json"
BINARY = ROOT / "data" / "dev" / "bitacorad"
NODES = ("n1", "n2", "n3", "n4", "n5")
CLUSTER_ID = "dev"
FIRST_RAFT_PORT = 7101
FIRST_CLIENT_PORT = 9101
# How long `start` waits for every node to be registered and unfenced.
READY_TIMEOUT_S = 20.0
# Token files of the local cluster (docs/confianza.md): the cluster token the
# nodes share, the client tokens file the nodes read (hashes only) and one
# plaintext token per client role, for the CLI and the clients.
AUTH_DIR = STATE_DIR / "auth"
CLUSTER_TOKEN_FILE = AUTH_DIR / "cluster-token"
TOKENS_FILE = AUTH_DIR / "tokens.json"
CLIENT_ROLES = ("producer", "consumer", "admin")


def write_secret(path: Path, content: str) -> None:
    # Created with 0600 from the start, so the secret is never readable by others.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(content + "\n")


def ensure_tokens() -> None:
    """Create the cluster token and one token per client role the first time.

    Later starts reuse them, so tokens handed to clients keep working.
    """
    if CLUSTER_TOKEN_FILE.exists() and TOKENS_FILE.exists():
        return
    AUTH_DIR.mkdir(parents=True, exist_ok=True)
    for path in [CLUSTER_TOKEN_FILE, TOKENS_FILE, *(AUTH_DIR / f"{role}.token" for role in CLIENT_ROLES)]:
        path.unlink(missing_ok=True)
    write_secret(CLUSTER_TOKEN_FILE, secrets.token_hex(32))
    principals = []
    for role in CLIENT_ROLES:
        token = secrets.token_hex(32)
        write_secret(AUTH_DIR / f"{role}.token", token)
        principals.append(
            {"name": f"dev-{role}", "role": role, "token_sha256": hashlib.sha256(token.encode()).hexdigest()}
        )
    TOKENS_FILE.write_text(json.dumps({"principals": principals}, indent=2) + "\n")


def raft_addr(index: int) -> str:
    return f"127.0.0.1:{FIRST_RAFT_PORT + index}"


def client_addr(index: int) -> str:
    return f"127.0.0.1:{FIRST_CLIENT_PORT + index}"


def available_since(log_path: Path, offset: int, node_id: str) -> bool:
    """Reports whether the node logged that it is registered and unfenced
    after byte offset of its log: only then can it receive work."""
    try:
        with log_path.open("rb") as log:
            log.seek(offset)
            lines = log.read().splitlines()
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


def wait_until_available(offsets: dict[str, int], processes: list[subprocess.Popen[bytes]]) -> None:
    deadline = time.monotonic() + READY_TIMEOUT_S
    pending = set(offsets)
    while pending:
        if any(process.poll() is not None for process in processes):
            raise RuntimeError("a test process exited while the cluster was starting")
        pending = {
            node_id
            for node_id in pending
            if not available_since(STATE_DIR / f"{node_id}.log", offsets[node_id], node_id)
        }
        if not pending:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"nodes not available after {READY_TIMEOUT_S:.0f} s: {', '.join(sorted(pending))}"
            )
        time.sleep(0.1)


def read_process_args(pid: int) -> list[str] | None:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except FileNotFoundError:
        return None
    return [part.decode(errors="replace") for part in raw.split(b"\0") if part]


def matches_process(entry: dict[str, str]) -> bool:
    args = read_process_args(int(entry["pid"]))
    if not args:
        return False
    expected_binary = str(Path(entry["binary"]).resolve())
    return (
        args[0] == expected_binary
        and "--raft-addr" in args
        and entry["node_id"] in args
        and entry["run_id"] in args
    )


def load_entries() -> list[dict[str, str]]:
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return []
    if not isinstance(data, list):
        raise ValueError(f"invalid cluster state file: {STATE_FILE}")
    return data


def write_entries(entries: list[dict[str, str]]) -> None:
    temporary = STATE_FILE.with_suffix(".tmp")
    temporary.write_text(json.dumps(entries, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, STATE_FILE)


def launch(index: int, run_id: str) -> tuple[subprocess.Popen[bytes], int]:
    """Start one node; returns its process and the size its log had before."""
    node_id = NODES[index]
    data_dir = STATE_DIR / node_id
    peers = ",".join(f"{other}={raft_addr(i)}" for i, other in enumerate(NODES) if other != node_id)
    command = [
        str(BINARY),
        "--node-id",
        node_id,
        "--cluster-id",
        CLUSTER_ID,
        "--raft-addr",
        raft_addr(index),
        "--addr",
        client_addr(index),
        "--peers",
        peers,
        "--data-dir",
        str(data_dir),
        "--run-id",
        run_id,
        "--tokens",
        str(TOKENS_FILE),
        "--cluster-token-file",
        str(CLUSTER_TOKEN_FILE),
    ]
    # The identity is created only the first time; a node whose data
    # directory exists without it refuses to start.
    if not data_dir.exists():
        command.append("--init")
    log_path = STATE_DIR / f"{node_id}.log"
    offset = log_path.stat().st_size if log_path.exists() else 0
    with log_path.open("ab") as log_file:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    return process, offset


def entry_of(process: subprocess.Popen[bytes], node_id: str, run_id: str) -> dict[str, str]:
    return {"pid": str(process.pid), "binary": str(BINARY), "node_id": node_id, "run_id": run_id}


def node_states() -> dict[str, str]:
    """State of the process of each node: "running", "paused" or "down"."""
    states = dict.fromkeys(NODES, "down")
    for entry in load_entries():
        if not matches_process(entry):
            continue
        stat = Path(f"/proc/{entry['pid']}/stat").read_text()
        # The state is the first field after the name, which is in parentheses.
        states[entry["node_id"]] = "paused" if stat.rpartition(")")[2].split()[0] == "T" else "running"
    return states


def signal_node(node_id: str, number: signal.Signals) -> None:
    """Send a signal to one node, only if its saved PID is still that node."""
    entry = next((e for e in load_entries() if e["node_id"] == node_id and matches_process(e)), None)
    if entry is None:
        raise RuntimeError(f"{node_id} is not running")
    os.kill(int(entry["pid"]), number)
    if number == signal.SIGKILL:
        deadline = time.monotonic() + 5
        while matches_process(entry) and time.monotonic() < deadline:
            time.sleep(0.02)


def restart_nodes(node_ids: list[str]) -> None:
    """Start again nodes that are down, with the data they left, and wait
    until they are available. They start together: with three down, one alone
    could not register."""
    entries = load_entries()
    running = [e["node_id"] for e in entries if e["node_id"] in node_ids and matches_process(e)]
    if running:
        raise RuntimeError(f"already running: {', '.join(running)}")
    entries = [e for e in entries if e["node_id"] not in node_ids]
    offsets, processes = {}, []
    for node_id in node_ids:
        run_id = uuid.uuid4().hex
        process, offsets[node_id] = launch(NODES.index(node_id), run_id)
        processes.append(process)
        entries.append(entry_of(process, node_id, run_id))
        write_entries(entries)
    wait_until_available(offsets, processes)


def start_cluster() -> None:
    if not Path("/proc").is_dir():
        raise RuntimeError("the local process runner is supported on Linux only")

    if not BINARY.is_file():
        raise RuntimeError("missing data/dev/bitacorad; run `make cluster` from the repository root")

    existing = load_entries()
    if existing:
        unknown = [
            entry
            for entry in existing
            if read_process_args(int(entry["pid"])) and not matches_process(entry)
        ]
        if unknown:
            raise RuntimeError(
                "saved process IDs no longer identify the Bitacora test processes; inspect processes.json before continuing"
            )
        if any(matches_process(entry) for entry in existing):
            raise RuntimeError("the local test processes are already running; use `make stop` first")
        STATE_FILE.unlink(missing_ok=True)

    STATE_DIR.mkdir(parents=True, exist_ok=True)
    ensure_tokens()
    run_id = uuid.uuid4().hex
    processes: list[subprocess.Popen[bytes]] = []
    entries: list[dict[str, str]] = []
    offsets: dict[str, int] = {}

    try:
        for index, node_id in enumerate(NODES):
            process, offsets[node_id] = launch(index, run_id)
            processes.append(process)
            entries.append(entry_of(process, node_id, run_id))
            write_entries(entries)

        time.sleep(0.2)
        failed = [
            entry["node_id"]
            for entry, process in zip(entries, processes)
            if process.poll() is not None
        ]
        if failed:
            raise RuntimeError(f"test process exited during startup: {', '.join(failed)}")
        wait_until_available(offsets, processes)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            process.wait(timeout=5)
        STATE_FILE.unlink(missing_ok=True)
        raise

    for entry in entries:
        print(f"started {entry['node_id']} (pid {entry['pid']})")
    print("all nodes registered and available")
    print(f"client tokens: {AUTH_DIR}/{{{','.join(CLIENT_ROLES)}}}.token")
    print(f"for the CLI:   export BITACORA_TOKEN=$(cat {AUTH_DIR / 'admin.token'})")


def stop_cluster() -> None:
    if not Path("/proc").is_dir():
        raise RuntimeError("the local process runner is supported on Linux only")

    entries = load_entries()
    if not entries:
        print("no local test processes are recorded")
        return

    mismatched = [
        entry
        for entry in entries
        if read_process_args(int(entry["pid"])) and not matches_process(entry)
    ]
    if mismatched:
        raise RuntimeError("a saved process ID belongs to another process; no processes were stopped")

    live = [entry for entry in entries if matches_process(entry)]
    for entry in live:
        os.kill(int(entry["pid"]), signal.SIGTERM)

    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and any(matches_process(entry) for entry in live):
        time.sleep(0.1)

    for entry in live:
        if matches_process(entry):
            os.kill(int(entry["pid"]), signal.SIGKILL)

    if any(matches_process(entry) for entry in live):
        raise RuntimeError("one or more test processes could not be stopped")

    STATE_FILE.unlink(missing_ok=True)
    for entry in live:
        print(f"stopped {entry['node_id']} (pid {entry['pid']})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Start or stop the five local metadata nodes.")
    parser.add_argument("action", choices=("start", "stop"))
    args = parser.parse_args()

    try:
        if args.action == "start":
            start_cluster()
        else:
            stop_cluster()
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError, subprocess.SubprocessError) as error:
        print(f"cluster: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
