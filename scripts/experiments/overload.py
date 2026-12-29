"""Vuelta a la normalidad tras una sobrecarga (F16).

Una carga normal, W5-RF4, dura 60 s. A los 15 s se le suma otra de 128
escritores, W8-SOBRECARGA, durante 20 s. El Checker juzga el historial de la
normal; este programa mide sus escrituras confirmadas y su p99 antes, durante y
después, lo que tarda en recuperarse y la memoria de los cinco nodos:

    python scripts/experiments/overload.py --out evidence/local/f16-1

La carpeta de salida es la de `scenario`, con `overload/` añadida: el historial
y el resumen de la segunda carga, `resources.json` y `result.json`. El código de
salida es el de `scenario`.
"""

import argparse
import json
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

from resources import Sampler, descendants, write

WORKLOADS = Path("tools/loadgen/workloads")
QUIET_S, OVERLOAD_S, TOTAL_S = 15, 20, 60


def command_line(pid: int) -> list[str]:
    try:
        return Path(f"/proc/{pid}/cmdline").read_text().split("\0")
    except OSError:
        return []


def node_pids(root: int) -> list[int]:
    """Los nodos que arrancó el proceso root; no cuenta los de otro clúster."""
    return [p for p in descendants(root) if (command_line(p) or [""])[0].endswith("bitacorad")]


def writes(path: Path) -> list[tuple[float, str, float, float]]:
    """Segundo de la carga en que llegó la respuesta, resultado, latencia en ms y hora.

    El segundo sale de elapsed_us, que es monotónico. La hora puede saltar a mitad
    de una ejecución (EXP-041) y solo sirve para situar una carga en la otra.
    """
    out = []
    with path.open() as f:
        for line in f:
            e = json.loads(line)
            if e["op"] == "produce":
                hour = datetime.fromisoformat(e["ts"]).timestamp()
                out.append((e["elapsed_us"] / 1e6, e["result"], e["latency_us"] / 1000, hour))
    return out


def same_clock(rows: list, more: list) -> list:
    """Las escrituras de more, en los segundos de rows.

    Las dos cargas comparten reloj, así que la escritura de rows con la hora más
    cercana a la primera de more ocurrió a la vez, haya saltado el reloj o no.
    """
    first = min(more)
    shift = min(rows, key=lambda r: abs(r[3] - first[3]))[0] - first[0]
    return [(r[0] + shift, *r[1:]) for r in more]


def summarize(rows: list[tuple[float, str, float, float]], start: float, end: float) -> dict:
    inside = [r for r in rows if start <= r[0] < end]
    lat = sorted(ms for _, result, ms, _ in inside if result == "ok")
    return {
        "ok_per_s": round(len(lat) / (end - start), 1),
        "p99_ms": lat[int(0.99 * len(lat))] if lat else None,
        "not_ok": len(inside) - len(lat),
    }


def measure(normal: Path, extra: Path) -> dict:
    rows = writes(normal)
    more = same_clock(rows, writes(extra))
    first, last = min(r[0] for r in more), max(r[0] for r in more)
    before = summarize(rows, min(r[0] for r in rows) + 2, first)
    # Segundos enteros desde el final de la sobrecarga hasta el primero con al
    # menos el 80 % del ritmo de antes.
    recovery = next(
        (s for s in range(20) if summarize(rows, last + s, last + s + 1)["ok_per_s"] >= 0.8 * before["ok_per_s"]), None
    )
    rejected = sorted(ms for _, result, ms, _ in more if result == "fail")
    return {
        "before": before,
        "during": summarize(rows, first, last),
        "after": summarize(rows, last + 5, last + 20),
        "recovery_s": recovery,
        "overload": {
            **summarize(more, first, last),
            "rejected": len(rejected),
            "rejected_p50_ms": rejected[len(rejected) // 2] if rejected else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="carpeta de salida; no debe existir")
    parser.add_argument("--max-pending-writes", type=int, default=50)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        steps = Path(tmp, "sobrecarga.txt")
        steps.write_text("# La sobrecarga es la segunda carga, que lanza overload.py.\nwait 50s\n")
        loadgen = Path(tmp, "loadgen-extra")
        subprocess.run(["go", "build", "-o", loadgen, "./tools/loadgen"], check=True)
        scenario = subprocess.Popen(
            ["go", "run", "./scripts/experiments/scenario", "-out", args.out, "-scenario", steps,
             "-workload", WORKLOADS / "w5-rf4.json", "-duration", str(TOTAL_S),
             "-node-args", f"--max-pending-writes {args.max_pending_writes}"]
        )  # fmt: skip
        history = args.out / "history.ndjson"
        while not (history.exists() and history.stat().st_size):
            if scenario.poll() is not None:
                return scenario.returncode or 2
            time.sleep(0.1)
        cmd = next(c for c in map(command_line, descendants(scenario.pid)) if "-endpoint" in c)
        endpoint = cmd[cmd.index("-endpoint") + 1]
        extra = args.out / "overload"
        extra.mkdir()
        sampler = Sampler(lambda: node_pids(scenario.pid)).start()
        time.sleep(QUIET_S)
        with (extra / "loadgen.txt").open("w") as log:
            subprocess.run(
                [loadgen, "-endpoint", endpoint, "-workload", WORKLOADS / "w8-sobrecarga.json",
                 "-duration", str(OVERLOAD_S), "-history", extra / "history.ndjson",
                 "-summary", extra / "summary.json"],
                stdout=log, stderr=subprocess.STDOUT, check=True,
            )  # fmt: skip
        time.sleep(TOTAL_S - QUIET_S - OVERLOAD_S - 5)
        resources = sampler.stop()
        code = scenario.wait()
    write(extra / "resources.json", resources)
    result = measure(history, extra / "history.ndjson")
    result["rss_peak_mib"] = round(resources["rss_peak_bytes"] / 2**20)
    write(extra / "result.json", result)
    print(json.dumps(result, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
