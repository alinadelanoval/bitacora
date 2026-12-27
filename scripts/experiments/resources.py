"""Consumo de CPU y memoria de un conjunto de procesos, muestreado de /proc.

Sirve para comparar el prototipo Ray y la versión nativa con la misma medida:
cada segundo se suman la memoria residente (VmRSS) de los procesos elegidos y
el tiempo de CPU (utime + stime) que lleva cada uno. El de los procesos que ya
existían en la primera muestra se cuenta desde ella, para no incluir el
arranque; el de un proceso que termina se conserva con su último valor leído.

Solo Linux. Sin dependencias fuera de la biblioteca estándar.
"""

import json
import os
import threading
import time
from pathlib import Path

CLOCK_TICKS = os.sysconf("SC_CLK_TCK")


def descendants(root: int) -> list[int]:
    """El proceso root y todos sus descendientes vivos."""
    children: dict[int, list[int]] = {}
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            stat = Path(entry.path, "stat").read_text()
        except OSError:
            continue
        ppid = int(stat.rsplit(")", 1)[1].split()[1])
        children.setdefault(ppid, []).append(int(entry.name))
    found, pending = [], [root]
    while pending:
        pid = pending.pop()
        found.append(pid)
        pending.extend(children.get(pid, []))
    return found


def by_name(name: str) -> list[int]:
    """Los procesos cuyo ejecutable se llama name."""
    pids = []
    for entry in os.scandir("/proc"):
        if entry.name.isdigit():
            try:
                if Path(entry.path, "comm").read_text().strip() == name:
                    pids.append(int(entry.name))
            except OSError:
                pass
    return pids


def _sample(pid: int) -> tuple[int, float] | None:
    """Memoria residente en bytes y CPU acumulada en segundos, o None si el
    proceso ya no existe."""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        status = Path(f"/proc/{pid}/status").read_text()
    except OSError:
        return None
    rss = 0
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            rss = int(line.split()[1]) * 1024
    cpu = (int(stat[11]) + int(stat[12])) / CLOCK_TICKS   # utime y stime
    return rss, cpu


class Sampler:
    """Muestrea en un hilo aparte los procesos que devuelve pids() hasta stop()."""

    def __init__(self, pids, interval: float = 1.0):
        self._pids, self._interval = pids, interval
        self._stop = threading.Event()
        self._cpu: dict[int, float] = {}
        self._base: dict[int, float] = {}      # CPU de cada proceso en la primera muestra
        self._samples: list[dict] = []
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> "Sampler":
        self._started = time.monotonic()
        self._thread.start()
        return self

    def _run(self) -> None:
        while not self._stop.is_set():
            rss_total, n = 0, 0
            for pid in self._pids():
                s = _sample(pid)
                if s is None:
                    continue
                rss_total += s[0]
                if not self._samples:
                    self._base[pid] = s[1]
                self._cpu[pid] = s[1] - self._base.get(pid, 0.0)
                n += 1
            self._samples.append({"t_s": round(time.monotonic() - self._started, 3),
                                  "processes": n, "rss_bytes": rss_total,
                                  "cpu_s": round(sum(self._cpu.values()), 3)})
            self._stop.wait(self._interval)

    def stop(self) -> dict:
        self._stop.set()
        self._thread.join()
        rss = [s["rss_bytes"] for s in self._samples] or [0]
        wall = self._samples[-1]["t_s"] if self._samples else 0
        cpu = self._samples[-1]["cpu_s"] if self._samples else 0
        return {"interval_s": self._interval, "wall_s": wall,
                "cpu_s": cpu, "cpu_cores_mean": round(cpu / wall, 3) if wall else None,
                "rss_peak_bytes": max(rss), "rss_mean_bytes": int(sum(rss) / len(rss)),
                "max_processes": max((s["processes"] for s in self._samples), default=0),
                "samples": self._samples}


def write(path: Path, result: dict) -> None:
    path.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    # Uso desde la versión nativa: python resources.py bitacorad 60 salida.json
    import sys
    name, seconds, out = sys.argv[1], float(sys.argv[2]), Path(sys.argv[3])
    sampler = Sampler(lambda: by_name(name)).start()
    time.sleep(seconds)
    write(out, sampler.stop())
