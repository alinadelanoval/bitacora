"""python -m observatorio [--port 8090] [--data evidence/local/observatorio] [--slow]

Arranca un nodo Ray propio, el gateway del prototipo y la web en
http://127.0.0.1:8090. Ctrl+C lo apaga todo. --slow sube el plazo de
replicación a 10 min, para poner breakpoints sin que salten los fallos.
"""

import argparse
import signal
import time
from datetime import datetime
from pathlib import Path

from observatorio.cluster import ROOT, Cluster, kill_orphan_agents
from observatorio.web import Observatory, serve


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--data", type=Path,
                        default=ROOT / "evidence" / "local" / "observatorio" / datetime.now().strftime("%Y%m%d-%H%M%S"))
    parser.add_argument("--slow", action="store_true", help="plazo de replicación de 10 min (para depurar)")
    parser.add_argument("--limpiar-huerfanos", type=int, metavar="TICKS", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.limpiar_huerfanos is not None:         # lo lanza stop() al salir
        for _ in range(4):
            time.sleep(5)
            kill_orphan_agents(args.limpiar_huerfanos)
        return

    cluster = Cluster(args.data, replication_timeout_ms=600_000 if args.slow else None)
    print(f"datos en {args.data}; arrancando Ray y el gateway…", flush=True)
    cluster.start()
    obs = Observatory(cluster)
    obs.emit("observatorio", f"gateway en {cluster.endpoint}; datos en {cluster.data_dir}")
    serve(obs, args.port)
    print(f"observatorio en http://127.0.0.1:{args.port}  (gateway {cluster.endpoint}; Ctrl+C para salir)", flush=True)

    stop = []
    signal.signal(signal.SIGINT, lambda *_: stop.append(1))
    signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
    while not stop:
        time.sleep(0.2)
    print("apagando…", flush=True)
    for client in [*obs.producers.values(), *obs.consumers.values()]:
        client.mode = "caído"
    cluster.stop()


if __name__ == "__main__":
    main()
