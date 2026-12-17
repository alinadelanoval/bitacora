# bitacorad

Proceso de un nodo del grupo de metadatos. Une el log en disco
(`raft.FileLog`), el término y el voto (`raft.StateStore`), la identidad del
directorio (`raft.CheckIdentity`) y el servicio interno Raft sobre gRPC
(`raft.GRPCTransport` y `raft.GRPCServer`).

```sh
bitacorad --node-id n1 --cluster-id dev --raft-addr 127.0.0.1:7101 \
    --peers n2=127.0.0.1:7102,n3=127.0.0.1:7103,n4=127.0.0.1:7104,n5=127.0.0.1:7105 \
    --data-dir data/n1 --init
```

| Flag | Significado |
|---|---|
| `--node-id` | Identificador del nodo |
| `--cluster-id` | Identificador del grupo; el directorio solo se usa con el mismo |
| `--raft-addr` | Dirección donde escucha el servicio interno Raft |
| `--peers` | Los demás nodos, `id=host:puerto` separados por comas |
| `--data-dir` | Directorio del estado: `node.json`, `raft-state.json`, `raft-log` y `applied.ndjson` |
| `--init` | Crea la identidad del directorio si no existe; nunca sobre un estado existente |
| `--run-id` | Identificador de la ejecución, solo para los logs |

Códigos de salida: 0 tras `SIGTERM` o `SIGINT`; 1 si el nodo se detiene por un
error de almacenamiento ([ADR-006](../../docs/decisions/ADR-006-recuperacion-del-log-de-metadatos.md));
2 si la configuración o el arranque no son válidos, por ejemplo un directorio
sin identidad o un log dañado.

Mientras no existe la máquina de estados de metadatos, cada nodo anota lo que
aplica en `applied.ndjson`, una línea JSON por comando. Como cualquier máquina
de estados del grupo, es volátil: el archivo se vacía al arrancar y el nodo lo
vuelve a llenar al aplicar el log. Las pruebas de `tests/faults/` lo usan para
comparar lo aplicado por cada nodo. Los comandos entran por `Propose` del
servicio interno.
