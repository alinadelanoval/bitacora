# bitacorad

Proceso de un nodo del grupo de metadatos. Une el log en disco
(`raft.FileLog`), el término y el voto (`raft.StateStore`), la identidad del
directorio (`raft.CheckIdentity`), el servicio interno Raft sobre gRPC
(`raft.GRPCTransport` y `raft.GRPCServer`), la máquina de estados de
metadatos (`metadata.FSM` y `metadata.Log`) y el controlador
(`controller.Controller`, su servicio interno `Controller` y
`controller.Agent`). Los dos servicios internos escuchan en `--raft-addr`.
Con `--addr`, el nodo sirve además el servicio público `Admin`
(`server.Admin`): `GetMetadata` con su imagen local y `CreateTopic`, que
`controller.Forwarder` lleva al controlador activo desde cualquier nodo.

```sh
bitacorad --node-id n1 --cluster-id dev --raft-addr 127.0.0.1:7101 \
    --peers n2=127.0.0.1:7102,n3=127.0.0.1:7103,n4=127.0.0.1:7104,n5=127.0.0.1:7105 \
    --data-dir data/n1 --addr 127.0.0.1:9101 --init
```

| Flag | Significado |
|---|---|
| `--node-id` | Identificador del nodo |
| `--cluster-id` | Identificador del grupo; el directorio solo se usa con el mismo |
| `--raft-addr` | Dirección interna, solo para los demás nodos: sirve `Raft`, `Controller` y `Replication` |
| `--addr` | Dirección para clientes, donde se sirven `Log` y `Admin`. Si se da, el nodo se registra en el controlador con ella y le envía un heartbeat cada segundo; sin ella, solo forma parte del grupo de metadatos |
| `--peers` | Los demás nodos, `id=host:puerto` separados por comas |
| `--data-dir` | Directorio del estado: `node.json`, `raft-state.json`, `raft-log` y `applied.ndjson` |
| `--init` | Crea la identidad del directorio si no existe; nunca sobre un estado existente |
| `--run-id` | Identificador de la ejecución, solo para los logs |
| `--tokens` | Archivo JSON con los tokens de los clientes, guardados como hash SHA-256 ([`internal/auth`](../../internal/auth/README.md)). Va con `--cluster-token-file` |
| `--cluster-token-file` | Archivo con el token de clúster, de al menos 32 caracteres. Debe ser legible solo por su dueño (`chmod 600`); si no, el nodo no arranca |

Con `--tokens` y `--cluster-token-file`, toda llamada debe traer un token
([`docs/confianza.md`](../../docs/confianza.md)). Los servicios internos de
`--raft-addr` solo aceptan el token de clúster, que el nodo envía también en
sus propias llamadas a los demás: el transporte Raft, la copia de
las seguidoras, el registro y los heartbeats y el reenvío de `CreateTopic`. El servicio público de `--addr`
acepta los tokens de cliente según su rol. Cada rechazo y cada `CreateTopic`
dejan un evento `auditoría` en el log del nodo. Sin los dos flags, el nodo no
autentica a nadie (perfil básico) y lo avisa al arrancar.

Códigos de salida: 0 tras `SIGTERM` o `SIGINT`; 1 si el nodo se detiene por un
error de almacenamiento ([ADR-006](../../docs/decisions/ADR-006-recuperacion-del-log-de-metadatos.md))
o por una entrada del log que no sabe aplicar;
2 si la configuración o el arranque no son válidos, por ejemplo un directorio
sin identidad o un log dañado.

Cada nodo anota además en `applied.ndjson` cada entrada que entrega a la
máquina de estados, una línea JSON por entrada. Como la propia máquina de
estados, es volátil: el archivo se vacía al arrancar y el nodo lo vuelve a
llenar al aplicar el log. Las pruebas de `tests/faults/` lo usan para comparar
lo aplicado por cada nodo.

## Registro de transiciones

El nodo escribe su registro en JSON por la salida de error, una línea por
evento, con `node` (el nodo que la escribe) y `run_id` si se dio. Cada
transición que la campaña necesita reconstruir lleva además `event`, un nombre
estable que no cambia aunque cambie el texto de `msg`, y los campos de lo que
cambió: una transición de partición lleva siempre `topic`, `partition` y
`leader_epoch`.

| `event` | Lo escribe | Campos propios |
|---|---|---|
| `replica_opened` | El nodo que abre su réplica | `role`, `leader`, `index` |
| `role_changed` | El nodo cuya réplica cambia de rol o de época | `from`, `role`, `leader`, `from_epoch`, `index` |
| `isr_adopted` | La líder, al recibir un ISR nuevo con la misma época | `from`, `isr`, `index` |
| `log_truncated` | La seguidora, al borrar lo que su líder no tiene antes de copiar | `leader`, `from`, `to`, `high_watermark` |
| `topic_created` | El controlador | `request_id`, `partitions`, `replication_factor`, `index` |
| `leader_elected` | El controlador, por `ElectLeader` | `leader`, `index` |
| `leader_changed` | El controlador, al cercar a la líder | `from`, `leader`, `isr` |
| `isr_shrunk` | El controlador, al cercar a una réplica del ISR | `leader`, `from`, `isr` |
| `isr_change_requested`, `isr_change_rejected` | La líder, al pedir sacar o readmitir una réplica por su retraso | `from`, `to`, `partition_epoch` y, si se rechazó, `err` |
| `isr_changed` | El controlador, al aplicar ese cambio | `leader`, `from`, `isr`, `partition_epoch`, `index` |
| `broker_registered`, `broker_unfenced`, `broker_fenced` | El controlador | `broker` (el nodo del que se trata), `broker_epoch` |
| `registered`, `available`, `fenced` | El propio nodo, al registrarse y cuando el controlador lo cerca o lo deja disponible | `broker_epoch` |
| `controller_started`, `controller_stopped` | El nodo que pasa a ser, o deja de ser, el controlador activo | `term` |
| `controller_sessions_reset` | El controlador nuevo, al abrir el periodo de gracia | `term`, `brokers`, `grace_ms` |
| `member_joined`, `member_revoking`, `assignment_changed`, `member_left` | El coordinador | `group`, `generation`, `member` y lo que cambió |
| `member_expelled` | El coordinador, al vencer un plazo | `group`, `generation`, `member`, `reason` |
| `overload_started`, `overload_ended` | El nodo, al empezar a rechazar escrituras y al volver a admitirlas | `max_pending_writes`, o `pending_writes` y `rejected_total` |

Los rechazos de autenticación y las acciones administrativas llevan
`event` `denied` o `allowed` en sus líneas `auditoría`.
