# internal/replica

Coordinación de réplicas de particiones. Mantener aquí decisiones/protocolos
internos, separados del contrato público; vincular liderazgo, offsets de
replicación y confirmaciones a sus invariantes.

## Estado

- `Manager` es lo que ven los servicios gRPC: `Get(tema, partición)` devuelve
  la réplica líder local, o `ErrUnknownTopicOrPartition` si este nodo no tiene
  la partición y `ErrNotLeader` si la tiene pero no la lidera.
- `Partition` es la réplica líder de una partición: su log y la época de
  líder con la que se escriben los lotes. `Append` escribe un lote de un
  productor y lo da por confirmado.

Por ahora cada partición tiene una única réplica, así que un lote queda
confirmado en cuanto se escribe: `Append` mueve el high watermark al final del
lote (HW = LEO). Con varias escrituras a la vez, una puede confirmar antes que
otra anterior; da igual, porque el escritor es único y el high watermark nunca
retrocede. Cuando lleguen las seguidoras, `Append` esperará a las réplicas
sincronizadas antes de confirmar, sin cambiar a quien lo llama.

## Réplicas de cada nodo: `Local`

`Local` es el `Manager` de `bitacorad`. La imagen de metadatos dice qué
réplicas tiene cada nodo, cuál es la líder y con qué epoch de líder; eso es el
estado deseado. Las réplicas abiertas son el estado real. `Local.Run` compara
los dos cada vez que la imagen cambia y lleva el real al deseado:

| La imagen dice | Hay abierta | `Run` hace | Registro INFO |
|---|---|---|---|
| este nodo es réplica | nada | abre el log en `<data-dir>/partitions/<tema>-<partición>` con su rol | `réplica abierta` |
| otro rol o un epoch mayor | la réplica | publica un estado nuevo sobre el mismo log | `cambio de rol` |
| un epoch menor | la réplica | nada: una réplica no vuelve a un epoch pasado | — |

- **Un solo dueño.** Solo `Run` cambia las réplicas. `Get` lee una tabla
  inmutable publicada con `atomic.Pointer`, sin candados y sin esperar a `Run`.
  Cada cambio publica una tabla nueva; la anterior no se modifica.
- **Avisos fundidos, no cambios.** `Run` no recibe cada cambio de la máquina
  de estados: recibe un aviso de `MetadataLog.Watch` y lee la imagen actual.
  Así `Apply` nunca espera a que se abra un log. Si llegan varias imágenes
  mientras abre uno, procesa solo la última; por eso compara rol **y** epoch:
  entre dos imágenes procesadas la partición pudo cambiar de líder y volver.
- **Rol en cada petición.** Una réplica follower responde `ErrNotLeader` en
  `Get`; la líder escribe cada lote con su epoch de líder.
- **Parada.** Al cancelar el contexto, `Run` vacía la tabla y cierra todos los
  logs. `bitacorad` detiene antes el servidor público.

Tampoco se comprueba el `leader_epoch` de `ProduceRequest`.

## Copia de las seguidoras

Cada réplica seguidora copia el log de su líder pidiéndoselo
([ADR-012](../../docs/decisions/ADR-012-replicacion-por-pull-con-lotes.md)):

| Quién | Archivo | Qué hace |
|---|---|---|
| Seguidora | `fetcher.go` | Una goroutine por réplica seguidora: envía `ReplicaFetch` desde su LEO con su época, añade los lotes tal cual (`AppendAsFollower`) y fija su high watermark en `min(HW de la líder, su LEO)`. Tras un error espera 1 s |
| Líder | `followers.go` | `Partition.ReplicaFetch` valida la época, anota `followerLEO` y `lastCaughtUp` de la seguidora y, si ya lo tiene todo, espera hasta 500 ms a que se escriba algo |
| Nodo | `local.go` | Arranca la copia al abrir una réplica como seguidora y la para, esperando a que termine, antes de cambiarle el papel o cerrar el log: cada log tiene un único escritor |

- **El aviso de escritura.** `Local` abre cada log dentro de `notifyingLog`,
  un `storage.Log` que avisa cuando `AppendAsLeader` termina bien. La espera
  de la líder no usa `HighWatermarkAdvanced`: cuando el high watermark dependa
  de las copias, una copia que lo esperase no lo haría avanzar.
- **Conexiones.** `Peers` mantiene una conexión por nodo líder; cada partición
  seguida usa su propio stream sobre ella, para que una partición sin
  escrituras no retenga a las demás.
- **Límites.** Un lote se confirma todavía en cuanto la líder lo escribe;
  `lastCaughtUp` aún no se usa; una seguidora con más datos que su líder no
  avanza hasta que exista el truncamiento por época.
