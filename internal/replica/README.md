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
  productor y responde; `AppendCommitted` espera además a que esté confirmado.

## Confirmación

Un lote queda confirmado cuando lo tienen todas las réplicas del ISR
([ADR-013](../../docs/decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md)).
El high watermark (HW) es el menor LEO de ese conjunto, y solo `advance` lo
mueve. Con las réplicas n1 (líder), n2 y n3:

| Ocurre | LEO de n1, n2, n3 | HW |
|---|---|---|
| n1 escribe tres registros | 3, 0, 0 | 0 |
| n2 pide desde el 3 | 3, 3, 0 | 0 |
| n3 pide desde el 3 | 3, 3, 3 | 3 |
| n1 escribe otro y n3 se congela; n2 lo copia | 4, 4, 3 | 3 |
| n3 sale del ISR | 4, 4, — | 4 |

- `advance` se llama tras escribir, tras cada petición de una seguidora y tras
  un cambio de ISR. Una réplica del ISR que no ha pedido nada en esta época lo
  detiene: puede no tener lo último. También lo detiene un ISR por debajo del
  mínimo, para que lo confirmado tenga siempre ese número de copias.
- `AppendCommitted` rechaza el lote sin escribirlo si el ISR tiene menos de
  `MinISR` réplicas (`ErrNotEnoughReplicas`). Después de escribir, solo termina
  con el lote confirmado, con el contexto vencido o con `ErrUnconfirmed`; en
  los dos últimos casos el lote puede acabar confirmado o no.
- `retire` termina la época: espera a las escrituras en marcha, rechaza las
  siguientes con `ErrNotLeader` y despierta a quien esperaba. `Local` la llama
  antes de dar el log a otro dueño, así que la época anterior nunca escribe ni
  mueve el HW a la vez que la nueva.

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

## Truncamiento por época

Antes de la primera `ReplicaFetch` a una líder, la seguidora borra lo que esa
líder no tiene (`fetcher.align`,
[ADR-021](../../docs/decisions/ADR-021-truncamiento-por-epoca.md)). Ejemplo,
con una réplica que lideró la época 1 y vuelve cuando otra lidera la 2:

| | 0 | 1 | 2 | 3 | 4 |
|---|---|---|---|---|---|
| Líder | época 1 | época 1 | época 1 | época 2 | época 2 |
| Réplica que vuelve | época 1 | época 1 | época 1 | época 1 | |

Pregunta por la época 1, la líder responde que termina en el 3, y trunca ahí:
borra su registro 3 y copia el de la líder. Si no tiene la época que le
responden, trunca lo posterior y pregunta por la anterior. Nunca borra por
debajo de su high watermark.

## ISR dinámico

Cada líder decide, con lo que sabe de sus seguidoras, el ISR que debería
tener (`isr.go`, ADR-018), con `replica.lag.time.max`
(`--replica-lag-time-max`, 10 s por defecto):

- **Salida.** Una seguidora del ISR sale si lleva más de ese plazo sin estar al
  día (`lastCaughtUp`). Una que no ha pedido nada en esta época cuenta desde la
  primera revisión, y una readmitida, desde que volvió. La líder no sale nunca.
- **Vuelta.** Una réplica fuera del ISR vuelve cuando ha pedido en esta época
  desde un offset que alcanza el high watermark y el comienzo de la época:
  tiene todo lo confirmado y nada de una historia que esta líder no tenga.
- **Cuándo.** `Local` revisa sus líderes cada medio plazo, como Kafka, y en
  cuanto una réplica fuera del ISR se pone al día, sin esperar a la revisión.
  Solo decide sobre una partición cuya réplica ya ha adoptado la imagen
  actual; la petición lleva las épocas de líder y de partición de esa imagen.
- **Camino.** La petición va al controlador activo (`AlterPartition`), que la
  aplica por Raft como un `IsrChange` si las épocas son las actuales. El ISR
  nuevo llega a la líder, como cualquier cambio, con la imagen siguiente. Una
  petición rechazada o sin respuesta se repite tras 1 s si la imagen no ha
  cambiado.
