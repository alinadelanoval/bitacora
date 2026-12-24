# internal/server

Servicios gRPC y adaptación entre la API pública y los componentes internos.
Validar entradas y mapear errores de forma explícita conforme al contrato.

## Estado

- `log.go`: el servicio `Log`, con `Produce` y `Fetch`.
- `offsets.go`: `ListOffsets`, en la líder. `EARLIEST` es el primer offset
  disponible y `LATEST`, el high watermark. `TIMESTAMP` es el primer offset
  confirmado, en orden de offset, cuyo registro tiene una marca de tiempo igual
  o posterior a la pedida, o `-1`. Límites: la marca la pone el productor, así
  que no tiene por qué crecer con el offset, y la búsqueda recorre el log desde
  el principio, sin índice por tiempo; el `MaxTimestamp` de cada lote permite
  saltar sin decodificarlos los que no pueden contener la respuesta.
- Las particiones llegan por `replica.Manager`: `Get(tema, partición)` da la
  réplica líder local, o `ErrUnknownTopicOrPartition` o `ErrNotLeader`. El
  servicio no decide cuándo un lote queda confirmado: lo decide la réplica.
- `logging.go`: el interceptor `Logging`, que da a cada llamada un logger de
  `slog` con `request_id`, `node`, `method` y, si la petición los lleva,
  `topic` y `partition`.

## `Produce`

| `acks` | Respuesta |
|---|---|
| `ACKS_NONE` | En cuanto el lote pasa la validación, con `base_offset = -1`. La escritura sigue sin el productor, con su propio plazo de `timeout_ms`; si falla, se anota en el log. |
| `ACKS_LEADER`, `ACKS_ALL` | Cuando la réplica ha escrito y confirmado el lote, con su offset base. Sin seguidoras, las dos esperan lo mismo; con la replicación, `ACKS_ALL` esperará a las réplicas sincronizadas. |

Si la escritura no termina en `timeout_ms`, la respuesta es
`REQUEST_TIMED_OUT`: el lote pudo escribirse, y el productor lo trata como un
resultado indeterminado. Si lo que vence es el plazo del propio cliente, este
recibe el estado del canal, no un código del contrato.

**Límite de carga** (`load.go`). El nodo cuenta sus escrituras en espera:
las que están dentro de `Produce`, esperando a escribirse o a confirmarse, y
las de `ACKS_NONE` que siguen escribiéndose después de responder. Cada una
retiene su lote en memoria y, con `ACKS_ALL`, espera a las seguidoras; si la
copia se frena, sin límite se acumularían sin fin. Por encima de
`--max-pending-writes` (500 por defecto, 0 sin límite), `Produce` responde en
el acto el estado `RESOURCE_EXHAUSTED`, antes de tocar el log: una escritura
rechazada nunca aparece al leer. Se cuenta por nodo, no por conexión, porque
el límite `MaxConcurrentStreams` de gRPC es por conexión y no protege al nodo
de muchos clientes. Cada rechazo se anota en `Debug`; el principio y el fin de
cada sobrecarga, en `Warn` e `Info` («nodo sobrecargado: se rechazan
escrituras», «fin de la sobrecarga»). `PendingWrites` y `RejectedWrites` dan
los dos contadores.

- `admin.go`: el servicio `Admin`.
  - `GetMetadata` responde con la imagen de metadatos de este nodo: los temas
    pedidos o, con la lista vacía, todos, ordenados por nombre, y los nodos
    sin cercar con su dirección para clientes (ADR-010). Si algún tema no
    existe, `UNKNOWN_TOPIC_OR_PARTITION`.
  - `CreateTopic` se lleva al controlador activo con `TopicCreator`
    (`controller.Forwarder` en `bitacorad`), de modo que cualquier nodo lo
    acepta. Antes de responder espera a que su imagen llegue al índice de la
    respuesta del controlador, así que un `GetMetadata` posterior en el mismo
    nodo ve el tema. Sin controlador antes del plazo, `Unavailable`.
  - `ResetGroupOffsets` se lleva al controlador activo con `Groups`.
  - `InitProducerId` se lleva al controlador. Con `--producer-ids=false`
    responde `UNIMPLEMENTED`, como una implementación del perfil básico: así
    lo arranca `make contract-native`. Las líderes descartan los lotes
    repetidos de un productor con identidad (`storage`, `producers.go`), que es
    la garantía que ese productor da por hecha.
- `groups.go`: `Groups`, el servicio público, que reenvía cada operación al
  controlador con `controller.Route`; y `Coordination`, el servicio interno
  `GroupCoordinator`, que la atiende con `internal/coordinator` y traduce sus
  errores (ADR-016).

## Estado del nodo

`status.go`: el servicio interno `Node` (`Node.Status`), que `bitacorad`
registra en el puerto interno y en la dirección para clientes, para los roles
`admin` y `node`. Devuelve las réplicas locales de los temas pedidos, con su
rol, la época de líder con la que lo adoptaron, sus posiciones (inicio, LEO y
high watermark), la última época de su log, el ISR en la líder y sus lotes
escritos y duplicados descartados, y los contadores del nodo desde que
arrancó:

| Contador | Qué cuenta |
|---|---|
| `batches_written` | Lotes escritos en todas sus réplicas, de líder o de seguidora |
| `epoch_rejections` | `Produce` y `Fetch` rechazados por traer otra época de líder |
| `duplicates_dropped` | Reintentos de productores con identidad que no se escribieron |
| `overload_rejections` | `Produce` rechazados por sobrecarga |
| `group_expulsions` | Miembros de grupo expulsados por plazo; solo en el controlador |
| `pending_writes` | Escrituras en espera en ese momento |

## Errores

Los errores de dominio van en el campo `error` de la respuesta:

| Error interno | `ErrorCode` |
|---|---|
| `Produce`: sin `partition`, `acks` sin especificar o desconocido, `timeout_ms ≤ 0`; lote con una regla de forma incumplida (`record.ErrInvalid`) | `INVALID_REQUEST` |
| `Produce`: lote con longitud, versión o CRC incorrectos (`record.ErrCorrupt`) | `CORRUPT_MESSAGE` |
| `Produce`: no termina en `timeout_ms` | `REQUEST_TIMED_OUT` |
| `Fetch`: sin `partition`, `max_bytes ≤ 0`, `max_wait_ms < 0` | `INVALID_REQUEST` |
| `replica.ErrUnknownTopicOrPartition` | `UNKNOWN_TOPIC_OR_PARTITION` |
| `replica.ErrNotLeader` | `NOT_LEADER` |
| `storage.ErrOffsetOutOfRange` | `OFFSET_OUT_OF_RANGE` |
| `coordinator.ErrInvalidRequest` | `INVALID_REQUEST` |
| `coordinator.ErrGroupNotEmpty` | `GROUP_NOT_EMPTY` |
| `group.ErrUnknownMember` | `UNKNOWN_MEMBER` |
| `group.ErrStaleEpoch` | `ILLEGAL_GENERATION` |

Un lote dañado al leerlo en `Fetch` no es `CORRUPT_MESSAGE`: es un fallo del
almacenamiento de este nodo y se responde con `Internal`.

Lo que no es un error del contrato se responde con un estado de gRPC:
`Unavailable` si la partición se está cerrando, el estado del contexto si el
cliente cancela o vence su plazo, e `Internal` ante un fallo de
almacenamiento.

## Espera de `Fetch`

Si no hay registros visibles desde el offset pedido, `Fetch` espera hasta
`max_wait_ms` sobre el canal `HighWatermarkAdvanced` del log y vuelve a leer
solo cuando el high watermark avanza: no sondea. Pide el canal antes de cada
lectura, de modo que un avance que ocurra entre la lectura y la espera no se
pierde. La espera termina también si el cliente cancela o la partición se
cierra.

## Logs

Con `Logging` instalado, cada llamada deja una línea `rpc` con la duración y
el resultado: en `Debug` si fue bien o se rechazó por sobrecarga, en `Info`
con un error de dominio o una cancelación (habitual en `Fetch` con espera) y
en `Warn` con cualquier otro estado de gRPC. Las transiciones que anotan los
servicios llevan un campo `event` estable (catálogo en
[`cmd/bitacorad`](../../cmd/bitacorad/README.md#registro-de-transiciones)). El `request_id` es el que envía el cliente en el metadato
`x-request-id` o, si no lo envía, uno nuevo al azar; vuelve en la cabecera de
la respuesta, para relacionar lo que vio el cliente con los logs del nodo. Lo
que anoten los servicios durante la llamada lleva los mismos atributos.
