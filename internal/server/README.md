# internal/server

Servicios gRPC y adaptación entre la API pública y los componentes internos.
Validar entradas y mapear errores de forma explícita conforme al contrato.

## Estado

- `log.go`: el servicio `Log`. Por ahora implementa `Fetch`; `Produce` y
  `ListOffsets` responden `UNIMPLEMENTED` hasta sus historias.
- Las particiones llegan por la interfaz `Partitions`: mientras todas son
  locales basta un catálogo de logs abiertos, y cuando llegue la replicación
  la implementará el gestor de réplicas, que sabe si este nodo es la líder.

- `admin.go`: el servicio `Admin`.
  - `GetMetadata` responde con la imagen de metadatos de este nodo: los temas
    pedidos o, con la lista vacía, todos, ordenados por nombre, y los nodos
    sin cercar con su dirección para clientes (ADR-009). Si algún tema no
    existe, `UNKNOWN_TOPIC_OR_PARTITION`.
  - `CreateTopic` se lleva al controlador activo con `TopicCreator`
    (`controller.Forwarder` en `bitacorad`), de modo que cualquier nodo lo
    acepta. Antes de responder espera a que su imagen llegue al índice de la
    respuesta del controlador, así que un `GetMetadata` posterior en el mismo
    nodo ve el tema. Sin controlador antes del plazo, `Unavailable`.
  - `InitProducerId` y `ResetGroupOffsets` responden `UNIMPLEMENTED` hasta la
    identidad de productor y los grupos nativos.

## Errores

Los errores de dominio van en el campo `error` de la respuesta:

| Error interno | `ErrorCode` |
|---|---|
| petición sin `partition`, `max_bytes ≤ 0`, `max_wait_ms < 0` | `INVALID_REQUEST` |
| `ErrUnknownTopicOrPartition` | `UNKNOWN_TOPIC_OR_PARTITION` |
| `storage.ErrOffsetOutOfRange` | `OFFSET_OUT_OF_RANGE` |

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
