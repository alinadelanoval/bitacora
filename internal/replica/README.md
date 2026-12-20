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

Todavía no hay una implementación de `Manager` en `bitacorad`: llega cuando
cada nodo abra las réplicas que le asignan los metadatos.
