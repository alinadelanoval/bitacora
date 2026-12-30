# ADR-012: replicación de datos por *pull* con los lotes tal como están en disco

- **Estado:** aceptada
- **Fecha:** 2026-12-21
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, RNF-01, AI-03, BIT-60

## Contexto

Cada partición tiene una réplica líder y varias seguidoras. El prototipo Ray
replicaba por *push*: el líder enviaba cada escritura a las copias y esperaba
sus respuestas, de modo que una copia lenta frenaba al líder y el líder tenía
que llevar por su cuenta el ritmo de cada una.

El servicio interno `Replication` define `ReplicaFetch`, un stream
bidireccional en el que una seguidora pide datos a la líder. En el contrato
1.0, `ReplicaFetchResponse` devuelve los datos como `repeated OffsetRecord`,
registros sueltos. Un lote en disco lleva en su cabecera la época de líder con
la que se escribió y un CRC-32C calculado por el productor (ADR-001). Con
registros sueltos, la seguidora tendría que volver a formar lotes: perdería la
época de cada lote, que hace falta para truncar el log por época tras un
cambio de líder, y un CRC recalculado ya no comprobaría lo que escribió el
productor.

## Decisión

1. **Pull.** Cada réplica seguidora pide a su líder, por `ReplicaFetch`, los
   datos desde su LEO (`fetch_offset`), con su época de líder y un máximo de
   1 MiB. La seguidora marca el ritmo: pide más cuando ha escrito lo anterior.
   Hay una goroutine y un stream por partición seguida, y una conexión gRPC
   por nodo líder.
2. **Lotes tal cual.** `ReplicaFetchResponse` gana el campo
   `bytes record_batches = 5`, con lotes completos concatenados tal como están
   en el log de la líder (la misma forma que `FetchResponse.record_batches`,
   ADR-001). La seguidora los añade sin modificarlos con `AppendAsFollower`,
   y conserva offsets, épocas y CRC. `records` queda sin usar; no se borra ni
   se reutiliza su número.
3. **Espera en la líder.** Si la seguidora ya lo tiene todo, la líder retiene
   la petición hasta 500 ms y responde en cuanto se escribe un lote nuevo.
   La espera se basa en el final del log, no en el high watermark, porque
   cuando la líder calcule el high watermark con las copias, una espera sobre
   él no terminaría.
4. **Época.** Una petición con una época menor que la de la líder recibe
   `FENCED_LEADER_EPOCH`; una mayor, o dirigida a un nodo que no es la líder,
   `NOT_LEADER`. La seguidora espera 1 s antes de volver a pedir.
5. **High watermark de la seguidora.** Tras añadir los lotes, la seguidora fija
   su high watermark en `min(high watermark de la líder, su LEO)`.
6. **Estado de cada seguidora en la líder.** La líder anota su LEO
   (`fetch_offset`) y `lastCaughtUp`: el momento de la petición si pide desde
   el LEO actual de la líder, o el de su petición anterior si pide desde el LEO
   que la líder tenía entonces.

## Alternativas consideradas

- **Push desde la líder** (el prototipo): la líder tendría que llevar el ritmo
  y el estado de reintento de cada copia; con *pull*, una seguidora lenta solo
  se retrasa a sí misma.
- **Rehacer los lotes en la seguidora con `records`:** no toca el `.proto`,
  pero pierde la época y el CRC de cada lote.
- **Un RPC nuevo en un servicio interno propio:** conserva los lotes sin tocar
  `bitacora.proto`, pero deja sin uso el `ReplicaFetch` ya definido.
- **Una goroutine y un stream por nodo líder, con las particiones en turno:**
  con una partición por mensaje, la espera de una partición sin escrituras
  retendría a las demás.
- **Responder vacío y que la seguidora duerma un intervalo:** añade hasta ese
  intervalo de retraso a cada copia, o un bucle de peticiones si es corto.

## Consecuencias y límites

- Añadir un campo es compatible con Protocol Buffers. `Replication` es interno
  entre nodos (`docs/contract.md`): el contrato con los clientes no cambia.
- Hasta que la líder calcule su high watermark con las réplicas sincronizadas,
  un lote se confirma en cuanto la líder lo escribe, también con `ACKS_ALL`.
- Una seguidora con más datos que su líder (escritos con una líder anterior)
  recibe `OFFSET_OUT_OF_RANGE` y no avanza hasta que exista el truncamiento por
  época. Si la líder cambia antes de que una seguidora haya copiado todo, las
  dos pueden tener logs distintos de la misma longitud, y la copia no lo
  detecta: la seguidora sigue copiando a partir de su LEO. Lo resuelve el
  truncamiento por época, que compara dónde termina cada época en las dos.
- `lastCaughtUp` se calcula, pero todavía no se usa para sacar réplicas del
  conjunto de sincronizadas.

Los dos límites anteriores los resuelven decisiones posteriores: el
truncamiento por época, [ADR-021](ADR-021-truncamiento-por-epoca.md), y el ISR
dinámico, [ADR-018](ADR-018-isr-dinamico.md).

## Verificación

- `TestFetcherApply_HighWatermark_MinOfLeaderAndOwnLEO`: la seguidora acaba
  con un log idéntico byte a byte y su high watermark es el mínimo, también con
  una respuesta cortada.
- `TestReplicaFetch_FromOffset_BatchesAsOnDiskAndFollowerLEO`,
  `TestReplicaFetch_Epochs_OlderFencedNewerNotLeader`,
  `TestReplicaFetch_CaughtUp_ReturnsAsSoonAsTheLeaderWrites`,
  `TestReplicaFetch_NothingNew_EmptyAfterMaxWait` y
  `TestRecordFetch_LastCaughtUp_TwoRules`.
- `TestReplicationProcesses_FollowersCatchUp_IdenticalLogsKeepEpochsAcrossLeaderChange`:
  con cinco procesos `bitacorad`, las dos seguidoras de una partición con tres
  réplicas acaban con los mismos bytes que la líder, antes y después de un
  cambio de líder, y cada lote conserva su época (0 o 1).
- `TestReplicationProcesses_WithTokens_FollowersCopyWithTheClusterToken`:
  con autenticación, `ReplicaFetch` solo se acepta con el token de clúster y
  las seguidoras copian; sin pasar las credenciales de nodo a la copia, no
  copian (comprobado quitándolas).

## Trazabilidad

- Contrato: `proto/bitacora/v1/bitacora.proto`, `ReplicaFetchResponse`.
- Código: `internal/replica/fetcher.go`, `internal/replica/followers.go`,
  `internal/replica/local.go`, `internal/server/replication.go`.
- Decisiones relacionadas: ADR-001 (formato de lote).
