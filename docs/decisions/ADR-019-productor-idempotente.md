# ADR-019: productor idempotente con secuencias en el log de cada réplica

- **Estado:** propuesta
- **Fecha:** 2026-12-22
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-09, I-08, AI-11, BIT-80

## Contexto

Un `Produce` cuya respuesta se pierde (un timeout, una conexión cortada, un
cambio de líder a mitad) deja al productor sin saber si el lote se escribió.
Sin identidad, reintentarlo puede duplicarlo, y no reintentarlo puede
perderlo: por eso el productor de `pkg/client` daba esos lotes por
indeterminados (`ErrIndeterminate`) y no los reenviaba. En el prototipo, el
reintento del runtime duplicó escrituras (EXP-003).

El contrato ya reserva la identidad en la cabecera del lote (`producerId`,
`producerEpoch`, `baseSequence`, ADR-001), los códigos `DUPLICATE_SEQUENCE` y
`OUT_OF_ORDER_SEQUENCE`, y la operación `InitProducerId`, que el controlador
ya atiende con un contador replicado por Raft, idempotente por `request_id`.
Faltaban la regla de la líder y el productor que numera sus lotes.

## Decisión

1. **Secuencias.** Como en Kafka, `baseSequence` es la secuencia del primer
   registro del lote: cada partición cuenta los registros de un productor
   desde 0, y el lote siguiente empieza donde terminó el anterior. Después de
   `2^31 − 1` vuelve a 0.
2. **Regla de la líder.** Por cada productor y partición, la líder recuerda
   sus últimos **5** lotes (secuencias primera y última, offsets) y su época.
   Ante un lote con identidad:
   - si sus secuencias primera y última coinciden con uno de esos cinco, es un
     reintento: no se escribe y responde `DUPLICATE_SEQUENCE` con el
     `base_offset` del original. Con `ACKS_ALL` responde cuando el original
     está confirmado, como habría respondido al original;
   - si su primera secuencia es la siguiente a la del último, se escribe;
   - si no, `OUT_OF_ORDER_SEQUENCE` sin escribir: un hueco, un lote más
     antiguo que los cinco, uno que solapa a otro o uno de una época
     anterior del productor;
   - un productor sin lotes en la partición, o un lote de una época posterior,
     puede empezar en cualquier secuencia: el log no tiene ningún lote suyo
     que el nuevo pueda repetir.
3. **Dónde vive la tabla.** En el almacenamiento de cada réplica
   (`storage.PartitionLog`), no solo en la líder. La actualiza el escritor
   único con cada lote que escribe, de líder o de seguidora, la recorta al
   truncar y la reconstruye `Open` con la lectura de cabeceras que ya hace
   para el índice y la caché de épocas. La comprobación y la escritura son
   una sola operación del escritor, así que dos reintentos simultáneos no
   pueden escribir los dos, y el resultado no depende de si quien llama sigue
   esperando.
4. **Productor.** Con `ProducerConfig.Idempotent`, `pkg/client` pide una
   identidad la primera vez que la necesita y numera los lotes de cada
   partición. Un lote con resultado desconocido se reintenta con la misma
   secuencia hasta `DeliveryTimeout`, y `DUPLICATE_SEQUENCE` es un éxito con
   el offset original. Si un lote termina sin escribirse seguro, su secuencia
   se devuelve. Si termina sin saberse, o la líder responde
   `OUT_OF_ORDER_SEQUENCE`, esa partición pasa a una identidad nueva y
   empieza en 0, porque el lote siguiente no podría distinguirse de él.
5. **`bitacorad` da identidades por defecto.** `--producer-ids=false` lo hace
   responder `UNIMPLEMENTED`, como una implementación del perfil básico; así
   lo arranca `make contract-native`.

## Alternativas consideradas

- **Tabla solo en la líder, reconstruida al pasar a líder** (lo que proponía
  la historia). Cada elección tendría que leer las cabeceras de todo el log
  antes de aceptar escrituras con identidad, y ese tiempo se sumaría a la
  indisponibilidad que mide la campaña. Llevarla en todas las réplicas cuesta
  lo mismo por escritura y no añade nada al cambio de líder.
- **Guardar la tabla en un archivo**, como las instantáneas de Kafka. Evita
  leer las cabeceras al abrir, pero `Open` ya las lee, y un archivo más puede
  quedar desfasado del log tras una caída.
- **Responder al duplicado en el acto.** Con `ACKS_ALL`, el productor daría
  por confirmado un lote que la líder aún podría perder.
- **Exigir secuencia 0 a un productor desconocido.** Un productor cuyos lotes
  se perdieron sin confirmarse (con `ACKS_LEADER`) quedaría bloqueado para
  siempre en esa partición.
- **Deduplicar por `request_id` del `Produce`.** El contrato no lo tiene, y
  una tabla por petición crece con las escrituras, no con los productores.

## Consecuencias y límites

- Un reintento de cualquiera de los cinco últimos lotes de un productor no se
  escribe dos veces, tampoco tras un cambio de líder: la líder nueva tenía en
  su log lo que copió de la anterior. El productor de `pkg/client` tiene como
  mucho un lote en vuelo por partición, así que la ventana le sobra.
- **Lo que no cubre.** Un lote que solo tenía la líder antigua, que se pierde
  al truncarse, se escribe en la nueva cuando llega el reintento: es lo
  correcto, porque nadie lo tenía. Un lote que el productor reenvía después
  de que la partición pasara a otra identidad se escribe otra vez: por eso,
  tras un resultado desconocido, ese lote se da por indeterminado y no se
  reenvía.
- **La tabla no olvida productores.** Crece con el número de identidades que
  han escrito en la partición, no con los lotes; cada productor nuevo pide
  una identidad nueva. Una caducidad, como la de Kafka, queda fuera de
  alcance.
- La época del productor es siempre 0, porque `InitProducerId` da una
  identidad nueva en cada petición. La regla de épocas existe para un
  productor que la suba.
- Un cliente sin identidad (el cliente mínimo, la CLI, `loadgen` sin la
  opción) sigue como antes: reintentar puede duplicar.

## Verificación

- `internal/storage/producers_test.go`: reintento del último lote y de uno
  anterior; hueco, solape, otra longitud y época anterior; productor nuevo
  desde cualquier secuencia; identidad con época o secuencia negativas; solo
  los cinco últimos; la vuelta después de `2^31 − 1`; 32 reintentos
  simultáneos escriben uno; una seguidora que pasa a líder reconoce los lotes
  que copió; reabrir el log con varios segmentos; truncar olvida los lotes
  borrados.
- `internal/replica` e `internal/server`: con `ACKS_ALL`, el reintento de un
  lote sin confirmar espera a la confirmación y, si la réplica deja de ser la
  líder, es indeterminado; los códigos en la respuesta gRPC.
- `pkg/client`: respuestas perdidas tras escribir, reintentadas con la misma
  secuencia y cada registro una vez; secuencias por registros y por
  partición; secuencia devuelta tras un rechazo; identidad nueva tras un
  resultado desconocido o `OUT_OF_ORDER_SEQUENCE`, sin afectar a las demás
  particiones; sin `InitProducerId`, la entrega falla sin enviar nada.
- `contracttest/`: comprobación 7 y `InitProducerId` en el perfil completo.
- `tests/faults/idempotence_test.go`: cinco procesos; la líder escribe un lote
  y su respuesta se pierde en la red, la líder pasa a otra réplica, la nueva
  responde `DUPLICATE_SEQUENCE` y la partición tiene cada registro una vez.

## Trazabilidad

- Contrato: «Versión», «Perfiles», «Identidad de productor» y «Conformidad».
- Código: `internal/storage/producers.go` y `partition_log.go`,
  `internal/replica/partition.go`, `internal/server/log.go`,
  `pkg/client/idempotence.go` y `producer.go`, `cmd/bitacorad`.
- Relacionados: ADR-001 (formato de lote), ADR-008 (`request_id` en
  `CreateTopic`), ADR-017 (época de líder).
