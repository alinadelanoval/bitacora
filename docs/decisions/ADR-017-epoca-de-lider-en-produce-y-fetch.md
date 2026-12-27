# ADR-017: época de líder en `Produce` y `Fetch`

- **Estado:** propuesta
- **Fecha:** 2026-12-22
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, I-03, I-04, AI-05, BIT-63

## Contexto

Cada cambio de líder sube la época de la partición (ADR-014), y `GetMetadata`
la anuncia en `PartitionMetadata.leader_epoch`. Pero un nodo deja de atender
como líder solo cuando aplica el `LeaderChange`, y hasta entonces seguía
aceptando escrituras de cualquiera: lo vimos en la prueba de procesos del
productor, que tenía que esperar a que el líder antiguo registrara su cambio
de rol para no escribir en él. Lo mismo pasa al revés: un cliente con
metadatos atrasados no se entera de que habla con una líder vieja mientras
esta siga creyéndose líder.

`ProduceRequest` ya tenía un campo `leader_epoch` que nadie comprobaba.
`FetchRequest` no tenía ninguno, así que una lectura no podía detectar una
líder atrasada.

## Decisión

1. **Regla.** Una líder en la época `E` que recibe una petición con
   `leader_epoch = e`:

   | `e` | Respuesta |
   |---|---|
   | `e = E` | Se atiende |
   | `0 < e < E` | `ERROR_CODE_FENCED_LEADER_EPOCH`: el cliente tiene metadatos atrasados |
   | `e > E` | `ERROR_CODE_NOT_LEADER`: hay una líder posterior que este nodo aún no conoce |
   | `e ≤ 0` | Se atiende sin comprobar: el cliente no envió época |

   El rechazo llega antes de escribir o leer nada. Los temas nacen en la
   época 1, así que 0, el valor por defecto de proto3, significa «no enviada»,
   igual que −1.
2. **Contrato 1.2 (propuesta).** `FetchRequest` gana el campo
   `int32 leader_epoch = 6`, con la misma regla. Es un campo nuevo: un cliente
   1.0 no lo envía (vale 0) y no se comprueba. `buf breaking` contra la
   etiqueta `contract-v1.0` lo acepta.
3. **Clientes.** El productor y el consumidor de `pkg/client` guardan la época
   de cada partición con su líder y la envían en cada petición. Ante
   `FENCED_LEADER_EPOCH` hacen lo mismo que ante `NOT_LEADER`: olvidan los
   metadatos del tema, los piden de nuevo y reintentan tras el retroceso,
   dentro del presupuesto de reintentos en el productor.

## Alternativas consideradas

- **Comprobar solo `Produce`.** No cambia el contrato, pero un consumidor con
  metadatos al día podría seguir leyendo de una líder antigua, y una lectura
  desde una líder antigua puede no ver lo confirmado después del cambio.
- **Comprobar también la época 0.** Rompería a los clientes 1.0, al cliente
  mínimo y al prototipo, que anuncia siempre la época 0.
- **Que la líder antigua consulte al controlador antes de cada petición.**
  Añadiría un viaje por petición y seguiría teniendo una ventana entre la
  consulta y la respuesta.

## Consecuencias y límites

- Un cliente con la época al día no escribe ni lee en una líder que todavía
  no ha aplicado su cambio de rol: recibe `NOT_LEADER` y reintenta.
- **La ventana no desaparece del todo.** Si el cliente y la líder antigua van
  igual de atrasados, la petición se atiende. Con `ACKS_ALL`, esa escritura no
  puede confirmarse: la líder nueva estaba en el ISR de la antigua y ya no
  copia de ella, así que el high watermark de la antigua no la cubre. Vence
  con `REQUEST_TIMED_OUT`, y el truncamiento por época (BIT-64) la borra
  cuando la antigua vuelve como seguidora. Con `ACKS_LEADER` puede perderse, como
  ya admite ese nivel de confirmación. Una lectura en esa ventana solo ve lo
  que la líder antigua tenía confirmado, que nunca es falso, aunque puede
  estar atrasado.
- Un cliente que no envía época (el cliente mínimo, la CLI y `loadgen`, que
  mide justamente lo que ve un cliente sin protección) no gana nada con esta
  regla.

## Verificación

- `internal/server`: la regla en `Produce`, con los tres niveles de `acks`, y
  en `Fetch`, sin escribir ni devolver registros al rechazar; el cliente
  mínimo sin época sigue funcionando.
- `pkg/client`: con la época subida y la misma líder, el productor y el
  consumidor reciben `FENCED_LEADER_EPOCH`, refrescan y siguen con la época
  nueva; sin épocas anunciadas, el productor envía 0.
- `tests/faults/epoch_test.go`: cinco procesos `bitacorad`, la regla antes y
  después de un `ElectLeader`, en la líder nueva y en la antigua, y ningún
  registro de una petición rechazada en el log.

## Trazabilidad

- Contrato: «Versión», «Operaciones» y «Época de líder».
- Código: `internal/replica/partition.go` (`CheckLeaderEpoch`),
  `internal/server/log.go`, `pkg/client/metadata.go`, `producer.go` y
  `consumer.go`.
- Relacionados: ADR-010 (nodos en `GetMetadata`), ADR-014 (elección de líder
  al cercar).
