# ADR-018: ISR dinámico decidido por la líder

- **Estado:** propuesta
- **Fecha:** 2026-12-22
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, I-03, BIT-62

## Contexto

Con el ADR-013, una escritura con `ACKS_ALL` se confirma cuando la tienen
todas las réplicas del ISR. Hasta ahora el ISR solo cambiaba cuando el
controlador cercaba a un nodo (ADR-014), es decir, cuando el nodo dejaba de
enviar heartbeats durante 6 s. Un nodo que sigue vivo pero no copia (una
pausa larga, un disco lento, una red saturada hacia su líder) seguía en el
ISR indefinidamente y detenía todas las confirmaciones de la partición. Y un
nodo que volvía tras un cercado no regresaba nunca al ISR.

Solo la líder sabe si una seguidora está al día: es quien recibe sus
`ReplicaFetch` y anota `followerLEO` y `lastCaughtUp`.

## Decisión

1. **Decide la líder, aplica el controlador.** Cada líder calcula el ISR que
   debería tener y, si difiere del que tiene, lo pide al controlador activo
   con `Controller.AlterPartition`, con su identificador y las épocas de líder
   y de partición de la imagen sobre la que decidió. El controlador lo aplica
   por Raft como un `IsrChange` solo si quien lo pide es la líder actual y las
   dos épocas son las vigentes; entonces sube la época de partición. El ISR
   nuevo llega a la líder con la imagen siguiente, nunca antes.
2. **Salida.** Una seguidora del ISR sale si lleva más de
   `replica.lag.time.max` sin estar al día (`--replica-lag-time-max`, 10 s por
   defecto). Una que no ha pedido nada en esta época cuenta desde la primera
   revisión; una readmitida, desde que volvió, para que no salga en la
   revisión siguiente por un `lastCaughtUp` antiguo. La líder no sale nunca.
3. **Vuelta.** Una réplica fuera del ISR vuelve cuando ha pedido en esta época
   desde un offset que alcanza el high watermark y el comienzo de la época (el
   LEO de la líder al empezarla). Con lo primero tiene todo lo confirmado; con
   lo segundo, nada de una historia anterior que esta líder no tenga, que el
   high watermark por sí solo no garantiza justo después de un cambio de
   líder.
4. **Cuándo.** Cada nodo revisa sus particiones líderes cada medio plazo,
   como Kafka, y además en cuanto una réplica fuera del ISR se pone al día,
   para no hacerla esperar a la revisión. Una petición rechazada o sin
   respuesta se repite tras 1 s si la imagen no ha cambiado.

## Alternativas consideradas

- **Que el controlador decida con los heartbeats.** No sabe si un nodo vivo
  está copiando cada partición: los heartbeats son por nodo, no por partición.
- **Que la líder aplique el ISR nuevo sin esperar a Raft.** Sacaría antes a la
  réplica lenta, pero si la líder cae, la siguiente se elige con el ISR de los
  metadatos: una réplica que la líder ya no esperaba podría ser elegida sin
  tener lo confirmado.
- **Readmitir con solo el high watermark.** Justo después de un cambio de
  líder, el high watermark puede estar por debajo del comienzo de la época, y
  una réplica con registros de la líder anterior que la nueva no tiene
  volvería al ISR.

## Consecuencias y límites

- Una seguidora lenta detiene las confirmaciones como mucho
  `replica.lag.time.max` y medio plazo de revisión; después, las escrituras con
  `ACKS_ALL` siguen mientras el ISR tenga `min.insync.replicas` réplicas.
- Con el ISR por debajo del mínimo, `ACKS_ALL` responde
  `NOT_ENOUGH_REPLICAS`, como ya hacía: sacar a una réplica no rebaja la
  durabilidad prometida.
- Un nodo cercado no vuelve al ISR hasta que el controlador le quita el
  cercado (la FSM lo rechaza), aunque esté al día.
- Si el plazo es mayor que la sesión (6 s), un nodo congelado sale antes por el
  cercado del controlador que por esta regla; las dos llevan al mismo ISR.
- Una seguidora que oscila alrededor del high watermark puede entrar y salir;
  el plazo tras la readmisión limita esa oscilación a una vez por plazo.

## Verificación

- `internal/replica`: la decisión con reloj falso (salida al pasar el plazo,
  la líder nunca sale, vuelta al alcanzar el high watermark y el comienzo de
  la época, plazo completo tras readmitir, nada tras retirarse); el bucle de
  `Local` con un controlador falso que aplica el `IsrChange` (espera a adoptar
  la imagen, readmite con el aviso, pausa entre reintentos); con `Run`, la
  salida pasado el plazo y la vuelta en milisegundos.
- `internal/controller`: salida y vuelta suben la época de partición; se
  rechazan sin escribir la petición de otra líder, una época de líder o de
  partición antigua, y dos peticiones sobre la misma imagen; códigos del RPC.
- `tests/faults/isr_lag_test.go`: cinco procesos `bitacorad` con un plazo de
  1,5 s; una seguidora pausada con `SIGSTOP` sale del ISR antes de que el
  controlador la cerque, las escrituras con `ACKS_ALL` siguen, y al continuar
  vuelve al ISR; la líder y su época no cambian.

## Trazabilidad

- Código: `internal/replica/isr.go`, `internal/controller/isr.go`,
  `Controller.AlterPartition` en `proto/bitacora/controller/v1/controller.proto`.
- Relacionados: ADR-013 (confirmación con el ISR), ADR-014 (elección y salida
  del ISR al cercar).
