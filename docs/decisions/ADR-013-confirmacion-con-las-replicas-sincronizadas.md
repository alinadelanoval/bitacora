# ADR-013: confirmación con las réplicas sincronizadas

- **Estado:** aceptada
- **Fecha:** 2026-12-21
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, RNF-02, I-03, AI-03, AI-04, BIT-61

## Contexto

Las seguidoras copian el log de su líder (ADR-012), pero la líder daba un lote
por confirmado en cuanto lo escribía. Si caía antes de que lo copiaran, se
perdía un registro al que se había respondido «correcto» con `ACKS_ALL` y que
los consumidores podían haber leído.

Hay que decidir cuándo queda confirmado un lote, quién lo decide, cómo espera
`Produce` y qué se responde cuando no se puede confirmar.

## Decisión

1. **Regla.** Un lote queda confirmado cuando lo tienen todas las réplicas del
   ISR, el conjunto de réplicas sincronizadas que da la imagen de metadatos.
   El high watermark es el menor LEO de ese conjunto, y los consumidores leen
   hasta él.
2. **Quién lo mueve.** Solo la réplica líder. Lo recalcula al escribir, cuando
   una seguidora pide datos y cuando cambia el ISR. El LEO de una seguidora es
   el offset desde el que pide. Mientras una réplica del ISR no haya pedido
   nada en la época vigente, el high watermark no avanza.
3. **Espera.** Con `ACKS_ALL`, `Produce` escribe y espera al aviso
   `HighWatermarkAdvanced` del log hasta que el high watermark cubre el lote.
   Con `ACKS_LEADER` y `ACKS_NONE` no espera; el registro se ve cuando el high
   watermark lo alcanza.
4. **Mínimo.** `bitacorad --min-insync-replicas` (2 por defecto) es cuántas
   réplicas debe tener el ISR para aceptar una escritura con `ACKS_ALL`. Se
   aplica sin excepciones: un tema con una sola réplica la rechaza. Con el ISR
   por debajo del mínimo tampoco avanza el high watermark, así que
   «confirmado» significa siempre ese número de copias, también para quien
   escribió con `ACKS_LEADER` y para quien lee. Un tema con menos réplicas que
   el mínimo confirma cuando lo tienen todas las suyas.
5. **Respuestas.** ISR por debajo del mínimo antes de escribir:
   `NOT_ENOUGH_REPLICAS`, sin efecto. Una vez escrito, si vence el plazo o si
   la réplica deja de ser la líder: `REQUEST_TIMED_OUT`, porque el lote puede
   acabar confirmado o no. Si el ISR baja del mínimo mientras se espera, la
   espera sigue: puede recuperarse dentro del plazo.
6. **Fin de una época.** Al cambiar el papel o la época, la réplica líder
   anterior se retira: espera a las escrituras en marcha, rechaza las
   siguientes, despierta a quien esperaba y deja de mover el high watermark.
7. **Copia en disco.** El high watermark se guarda cada 5 s, además de al
   cerrar.

## Alternativas consideradas

- **Mayoría de réplicas** (como el log de metadatos): no espera a la más lenta,
  pero para tolerar una caída necesita tres copias donde el ISR necesita dos.
- **Una cola de esperas ordenada por offset,** con un canal por petición:
  despierta solo a quien ya está confirmado. Con el aviso compartido despiertan
  todas las peticiones en cada avance y cada una comprueba su offset; es más
  sencillo y reutiliza lo que ya usa `Fetch`.
- **Mínimo por tema,** como parámetro de `CreateTopic`: exige cambiar el
  contrato y el comando de metadatos.
- **Reducir el mínimo al factor de replicación** cuando el tema tiene menos
  réplicas: `ACKS_ALL` significaría una sola copia sin que el cliente lo sepa.
- **Dejar avanzar el high watermark con el ISR por debajo del mínimo:** los
  consumidores seguirían viendo lo que se escribe con `ACKS_LEADER`, pero
  leerían registros con una sola copia.
- **Responder `NOT_ENOUGH_REPLICAS` también después de escribir:** es ambiguo,
  porque el cliente no puede saber si la escritura tuvo efecto.

## Consecuencias y límites

- Una réplica del ISR caída o congelada detiene las confirmaciones hasta que
  sale del ISR. Todavía nadie la saca: entretanto, `ACKS_ALL` responde
  `REQUEST_TIMED_OUT` y los consumidores no ven registros nuevos.
- La seguidora que era líder puede tener registros que la líder nueva no tiene.
  Hasta que exista el truncamiento por época, su petición puede contar un
  offset que corresponde a otros registros.
- Tras un reinicio, el high watermark puede ser hasta 5 s más antiguo. Nunca
  supera el real y se recupera al llegar las peticiones de las seguidoras.
  Si la líder vuelve antes de que el controlador la retire, conserva la época
  y el retroceso se ve dentro de ella: el checker lo cuenta aparte, y solo es
  una violación si el valor no se recupera.
- `HWCheckpointInterval` hace un `fsync` por partición y vuelta, solo si el
  valor ha cambiado.

## Verificación

- `internal/replica/isr_test.go`: el high watermark es el menor LEO del ISR;
  la espera termina al copiar la réplica que falta, al vencer el plazo y al
  retirarse la líder; con el ISR por debajo del mínimo no se confirma nada; una
  petición rechazada no cuenta.
- `TestHighWatermarkCheckpoint_WhileOpen_SavedPeriodically`.
- `TestISRProcesses_FollowerStopped_NothingConfirmedUntilItCopies`: con cinco
  procesos y tres réplicas, una seguidora congelada con `SIGSTOP` impide
  confirmar; los consumidores no ven lo pendiente y, al reanudarla, se confirma
  todo.

## Trazabilidad

- Contrato: `docs/contract.md`, «Escritura» y «Resultado indeterminado».
- Código: `internal/replica/partition.go`, `internal/replica/followers.go`,
  `internal/replica/local.go`, `internal/server/log.go`,
  `internal/storage/partition_log.go`.
- Decisiones relacionadas: ADR-012 (copia de las seguidoras).
