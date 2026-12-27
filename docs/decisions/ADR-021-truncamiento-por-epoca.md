# ADR-021: una seguidora trunca por época antes de copiar

- **Estado:** propuesta
- **Fecha:** 2026-12-27
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, I-01, I-04, AI-05, BIT-64

## Contexto

Una líder escribe en su log antes de que lo copien las seguidoras. Si cae o
queda aislada, al volver tiene lotes que nadie más tiene, en offsets donde la
líder nueva ha escrito otros. Tiene que borrarlos antes de copiar.

Hay dos riesgos opuestos:

- **Borrar de menos.** `ReplicaFetch` solo comprueba el offset. Si la líder
  nueva ya ha pasado del LEO de la réplica que vuelve, la petición es válida y
  los dos logs quedan distintos sin que nadie lo note. Además, el offset desde
  el que pide una seguidora cuenta para confirmar.
- **Borrar de más.** El high watermark que guarda una réplica puede estar
  atrasado: truncar ahí borraría registros confirmados.

La líder ya responde dónde termina una época en su log
(`OffsetForLeaderEpoch`). Faltaba decidir qué hace la seguidora con la
respuesta y cuándo es válida.

## Decisión

1. **Cuándo.** Una vez por cada líder y época que sigue, antes de la primera
   `ReplicaFetch`. Si la pregunta falla, no copia: reintenta tras 1 s.
2. **Dónde se corta.** La seguidora pregunta por su última época. La líder
   responde con la mayor de las suyas que no pasa de esa, `e`, y el offset
   donde termina. La seguidora trunca al menor entre ese final y el final de
   `e` en su propio log.
3. **Cuántas veces se pregunta.** Si la seguidora tiene la época `e`, los logs
   coinciden hasta el corte y ha terminado. Si no la tiene, al truncar se ha
   quedado sin las épocas posteriores a `e`, y pregunta por la última que le
   queda. Cada vuelta elimina al menos una época, así que termina.
4. **Quién puede responder.** `OffsetForLeaderEpochRequest` gana
   `current_leader_epoch`, con la regla de ADR-017: solo responde la líder de
   la época que sigue la seguidora. Una líder que aún no ha aplicado su última
   imagen podría truncar su propio log después de responder.
5. **Lo confirmado no se borra.** `TruncateTo` rechaza un corte por debajo del
   high watermark. Si ocurre, la réplica deja de copiar y lo registra.
6. **Sin épocas que comparar** (la líder no tiene ningún lote), trunca a su
   high watermark.

## Alternativas consideradas

- **Truncar al high watermark propio:** no necesita preguntar, pero pierde
  registros confirmados si el valor guardado está atrasado y la réplica llega
  a liderar antes de volver a copiarlos.
- **Una sola pregunta:** basta cuando la seguidora conoce la época que devuelve
  la líder. Con varios cambios de líder seguidos puede no conocerla, y comparar
  finales de épocas distintas deja lotes divergentes.
- **Detectar la divergencia en `ReplicaFetch`,** enviando la época del último
  lote: ahorra el viaje inicial, pero mezcla la reconciliación con la copia y
  obliga a cambiar la respuesta. Con pocos cambios de líder, el viaje no
  importa.
- **Borrar el log y copiarlo entero:** siempre correcto, pero deja a la
  partición con una copia menos mientras dura.
- **No comprobar la época de la líder:** el caso que evita es muy raro, pero
  dejaría dos logs distintos sin ningún error visible.

## Consecuencias y límites

- Una réplica que vuelve acaba con los mismos bytes que su líder.
- Seguir a una líder nueva cuesta al menos una llamada más, que la líder
  responde desde memoria.
- `current_leader_epoch` es un campo nuevo de un servicio interno; 0 significa
  «no enviado» y no se comprueba.
- Si se pierde la parte final del disco de la líder sin que cambie su época,
  este mecanismo no lo repara: solo actúa al empezar a seguir a una líder.
- Una escritura con `ACKS_LEADER`, o una con `ACKS_ALL` que venció sin
  confirmarse, puede desaparecer aquí. Es lo que esos resultados declaran.

## Verificación

- `internal/replica/truncation_test.go`: el corte en nueve combinaciones de
  épocas, entre ellas la que necesita tres preguntas; el rechazo por debajo del
  high watermark; una líder de una época anterior; y cuarenta historias al azar
  de doce cambios de líder, en las que cada seguidora acaba siendo un prefijo de
  su líder y conserva lo confirmado.
- `internal/server`: quién responde según `current_leader_epoch`.
- `tests/faults`: una líder aislada que vuelve al sanar la red y una líder que
  muere y se reinicia. En los dos casos trunca y acaba con los mismos bytes que
  la nueva.

## Trazabilidad

- Código: `internal/replica/fetcher.go`, `internal/server/replication.go`.
- Relacionados: ADR-012 (copia por *pull*), ADR-013 (confirmación), ADR-014
  (elección de líder), ADR-017 (época en las peticiones).
