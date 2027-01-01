# LoadGen

Generador de cargas repetibles para la campaña y la comparación de la Fase 3.
Los mismos workloads se ejecutan contra el prototipo Ray y la versión Go.

- **Definiciones de carga** versionadas en `workloads/` (por ejemplo, escritura
  intensiva con una partición y RF=3, lectura intensiva, clave caliente).
- Cada ejecución registra workload, duración, concurrencia, configuración y
  versión.
- Las mediciones de rendimiento se mantienen separadas de las pruebas de
  corrección.

## Versión mínima (BIT-16)

```sh
go run ./tools/loadgen -endpoint 127.0.0.1:50051 -workload tools/loadgen/workloads/w5.json \
    -history history.ndjson -summary summary.json [-acks leader] [-duration 60] [-final-delay 5s]
go run ./tools/checker -history history.ndjson -json checker.json
```

- **`W5`** ([`workloads/w5.json`](workloads/w5.json)): escritura intensiva, un
  tema de 1 partición con RF=3, un registro por lote y `acks` configurable.
- **Escritores sin reintentos.** Cada escritura lleva un `id` nuevo, que es
  también la clave y el valor del registro, y se envía una sola vez. El
  resultado sigue el contrato: `REQUEST_TIMED_OUT` o un fallo del canal son
  `indeterminate`; cualquier otro `ErrorCode` es `fail`, y también el rechazo
  por sobrecarga (estado gRPC `RESOURCE_EXHAUSTED`), que el nodo da antes de
  escribir nada. Tras un error, el
  escritor espera 50 ms y sigue con otro `id`. Así una repetición en el log es
  un efecto del sistema, no del cliente (I-08).
- **Clúster nativo.** `-endpoint` admite varios nodos separados por comas. Cada
  operación va a la líder de su partición, que se descubre con `GetMetadata`; si
  las respuestas difieren, gana la de mayor época de líder. Ante un error se
  olvida a la líder y la escritura **siguiente** vuelve a preguntar. Si no se
  conoce ninguna, la escritura no se envía y cuenta como `fail` (`NO_LEADER`).
- **`-via anunciada=real,…`** conecta con la dirección `real` cuando un nodo
  anuncia la otra. Sirve para poner intermediarios de red entre la carga y los
  nodos.
- **Autenticación.** Con `BITACORA_TOKEN_PRODUCER`, `BITACORA_TOKEN_CONSUMER` y
  `BITACORA_TOKEN_ADMIN`, las mismas variables que `contracttest/`, cada llamada
  lleva el token del rol que puede hacerla. `./bit load` las pone solo.
- **Lector `probe`.** Cada `probe_interval_ms` lee lo escrito desde su pasada
  anterior y vuelve a leer los `probe_window` offsets anteriores. Los registros
  cercanos a un fallo se leen antes y después de él (I-01).
- **Lectura final.** Al terminar la carga (y tras `-final-delay`), lee cada
  partición desde `EARLIEST` hasta el HW de `LATEST`. Solo escribe sus
  registros y `final_read_done` si la lectura se completa; ante un error la
  repite entera hasta `-final-timeout`. Si la implementación no tiene
  `ListOffsets`, lee desde el offset 0 hasta el HW que da `Fetch`; es correcto
  mientras no se borre el principio del log.
- **Resumen.** Escrituras por resultado y por error, throughput de escrituras
  `ok` y latencia p50/p95/p99/máx de las `ok` (percentil por rango más cercano),
  con la carga efectiva, el endpoint y el commit.

Sale con `0` si la lectura final se completa, `1` si no (el Checker no podrá
evaluar I-02, I-03 ni I-08) y `2` si la configuración o el arranque fallan.

## Productor idempotente, consumidores en grupo y high watermark

Tres opciones de la carga, para los experimentos de reintentos y de consumo.
Una carga sin ellas se comporta como antes.

- **`idempotent: true`.** Los escritores publican con el productor idempotente
  de `pkg/client` (`ProducerConfig.Idempotent`): un lote de resultado
  desconocido se reintenta con la misma secuencia hasta tres veces
  `timeout_ms`, y la líder descarta la copia (`DUPLICATE_SEQUENCE`). Cada `id`
  sigue siendo una escritura en el historial, con el resultado final: `ok` con
  su offset, `indeterminate` si ningún intento llegó a saberlo y `fail` si
  ninguno la escribió. Así, un `id` en dos offsets es un duplicado que el
  productor idempotente no evitó (I-08 con reintentos, F8 y F9).
- **`consumers: N`.** N miembros (`lg-1`, `lg-2`…) de un grupo (`consumer_group`,
  por defecto `loadgen-<topic>`) leen el tema mientras escriben los escritores,
  y un segundo más. Usan `GroupConsumer` con confirmación automática cada
  500 ms y anotan, con su `GroupObserver`, cada `acquire` (con la posición de
  inicio), `release`, `read` y `commit` (con el resultado: `ok`, `fail` si el
  coordinador lo rechazó, `indeterminate` si no respondió). Es lo que el Checker
  necesita para I-06 (se retoma desde lo confirmado) e I-07 (una partición, un
  miembro a la vez).
- **`churn_ms: M`.** Con al menos dos consumidores, cada M ms sale uno del
  grupo, por turno, y vuelve M ms después (F18). Sale cerrando el consumidor:
  confirma lo leído y suelta sus particiones.
- **High watermark.** Cada pasada del lector `probe` anota también un
  `watermark` con el high watermark que dio la líder y su época de líder, para
  AI-04 (no retrocede con la misma líder).

**`W6-RF4-GRUPO`** ([`workloads/w6-rf4-grupo.json`](workloads/w6-rf4-grupo.json))
usa las tres: 3 particiones con RF=4, cuatro escritores idempotentes y tres
consumidores en grupo.

## Cargas de la campaña

Tres cargas más para los fallos que no cubren W5 y W6:

- **`W7-CONCURRENTES`** ([`workloads/w7-concurrentes.json`](workloads/w7-concurrentes.json)):
  32 escritores sin reintentos sobre un tema de una sola partición con RF=4,
  para ver el orden y la unicidad de los offsets con muchos productores a la
  vez sobre la misma líder.
- **`W8-SOBRECARGA`** ([`workloads/w8-sobrecarga.json`](workloads/w8-sobrecarga.json)):
  128 escritores sin reintentos sobre 3 particiones con plazo de 2 s. Con un
  límite de escrituras pendientes por nodo menor que la concurrencia
  (`--node-args "--max-pending-writes 50"`), parte de las escrituras se rechaza
  como `fail` `RESOURCE_EXHAUSTED`, y el Checker comprueba que ninguna de ellas
  aparece en el log.
- **`W6-RF4-GRUPO-CAIDAS`** ([`workloads/w6-rf4-grupo-caidas.json`](workloads/w6-rf4-grupo-caidas.json)):
  W6-RF4-GRUPO con `consumer_crash_every_s: 10`. Cada 10 s el primer
  consumidor cae como si su proceso muriera (`GroupConsumer.Abort`): no
  confirma lo leído ni sale del grupo, y entra otro con un identificador nuevo
  (`lg-1-r1`, `lg-1-r2`…). Sus particiones se reasignan cuando el coordinador
  da por vencida la sesión, y quien las recibe retoma desde lo último
  confirmado (I-06). El resumen cuenta las caídas en `consumer_crashes`.

- **`W9-RENDIMIENTO`** ([`workloads/w9-rendimiento.json`](workloads/w9-rendimiento.json)):
  12 escritores que envían lotes de 16 registros de 1 KiB a 3 particiones con
  RF=4, para medir RNF-03. `-acks` elige el nivel de confirmación. No tiene
  lector `probe`, así que I-01 y AI-04 quedan `not_evaluable`.

`value_bytes` completa cada valor con relleno hasta ese tamaño; en el historial
se anota solo el `id`, o el valor tal cual si el relleno no llegó entero.
`batch_records` es el número de registros de cada petición. Todos comparten su
resultado y su latencia: el ritmo del resumen cuenta registros, y los
percentiles, peticiones.

Con escritores idempotentes, el resumen incluye `producer_attempts` (llamadas a
`Produce`, reintentos incluidos) y `producer_batches` (lotes distintos). Su
cociente es la amplificación por reintentos (F17).
