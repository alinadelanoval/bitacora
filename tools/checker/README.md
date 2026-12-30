# Checker

Verificador de invariantes sobre el historial de una ejecución. Comprueba las
propiedades de [`docs/requirements.md`](../../docs/requirements.md#invariantes-del-problema)
contra lo que el sistema confirmó y devolvió; no declara garantías que no pueda
verificar.

## Entrada: historial

El productor registra, por cada escritura (NDJSON):

| Campo | Contenido |
|---|---|
| `id` | Identificador lógico único del mensaje |
| `key`, `partition` | Clave y partición |
| `offset` | Offset devuelto por `Produce` |
| `acks` | Nivel de confirmación solicitado |
| `result` | `ok`, `fail` o `indeterminate` (timeout o conexión interrumpida) |
| `ts` | Marca de tiempo local |

Un grupo nuevo realiza la **lectura final** desde el inicio hasta el límite de
visibilidad **después de sanar el fallo**. Los consumidores registran también
las lecturas realizadas durante el experimento y los commits de offsets.

Solo las escrituras `ok` generan obligación. Una escritura `indeterminate` puede
aparecer en el log, a lo sumo una vez.

### Formato

Una línea JSON por evento, con `op`, `ts` (RFC 3339), `topic` y `partition`.
El paquete [`tools/history`](../history/history.go) lo escribe y lo lee, y
rechaza las líneas mal formadas o con campos desconocidos.

| `op` | Campos propios | Significado |
|---|---|---|
| `produce` | `id`, `key`, `acks` (`none`, `leader`, `all`), `result`, `offset` (`-1` si no es `ok`), `error`, `latency_us`, `elapsed_us` | Una escritura y su resultado. El valor del registro es su `id`. `elapsed_us` es el tiempo desde el inicio de la carga con reloj monotónico; `ts`, la hora de pared, puede saltar y no sirve para medir intervalos. |
| `read` | `reader`, `offset`, `value` | Un registro leído. La lectura final usa `reader: "final"`; las lecturas durante el experimento usan otro nombre, por ejemplo `probe`. Las de un miembro de un grupo llevan además `group`, `member` y `elapsed_us`. |
| `acquire`, `release` | `group`, `member`, `member_epoch`, `elapsed_us` | Un miembro empieza o deja de usar una partición. Si muere, o si el coordinador lo expulsa sin que lo sepa, quien escribe el historial anota el `release` en ese momento. |
| `commit` | `group`, `member`, `member_epoch`, `offset`, `result`, `latency_us`, `elapsed_us` | Una confirmación de progreso: `offset` es el siguiente que el grupo debe leer. |
| `reset` | `group`, `offset`, `result`, `elapsed_us` | Un cambio explícito de la posición del grupo. |
| `watermark` | `leader_epoch`, `high_watermark`, `elapsed_us` | El high watermark que declara la líder de la partición. |
| `final_read_done` | `start_offset`, `high_watermark` | La lectura final de la partición llegó a su HW: todo offset de `[start_offset, high_watermark)` tuvo que leerse. |

Reglas que aplica:

- Solo una escritura `ok` con `acks: "all"` genera la obligación de I-03 y
  cuenta como reconocida en I-04. Con `ACKS_LEADER` el lote puede perderse si
  el líder cae antes de replicarlo ([contrato](../../docs/contract.md)).
- I-01 se evalúa cuando un mismo lector relee un offset; I-02, I-03 e I-08
  necesitan la lectura final completa (`final_read_done`). Sin ellas, la
  propiedad queda `not_evaluable`.
- I-06: tras recibir una partición, la primera lectura de un miembro debe empezar
  en el mayor progreso confirmado. Una confirmación `indeterminate`, o en curso
  en ese momento, pudo guardarse o no: se admiten los dos valores. Sin progreso
  confirmado no hay nada que comprobar, porque decide el cliente. Mientras tiene
  la partición, cada lectura debe ser la siguiente a la anterior, y ningún
  progreso confirmado puede ir por delante de lo que ese miembro ha leído.
- I-07: dos periodos de uso de la misma partición por miembros distintos no se
  solapan, y mientras es de un miembro, ningún otro la lee ni avanza su
  progreso.
- AI-04: el high watermark no retrocede mientras no cambia la líder. Una líder
  nueva puede empezar por debajo de la anterior; se cuenta, pero no es violación.
- I-08: el generador mínimo envía cada `id` una sola vez y no reintenta, así que
  un `id` en dos offsets es un segundo efecto del sistema (por ejemplo, un
  reintento interno de Ray). Una escritura `fail` presente en el log también
  viola I-08: el cliente que la reintentase la duplicaría. También un registro
  cuyo valor nadie envió a esa partición, inventado o alterado: por eso la carga
  necesita un tema nuevo.

## Anomalías

| Anomalía | Detecta | Propiedad |
|---|---|---|
| `log_mutation` | Distinto valor para el mismo (partición, offset) en lecturas repetidas | I-01 |
| `offset_gap`, `offset_duplicate` | Huecos o repeticiones de offsets en una partición | I-02 |
| `value_divergence` | Un mismo (partición, offset) con dos valores en lecturas distintas | I-02 |
| `offset_mismatch` | El offset devuelto por `Produce` no es aquel en que se lee el registro | I-02 |
| `lost_write` | Registro `ok` con confirmación durable ausente en la lectura final, o con otro offset o valor | I-03 |
| `divergent_ack` | Dos escrituras reconocidas distintas en el mismo (partición, offset); confirmaciones aceptadas durante una partición por un lado sin autoridad | I-04 |
| `position_lost`, `silent_reset` | Posición confirmada no recuperada tras un reinicio, o sustituida sin una operación explícita | I-06 |
| `skipped_records` | Un miembro lee dejando registros sin leer entre medias | I-06 |
| `nonmonotonic_read` | Un miembro vuelve atrás, o repite, sin haber dejado la partición | I-06 |
| `commit_ahead` | Progreso confirmado por delante de lo que el miembro ha leído | I-06 |
| `dual_owner` | Dos miembros de un grupo usan la misma partición a la vez | I-07 |
| `stale_commit` | Progreso aceptado a un miembro cuando la partición ya es de otro | I-07 |
| `foreign_read` | Un miembro lee una partición que es de otro | I-07 |
| `hw_regression` | El high watermark retrocede con la misma líder y no vuelve a su valor. Si lo recupera, se cuenta en el detalle sin ser una violación: es una líder que se reinició ([ADR-013](../../docs/decisions/ADR-013-confirmacion-con-las-replicas-sincronizadas.md)) | AI-04 |
| `duplicate` | Identificador lógico con más de un registro bajo identidad vigente | I-08 |
| `rejected_write_present` | Escritura con resultado `fail` (el sistema dijo que no tuvo efecto) presente en la lectura final; un reintento del cliente la duplicaría | I-08 |
| `unknown_record` | Registro de la lectura final que ninguna escritura del historial envió | I-08 |
| `unauthorized_effect` | Cambio de estado tras una operación rechazada por rol | I-09 |

I-05 (integridad) no se evalúa con el historial: se comprueba con las pruebas
del almacenamiento (bytes basura, terminación abrupta durante la escritura).

## Salida

Un informe en JSON y en texto con **el estado de cada propiedad**:

- `verified`: comprobada, con el escenario y la ejecución.
- `violated`: con la anomalía, los registros implicados y su ubicación en el historial.
- `not_evaluable`: la propiedad no se decide con este historial; se indica qué prueba la cubre.

Nunca se emite un resultado global sin el desglose. El código de salida es
distinto de cero si alguna propiedad evaluada está `violated`.

```sh
go run ./tools/checker -history history.ndjson -json checker.json
```

Sale con `0` si ninguna propiedad está violada, `1` si alguna lo está y `2` si
el historial no se puede leer. Evalúa I-01, I-02, I-03, I-04, I-06,
I-07, I-08 y AI-04. `testdata/` tiene un historial que cumple cada propiedad de
consumo y otro que la viola.

Las propiedades de arquitectura (`AI-*`) que se verifican con logs de nodos
(por ejemplo, `AI-02`) se comprueban con el mismo informe cuando se aportan
esos logs.
