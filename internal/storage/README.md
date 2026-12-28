# internal/storage

El log local de cada réplica de una partición. Guarda los lotes tal como
llegan por la red (el formato de `internal/record`), asigna los offsets en la
líder y los sirve a consumidores y seguidoras.

## Interfaz

`log.go` define `Log`, la interfaz que usan el gestor de réplicas y los
servicios gRPC. Se fijó al empezar la Fase 2 para que las dos cadenas avancen
en paralelo con implementaciones falsas:

- tres posiciones, con `LogStartOffset ≤ HighWatermark ≤ LogEndOffset`;
- `AppendAsLeader` (asigna offsets y época) y `AppendAsFollower` (lotes ya
  numerados, que deben ser contiguos);
- `Read` hasta el high watermark (`ReadCommitted`, consumidores) o hasta el
  LEO (`ReadUncommitted`, seguidoras), siempre con lotes completos y al menos
  uno aunque supere `maxBytes`;
- `SetHighWatermark`, que nunca retrocede ni pasa del LEO;
- `HighWatermarkAdvanced`, un canal que se cierra la próxima vez que avanza
  el high watermark (o al cerrar el log), para que un `Fetch` espere datos
  nuevos sin sondear. Cada avance cierra el canal vigente y publica otro, con
  `atomic.Pointer` y `CompareAndSwap`: quien lo retira es el único que lo
  cierra, y los lectores no toman cerrojos;
- `TruncateTo`, que nunca borra por debajo del high watermark;
- `LatestEpoch` y `EndOffsetForEpoch`, la caché de épocas (ver abajo);
- en `AppendAsLeader`, la regla de los lotes con identidad de productor (ver
  «Productores» abajo);
- errores que se traducen a los `ErrorCode` del contrato: `ErrOffsetOutOfRange`,
  `record.ErrCorrupt`, `record.ErrInvalid`, `ErrDuplicateSequence` y
  `ErrOutOfOrderSequence`.

## Implementación

- `segment.go`: un archivo de solo añadir, nombrado con su offset base en 20
  dígitos (`00000000000000000000.log`). Publica su tamaño después de cada
  escritura; si una escritura falla, devuelve el archivo a su tamaño anterior.
  Cada lote que se lee se valida (longitud, versión y CRC-32C).
- `index.go`: el índice disperso de cada segmento, una entrada (offset
  relativo, posición) cada `IndexIntervalBytes` de lotes como mínimo (4096
  por defecto). Vive en memoria, publicado con `atomic.Pointer`, y se copia en
  `00000000000000000000.index` para la recuperación.
- `partition_log.go`: `PartitionLog`. Un único escritor por partición, una
  goroutine con una cola acotada (1024 por defecto): asigna los offsets,
  escribe, indexa y publica el LEO con `atomic.Int64`. Los lectores no toman
  cerrojos. Con `SyncEachAppend`, hace `fsync` tras cada lote.

Encontrar un offset es una búsqueda binaria en la lista de segmentos
(ordenada por offset base) y otra en el índice del segmento; desde la entrada
encontrada se leen como mucho ~4 KB de cabeceras hasta el lote. `Read`
devuelve los lotes como bytes, sin decodificar sus registros.

## Recuperación

`Open` reabre una carpeta con datos. Recorre los segmentos en orden de offset
base y comprueba que cada uno empiece donde termina el anterior. El activo, el
único que pudo quedar a medias, se recorre lote a lote comprobando longitud,
versión, CRC-32C y que los offsets sigan siendo contiguos; el archivo se trunca
en el primer lote que no lo cumpla o esté incompleto, así que lo que quedó a
medio escribir nunca se entrega como válido. El índice se reconstruye en el
mismo recorrido y el archivo `.index` se reescribe de una vez.

El high watermark se guarda en `hw-checkpoint` (archivo temporal, `fsync` y
`rename`) cada `HWCheckpointInterval` (5 s por defecto) si ha cambiado, y al
cerrar; se recupera al abrir, sin pasar del LEO. Tras una caída
vale el último guardado, que nunca supera el real.

Cada lote se escribe con una sola llamada `pwrite`. Un lote a medias lo puede
dejar una caída de la máquina y, según el sistema de archivos, también un
`SIGKILL`. Lo cubren las pruebas que cortan un lote en cada byte posible.

## Caché de épocas

`epochs.go` guarda, para cada época de líder que hay en el log, el offset de
su primer lote: una entrada nueva cada vez que un lote (de la líder o copiado
por una seguidora) trae una época mayor que la última. Los lotes sin época
(negativa) no cuentan. `TruncateTo` quita las épocas que empiezan en el corte
o después.

`EndOffsetForEpoch(e)` responde dónde termina la época `e` en este log: la
mayor época que no pasa de `e` y el offset donde empieza la siguiente, o el
LEO si es la última. Una seguidora que vuelve se lo pregunta a la líder con
su última época y trunca ahí: así borra solo lo que la líder no tiene, y no
lo que haya entre un high watermark guardado antiguo y lo realmente
confirmado.

La lista se publica como copia nueva con `atomic.Pointer`, y solo la cambia
el escritor. El escritor anota una época nueva antes de mover el LEO, y lo
baja antes de quitar épocas al truncar; `EndOffsetForEpoch` lee la lista, el
LEO y otra vez la lista, y repite si cambió, así que su respuesta es siempre
coherente sin tomar cerrojos.

No hay archivo propio: `Open` ya lee la cabecera de cada lote para el índice,
y la caché se reconstruye en ese mismo recorrido, de modo que coincide
siempre con lo que hay en disco, también tras truncar un lote a medias.

## Productores

`producers.go` guarda, por cada productor con identidad que ha escrito en el
log, la época de sus lotes y los 5 últimos (`ProducerWindow`): secuencias
primera y última y offsets. Lo actualiza el escritor con cada lote escrito,
de la líder o copiado por una seguidora, y `TruncateTo` olvida los lotes
borrados; un productor sin lotes recordados sale de la tabla. Igual que la
caché de épocas, no tiene archivo: `Open` la reconstruye al leer las
cabeceras.

`AppendAsLeader` compara cada lote con identidad con la tabla en el mismo
paso del escritor que lo escribe (contrato, «Identidad de productor»;
ADR-019):

- si repite uno de los 5 últimos, no lo escribe y devuelve el offset base del
  original con `ErrDuplicateSequence`;
- si su secuencia no es la siguiente, `ErrOutOfOrderSequence` sin escribir;
- un productor desconocido, o una época posterior, empieza en cualquier
  secuencia.

Como la comprobación y la escritura son una sola operación del escritor, dos
reintentos simultáneos del mismo lote no se escriben los dos, aunque quien
llama deje de esperar. Y como la tabla la llevan también las seguidoras, una
réplica que pasa a líder reconoce desde el primer momento los reintentos de
los lotes que copió.

## Rotación

El escritor empieza un segmento nuevo, con base en el LEO, cuando el siguiente
lote no cabe en el activo (`SegmentBytes`, 64 MB por defecto) o cuando el
activo ha cumplido `SegmentAge` (24 h por defecto, contada desde que se creó o
se abrió). La comprobación se hace antes de escribir cada lote, así que un
lote nunca se parte entre dos segmentos; uno mayor que `SegmentBytes` ocupa él
solo un segmento. Antes de publicar el nuevo, el activo se cierra con `fsync`:
la recuperación confía en que un segmento inactivo está completo en disco.

La lista de segmentos se publica como una copia nueva con `atomic.Pointer`, de
modo que un lector que ya tenía la anterior la termina de recorrer sin
cerrojos, y una lectura cruza de un segmento al siguiente sin que el
consumidor lo note.

Un `TruncateTo` que cae en un segmento anterior al activo borra los
posteriores, del último hacia atrás, para que una caída a mitad deje siempre
un prefijo coherente. Sus descriptores siguen abiertos hasta `Close`, por si
un lector los está usando.

## Alcance actual

Los segmentos no se borran por antigüedad ni por tamaño total: la retención
queda para más adelante, sin cambiar la interfaz.
