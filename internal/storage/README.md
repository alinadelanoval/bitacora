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
- `TruncateTo`, que nunca borra por debajo del high watermark;
- errores que se traducen a los `ErrorCode` del contrato: `ErrOffsetOutOfRange`,
  `record.ErrCorrupt` y `record.ErrInvalid`.

## Implementación

- `segment.go`: un archivo de solo añadir, nombrado con su offset base en 20
  dígitos (`00000000000000000000.log`). Publica su tamaño después de cada
  escritura; si una escritura falla, devuelve el archivo a su tamaño anterior.
  Cada lote que se lee se valida (longitud, versión y CRC-32C).
- `partition_log.go`: `PartitionLog`. Un único escritor por partición, una
  goroutine con una cola acotada (1024 por defecto): asigna los offsets,
  escribe y publica el LEO con `atomic.Int64`. Los lectores no toman
  cerrojos. Con `SyncEachAppend`, hace `fsync` tras cada lote.

## Alcance actual

Un solo segmento, búsqueda lineal en `Read` y sin reabrir una carpeta con
datos (`Open` lo rechaza con `ErrRecoveryNotImplemented`). Lo siguiente llega
sin cambiar la interfaz: el índice disperso que hace logarítmica la búsqueda
(BIT-21), la recuperación tras una caída (BIT-22) y la rotación de segmentos
(BIT-23).
