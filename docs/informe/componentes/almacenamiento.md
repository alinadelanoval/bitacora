# Almacenamiento del log

## Responsabilidad

Guarda en disco el log de cada réplica de una partición: escribe los lotes tal
como llegan, asigna los offsets cuando la réplica es líder y los sirve a
consumidores y seguidoras. Lleva las tres posiciones de la réplica (inicio,
high watermark y final del log) y lo necesario para truncar por época y
reconocer reintentos. No decide qué está confirmado: el high watermark se lo
fija la replicación.

## Ubicación

Paquete `internal/storage`, en el proceso `bitacorad` de cada nodo. Cada
réplica tiene su carpeta en el directorio de datos del nodo, con sus segmentos
(`00000000000000000000.log`, nombrados por su offset base), el índice de cada
uno y el último high watermark guardado (`hw-checkpoint`). El formato del lote
está en `internal/record`
([ADR-001](../../decisions/ADR-001-formato-de-lote-en-el-contrato.md)).

## Entradas y salidas

- **Entradas:** `AppendAsLeader`, un lote de un productor, al que asigna los
  offsets y la época de líder; `AppendAsFollower`, lotes ya numerados que copia
  una seguidora y que deben seguir al último; `SetHighWatermark`, de la
  replicación; `TruncateTo`, al volver una réplica que tiene un final que la
  líder no tiene.
- **Salidas:** el offset base de cada lote escrito; los lotes desde un offset,
  hasta el high watermark para los consumidores y hasta el final del log para
  las seguidoras; `EndOffsetForEpoch`, dónde termina una época en este log; un
  aviso cada vez que sube el high watermark, para que un `Fetch` en espera
  responda sin sondear.

## Estado

| Estado | Dónde | Quién lo cambia |
|---|---|---|
| Segmentos de lotes | Disco, solo se añade al final | El único escritor de la réplica |
| Índice disperso de cada segmento | Memoria, con copia en disco para la recuperación | El escritor |
| Inicio, high watermark y final del log (LEO) | Memoria; el high watermark se guarda cada 5 s si cambió, y al cerrar | El LEO, el escritor; el high watermark, la replicación |
| Primer offset de cada época de líder | Memoria, reconstruida al abrir | El escritor |
| Los 5 últimos lotes de cada productor con identidad | Memoria, reconstruida al abrir | El escritor |

Las dos tablas de memoria no tienen archivo propio: al abrir, el log ya lee la
cabecera de cada lote para el índice, y las reconstruye en el mismo recorrido.
Así coinciden siempre con lo que hay en disco.

## Dependencias y protocolo

No depende de otros componentes: lo usan el servidor, para `Produce` y `Fetch`,
y la replicación, para copiar, fijar el high watermark y truncar. Son llamadas
dentro del proceso, sin red.

Cada réplica tiene un solo escritor, una goroutine con una cola de 1024
escrituras. Asigna los offsets, escribe el lote con una sola llamada al
sistema, actualiza el índice y las tablas, y publica el nuevo LEO. Los lectores
no toman cerrojos: leen el LEO y el high watermark publicados, y como el
segmento solo crece, nunca ven un lote a medias. Con la cola llena, una
escritura espera hasta que vence su plazo.

## Cómo decide

- **Dónde cae un offset.** Una búsqueda binaria en la lista de segmentos y otra
  en el índice del segmento. Desde la entrada encontrada se leen como mucho unos
  4 KB de cabeceras hasta el lote.
- **Cuándo empieza un segmento nuevo.** Antes de escribir, si el lote no cabe
  en el activo (64 MB) o el activo tiene 24 h. Un lote nunca se parte entre dos
  segmentos.
- **Un lote con identidad de productor.** Lo compara con los 5 últimos de ese
  productor en el mismo paso en que lo escribiría: si repite uno, no lo escribe
  y devuelve el offset del original (`DUPLICATE_SEQUENCE`); si su secuencia no
  es la siguiente, no lo escribe (`OUT_OF_ORDER_SEQUENCE`). La regla está en la
  ficha del [productor](productor.md).
- **Hasta dónde trunca.** Hasta el offset que le dice la replicación, nunca por
  debajo del high watermark: lo confirmado no se borra
  ([ADR-021](../../decisions/ADR-021-truncamiento-por-epoca.md)).

## Por qué este diseño

El lote viaja y se guarda en el mismo formato binario, con su CRC-32C. El nodo
valida la cabecera y escribe los bytes sin decodificar los registros, y la
lectura devuelve esos mismos bytes. Un registro por mensaje Protobuf habría
obligado a reempaquetar cada escritura y a separar el formato de la red del de
disco ([ADR-001](../../decisions/ADR-001-formato-de-lote-en-el-contrato.md)).

Un solo escritor por réplica hace que asignar offsets, comprobar secuencias y
escribir sean una sola operación, sin cerrojos entre escritores. El coste es que
las escrituras de una partición van en serie. El paralelismo está entre
particiones.

Por defecto no se hace `fsync` en cada lote: lo escrito sobrevive a la muerte
del proceso, pero no a la de la máquina. La durabilidad la dan las cuatro
réplicas, en nodos distintos; `SyncEachAppend` la añade en cada nodo a cambio
de una escritura en disco por lote.

## Ante un fallo

- **El proceso muere a mitad de una escritura.** Cada lote se escribe con una
  sola llamada. Según el sistema de archivos, la muerte del proceso puede
  cortarla: ese lote no estaba confirmado, y se trunca al abrir.
- **La máquina se apaga.** Al abrir, el log recorre el segmento activo lote a
  lote y comprueba longitud, versión, CRC y que los offsets sigan. Trunca en el
  primero que no lo cumpla, de modo que un lote incompleto nunca se entrega
  como válido (I-05). Las pruebas lo comprueban cortando un lote en cada byte
  posible.
- **Se pierde el último high watermark.** Se recupera el guardado, que nunca
  pasa del real; la replicación lo vuelve a subir con la líder.
- **Un lote dañado al leerlo.** `Fetch` responde un error del servidor
  (`Internal`), no `CORRUPT_MESSAGE`: el fallo es del disco de este nodo, no
  del cliente.
- **Retención.** No hay: los segmentos no se borran por antigüedad ni por
  tamaño, y el disco crece sin límite. Está en la [parte 6](../6-limites-y-riesgos.md).
