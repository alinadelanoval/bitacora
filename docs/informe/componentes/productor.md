# Identidad del productor e idempotencia

## Responsabilidad

Hace que reintentar una escritura no la duplique. El productor recibe una
identidad y numera sus lotes; la líder de cada partición reconoce por ese número
el lote que ya tiene. Es opcional (`Idempotent`). No ofrece transacciones entre
particiones ni reconoce un mensaje que la aplicación envía dos veces: para la
líder son dos escrituras distintas.

## Ubicación

La identidad la asigna el controlador: `InitProducerID`, en
`internal/controller`, y el comando `AllocateProducerID`, en
`internal/metadata`.

La numeración está en el productor, `pkg/client`, dentro del proceso de la
aplicación. La comprobación está en el almacenamiento de cada réplica,
`internal/storage`, junto al log.

## Entradas y salidas

- **Entradas:** `InitProducerId`, con un `request_id`, en el controlador; en la
  líder, cada lote de `Produce`, que lleva en su cabecera el identificador del
  productor, su época y la secuencia de su primer registro.
- **Salidas:** el identificador; y para cada lote, el offset en el que está
  escrito, `DUPLICATE_SEQUENCE` con el offset del original, u
  `OUT_OF_ORDER_SEQUENCE`.

## Estado

En el log de metadatos, replicado por Raft: el siguiente identificador libre y
las 1000 últimas peticiones atendidas, cada una con el identificador que
recibió. Los dos datos cambian con la misma entrada del log.

En cada réplica, por productor y partición: la época y los cinco últimos lotes,
con sus secuencias y sus offsets. Está en memoria y se reconstruye del log al
arrancar. Solo la cambia el escritor de la réplica.

En el productor, en memoria: su identidad y la siguiente secuencia de cada
partición. Un productor que se reinicia pide otra identidad.

## Dependencias y protocolo

Depende del controlador para obtener la identidad, a través de cualquier nodo, y
del [almacenamiento](almacenamiento.md) para comprobarla. La identidad y la
secuencia viajan dentro del lote, así que las seguidoras las reciben con la
copia, sin mensajes propios.

## Cómo decide

Al recibir `InitProducerId`, el controlador busca el `request_id` entre las
peticiones recordadas. Si está, devuelve el mismo identificador. Si no, propone
`AllocateProducerID` y responde cuando la entrada está confirmada. Ningún
identificador se asigna dos veces, tampoco después de cambiar de controlador.

Ante un lote con identidad, la líder compara su secuencia con las que recuerda:

| La secuencia del lote | Qué hace la líder |
|---|---|
| Coincide con uno de los cinco últimos lotes | No lo escribe. Responde `DUPLICATE_SEQUENCE` con el offset del original; con `acks=all`, cuando el original está confirmado |
| Es la siguiente a la del último | Lo escribe |
| Cualquier otra: un hueco, un lote más antiguo o de una época anterior | No lo escribe. Responde `OUT_OF_ORDER_SEQUENCE` |
| El productor no tiene lotes en la partición | Lo escribe, empiece donde empiece |

La comprobación y la escritura son un solo paso del escritor de la réplica: dos
reintentos simultáneos no pueden escribirse los dos.

El productor decide según cómo terminó cada lote. Si seguro que no se escribió,
el siguiente reutiliza su secuencia. Si no llega a saberse, esa partición pasa a
una identidad nueva y empieza en 0, porque el lote siguiente no podría
distinguirse del dudoso.

## Por qué este diseño

Un identificador repetido haría pasar una escritura nueva por un reintento, y se
perdería con respuesta de éxito. Un contador en la memoria del controlador
volvería a empezar tras una caída; en el log de metadatos continúa donde quedó.
El coste es una escritura en Raft por productor, no por lote.

La tabla de secuencias la lleva cada réplica, no solo la líder. Reconstruirla al
pasar a líder obligaría a leer las cabeceras de todo el log antes de aceptar
escrituras, justo cuando la partición está parada. Así, una líder nueva reconoce
desde el primer momento los lotes que copió
([ADR-019](../../decisions/ADR-019-productor-idempotente.md)). El compromiso es
recordar solo cinco lotes: basta para el productor de Bitácora, que tiene como
mucho uno en curso por partición.

## Ante un fallo

- **Cae el controlador al asignar la identidad.** El productor repite la
  petición con el mismo `request_id`. Si la entrada llegó a confirmarse, el
  controlador nuevo devuelve el mismo identificador; si no, asigna uno.
- **No hay controlador.** Un productor nuevo espera a que lo haya. Los que ya
  tienen identidad siguen escribiendo.

- **Se pierde la respuesta de una escritura.** El productor la reintenta con la
  misma secuencia, y la líder responde con el offset original. En quince
  respuestas perdidas a propósito no hubo ningún duplicado ni ningún resultado
  indeterminado (EXP-034).
- **Cambia la líder a mitad.** Si la nueva copió el lote, lo reconoce; si no, lo
  escribe. En los dos casos queda una sola vez.
- **Se agotan los reintentos.** El resultado es indeterminado: el lote puede
  estar o no, pero como mucho una vez. Al caer la líder ocurrió con entre una y
  cuatro escrituras de unas 47 000 (EXP-031).
