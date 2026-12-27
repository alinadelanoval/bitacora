# Identidad del productor e idempotencia

## Responsabilidad

<!-- Qué hace y qué no hace, en dos o tres frases. -->

## Ubicación

La identidad la asigna el controlador: `InitProducerID`, en
`internal/controller`, y el comando `AllocateProducerID`, en
`internal/metadata`.

<!-- Productor (pkg/client) y tabla de secuencias (internal/storage). -->

## Entradas y salidas

<!-- Qué recibe (RPC, comandos del log, llamadas de otros componentes) y qué
produce. -->

## Estado

En el log de metadatos, replicado por Raft: el siguiente identificador libre y
las 1000 últimas peticiones atendidas, cada una con el identificador que
recibió. Los dos datos cambian con la misma entrada del log.

<!-- Últimos lotes de cada productor por partición. -->

## Dependencias y protocolo

<!-- De qué componentes depende y con qué mensajes se comunica. -->

## Cómo decide

Al recibir `InitProducerId`, el controlador busca el `request_id` entre las
peticiones recordadas. Si está, devuelve el mismo identificador. Si no, propone
`AllocateProducerID` y responde cuando la entrada está confirmada. Ningún
identificador se asigna dos veces, tampoco después de cambiar de controlador.

<!-- Regla de la líder ante una secuencia repetida o un hueco. -->

## Por qué este diseño

Un identificador repetido haría pasar una escritura nueva por un reintento, y se
perdería con respuesta de éxito. Un contador en la memoria del controlador
volvería a empezar tras una caída; en el log de metadatos continúa donde quedó.
El coste es una escritura en Raft por productor, no por lote.

<!-- Secuencias en cada réplica; ADR-019. -->

## Ante un fallo

- **Cae el controlador al asignar la identidad.** El productor repite la
  petición con el mismo `request_id`. Si la entrada llegó a confirmarse, el
  controlador nuevo devuelve el mismo identificador; si no, asigna uno.
- **No hay controlador.** Un productor nuevo espera a que lo haya. Los que ya
  tienen identidad siguen escribiendo.

<!-- Respuesta perdida, cambio de líder a mitad y resultado indeterminado. -->
