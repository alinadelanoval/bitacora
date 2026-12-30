# Consenso de los metadatos (Raft)

## Responsabilidad

Mantiene un único log de comandos de metadatos, idéntico en los cinco nodos, y
entrega cada comando confirmado a la máquina de estados una sola vez y en orden.
Elige un líder por término y confirma una entrada cuando la tiene una mayoría.
No conoce el significado de los comandos ni replica los datos de las
particiones.

## Ubicación

Paquete `internal/raft`. Se ejecuta dentro del proceso `bitacorad` de cada uno
de los cinco nodos, y todos son votantes
([ADR-005](../../decisions/ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md)).

## Entradas y salidas

- **Entradas:** `Propose(comando)` desde el log de metadatos del nodo; los
  mensajes `RequestVote`, `PreVote` y `AppendEntries` de los demás nodos por el
  servicio interno `bitacora.raft.v1.Raft`.
- **Salidas:** las entradas confirmadas, entregadas a la `FSM` por el
  aplicador; el resultado de cada `Propose` (aplicado, `NotLeaderError` con el
  líder conocido o `ErrResultUnknown`); avisos de cambio de liderazgo.

## Estado

| Estado | Dónde | Quién lo cambia |
|---|---|---|
| Término actual y voto emitido | Archivo JSON con versión, sustituido de forma atómica antes de responder | Solo la goroutine del nodo |
| Log de entradas | Un archivo de solo añadir con longitud, CRC-32C, índice, término, tipo y comando por entrada; cada escritura se sincroniza antes de volver | Solo la goroutine del nodo |
| Índice confirmado, índice aplicado, papel y líder conocido | Memoria | Solo la goroutine del nodo |
| Identidad del nodo y del grupo | `node.json`, creado solo con una inicialización explícita | Nadie después de crearlo |

## Dependencias y protocolo

Depende del disco local y de la red entre los cinco nodos. Usa gRPC solo como
transporte: una conexión por par, sin reintentos automáticos, sin balanceo y sin
esperar a que la conexión esté lista. Los plazos son propios: elección de 500 ms
con un desfase aleatorio, latido del líder cada 50 ms y 100 ms por petición.

## Cómo decide

- **Votar:** concede como máximo un voto por término, y solo a un candidato
  cuyo log esté al menos tan actualizado como el suyo. Antes de subir su
  término, un nodo pregunta si le votarían (pre-voto), para que un nodo
  aislado no fuerce elecciones al volver.
- **Confirmar:** el líder confirma una entrada cuando la tiene una mayoría y es
  de su término actual. Al empezar un término añade una entrada vacía para
  poder confirmar las anteriores.
- **Limitar el tamaño:** un envío lleva como mucho 64 entradas y 1 MiB, porque
  gRPC rechaza un mensaje de más de 4 MiB. Un comando que no cabe se rechaza
  antes de escribirlo.
- **Retirarse:** un líder que pasa un plazo de elección sin respuesta de una
  mayoría deja de serlo.

## Por qué este diseño

Los metadatos necesitan un orden total que no se pierda con dos fallos, y la
metodología exige que el consenso sea código propio
([ADR-004](../../decisions/ADR-004-raft-propio-para-los-metadatos.md)). Raft se
eligió frente a Paxos porque separa elección, replicación y seguridad. Con cinco
votantes, la mayoría es tres y el grupo sigue funcionando con dos nodos caídos.
El compromiso aceptado es que cada cambio de metadatos espera a la escritura
sincronizada en tres discos.

## Ante un fallo

- **Cae el líder:** los demás dejan de recibir latidos y, tras su plazo de
  elección, uno se presenta. Las entradas confirmadas están en una mayoría y el
  nuevo líder las tiene, por la regla del voto. Un `Propose` en curso recibe
  `ErrResultUnknown`: puede haberse aplicado o no.
- **Caen dos nodos cualesquiera:** quedan tres de cinco, que eligen líder y
  confirman.
- **Cae una mayoría:** no se elige líder ni se confirma nada; los nodos que
  quedan conservan lo confirmado y no inventan historia.
- **Falla el disco local:** el nodo se detiene (`ErrStorage`) en lugar de seguir
  con un estado que no ha podido guardar.
- **Reinicio:** el nodo lee su término, su voto y su log, recorta una cola
  incompleta y no arranca si encuentra un registro corrupto en medio
  ([ADR-006](../../decisions/ADR-006-recuperacion-del-log-de-metadatos.md)).

El cliente no habla con Raft: lo nota como unos segundos sin poder crear temas
ni cambiar líderes.
