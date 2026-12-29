# 1. Servicio y garantías

Bitácora es un log de eventos particionado y replicado. Los registros se agrupan
en temas, y cada tema se divide en particiones. Una partición es una secuencia
ordenada: cada registro ocupa una posición, su *offset*, que no cambia. De cada
partición se guardan cuatro copias, en nodos distintos. Leer un registro no lo
borra, así que varias aplicaciones pueden leer lo mismo, cada una a su ritmo.

## Clientes y operaciones

La usan las aplicaciones que publican eventos, las que los leen y quien
administra el clúster. Todas hablan la misma API por gRPC, y cualquiera de los
cinco nodos sirve como punto de entrada:

| Quién | Para qué | Operación | Qué recibe |
|---|---|---|---|
| Productor | Publicar un lote en una partición | `Produce` | El offset del primer registro; con `acks=0`, solo que se aceptó |
| Productor | Poder reintentar sin duplicar | `InitProducerId` | Una identidad con la que numera sus lotes |
| Consumidor | Leer desde un offset | `Fetch` | Lotes completos y ya confirmados; vacío si no hay nada nuevo |
| Consumidor | Saber dónde empieza y termina una partición | `ListOffsets` | El primer offset, el último visible o el de una fecha |
| Consumidor en grupo | Entrar, seguir y salir de un grupo | `Heartbeat` | Las particiones que puede leer |
| Consumidor en grupo | Guardar y recuperar su progreso | `CommitOffsets`, `FetchCommittedOffsets` | La posición confirmada de cada partición |
| Administración | Crear un tema | `CreateTopic` | Sus particiones y réplicas |
| Administración | Mover la posición de un grupo vacío | `ResetGroupOffsets` | Las posiciones nuevas |
| Todos | Encontrar a la líder de cada partición | `GetMetadata` | Líder, época, réplicas y direcciones de los nodos |

El productor elige con `acks` cuánto quiere esperar. Con `0`, nada. Con `1`, a que
escriba la réplica líder, que es la que recibe las escrituras de la partición.
Con `all`, a que la tengan también las demás réplicas que están al día. Las
garantías de durabilidad de abajo son las de `acks=all`.

Una escritura termina de una de estas tres formas, y el cliente siempre sabe en
cuál está:

| Resultado | Qué significa | Ejemplos |
|---|---|---|
| Correcta | Está escrita, en el offset devuelto | Respuesta sin error; `DUPLICATE_SEQUENCE`, si ya lo estaba |
| Fallida | No se escribió nada | El nodo no es la líder (`NOT_LEADER`), faltan réplicas (`NOT_ENOUGH_REPLICAS`), el nodo está saturado (`RESOURCE_EXHAUSTED`), no hay permiso (`PERMISSION_DENIED`) |
| Indeterminada | Pudo escribirse o no | Venció el plazo (`REQUEST_TIMED_OUT`) o se cortó la conexión |

La lista completa de operaciones, errores y qué hacer ante cada uno está en el
[contrato](../contract.md).

## Garantías

Cada garantía vale para una partición y lleva el código con el que aparece en los
[requisitos](../requirements.md).

**Corrección: lo que nunca debe ocurrir.**

| Garantía | Lo que observa el cliente | Supuestos |
|---|---|---|
| Solo añadir (I-01) | Un registro aceptado no cambia ni desaparece; confirmar o mover una posición de lectura no altera el log | Los registros antiguos no se borran solos |
| Orden por partición (I-02) | Todos los lectores ven la misma secuencia, y el offset devuelto por `Produce` es aquel en el que se lee el registro | Dentro de una partición; entre particiones no hay orden |
| Durabilidad declarada (I-03) | Una escritura confirmada con `acks=all` aparece en la lectura final con su offset y su valor | Fallan como mucho dos réplicas de la partición; con `acks=1` puede perderse |
| Una sola historia (I-04) | No hay dos registros confirmados distintos en el mismo offset, ni durante un cambio de líder ni con la red partida | Cada líder nueva la nombra un único nodo, el controlador, con un número de época mayor |
| Integridad (I-05) | Un registro incompleto o corrupto no se entrega como válido | Corrupción detectable por CRC |
| Posición observable (I-06) | La posición confirmada de un grupo se puede consultar, y un consumidor reiniciado sigue desde ella | — |
| Un lector por partición (I-07) | En un grupo, cada partición tiene como máximo un propietario, y uno que ya no lo es no puede avanzar el progreso | — |
| Reintento seguro (I-08) | Repetir con la misma identidad una operación reintentable no produce un segundo efecto; un plazo vencido es un resultado indeterminado, no un rechazo | Con identidad de productor; sin ella, un reintento puede duplicar |
| Autorización sin efecto (I-09) | Una operación sin permiso se rechaza sin cambiar nada | — |

**Disponibilidad: lo que debe acabar ocurriendo.**

- Con dos componentes caídos a la vez, sean procesos, nodos o uno de cada, las
  particiones vuelven a aceptar escrituras confirmadas en unos segundos: el
  plazo de sesión (6 s) más una elección.
- Un consumidor en grupo que cae pierde sus particiones a los 10 s, y otro
  miembro sigue desde el último offset confirmado.

## Lo que Bitácora no promete

| No se promete | Motivo |
|---|---|
| Orden global entre particiones | Exigiría un único secuenciador y anularía el reparto de carga |
| Transacciones entre particiones | Fuera del alcance del contrato |
| Entrega exactamente una vez de extremo a extremo | El log no duplica con identidad de productor, pero el consumidor puede procesar dos veces un registro si cae antes de confirmar; hace falta un consumidor idempotente |
| Durabilidad ante la pérdida simultánea del disco de tres réplicas | El modelo de fallos admite dos |

## Modelo de fallos

**Se toleran:** la caída y el reinicio de procesos y nodos, las pausas de un
proceso, las particiones de red, probadas con cortes en los dos sentidos, y el
retraso y la pérdida de mensajes. Los nodos fallan por parada: o responden según el
protocolo o no responden.

**No se toleran:** fallos bizantinos (un nodo que miente), la pérdida a la vez
de más de dos réplicas de una partición o de tres de los cinco votantes de Raft,
y la corrupción del disco que el CRC no detecta.

Los plazos se miden con relojes monótonos locales; el sistema no supone relojes
sincronizados entre nodos.
