# 1. Servicio y garantías

## Clientes y operaciones

<!-- Quién usa Bitácora (productores, consumidores, consumidores en grupo,
administración) y qué operaciones del contrato necesita cada uno, con lo que
recibe en cada respuesta, incluidos los errores. -->

## Garantías

Bitácora es un log de eventos particionado y replicado. Cada tema se divide en
particiones; cada partición es una secuencia ordenada de registros con offsets
consecutivos, guardada en cuatro réplicas de nodos distintos. Las garantías se
enuncian por partición y se identifican como en
[`../requirements.md`](../requirements.md).

**Corrección (lo que nunca ocurre):**

| Garantía | Lo que observa el cliente | Supuestos |
|---|---|---|
| Solo añadir (I-01) | Un registro aceptado no cambia ni desaparece; confirmar o mover una posición de lectura no altera el log | Sin retención automática |
| Orden por partición (I-02) | Todos los lectores ven la misma secuencia, y el offset devuelto por `Produce` es aquel en el que se lee el registro | Dentro de una partición; entre particiones no hay orden |
| Durabilidad declarada (I-03) | Una escritura confirmada con `acks=all` aparece en la lectura final con su offset y su valor | Fallan como mucho dos réplicas de la partición; con `acks=1` puede perderse |
| Una sola historia (I-04) | No hay dos registros confirmados distintos en el mismo offset, ni durante un cambio de líder ni con la red partida | Las elecciones las decide el controlador con épocas |
| Integridad (I-05) | Un registro incompleto o corrupto no se entrega como válido | Corrupción detectable por CRC |
| Posición observable (I-06) | La posición confirmada de un grupo se puede consultar, y un consumidor reiniciado sigue desde ella | — |
| Un lector por partición (I-07) | En un grupo, cada partición tiene como máximo un propietario, y uno que ya no lo es no puede avanzar el progreso | — |
| Reintento seguro (I-08) | Repetir con la misma identidad una operación reintentable no produce un segundo efecto; un plazo vencido es un resultado indeterminado, no un rechazo | Con identidad de productor; sin ella, un reintento puede duplicar |
| Autorización sin efecto (I-09) | Una operación sin permiso se rechaza sin cambiar nada | — |

**Disponibilidad (lo que acaba ocurriendo):**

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
proceso, las particiones de red simétricas y asimétricas, y el retraso y la
pérdida de mensajes. Los nodos fallan por parada: o responden según el
protocolo o no responden.

**No se toleran:** fallos bizantinos (un nodo que miente), la pérdida a la vez
de más de dos réplicas de una partición o de tres de los cinco votantes de Raft,
y la corrupción del disco que el CRC no detecta.

Los plazos se miden con relojes monótonos locales; el sistema no supone relojes
sincronizados entre nodos.
