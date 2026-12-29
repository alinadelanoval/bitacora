# A. Campaña de fallos y carga

Cada experimento provoca un fallo o una carga concretos y comprueba una afirmación. Todos siguen el mismo [procedimiento](../../../evidence/README.md): la predicción se escribe y se publica antes de ejecutar, el experimento se repite, normalmente cinco veces, y se compara lo observado con lo predicho, también cuando no coincide.

**Cómo leer los resultados:**

- `verified` quiere decir que el Checker, el verificador del proyecto, no encontró ninguna violación de las garantías.
- «Sin confirmar» es el tiempo que pasa sin que se confirme ninguna escritura.
- «Indeterminada» es la escritura cuya respuesta no llegó: puede estar en el log o no.
- «Predicho» aparece solo cuando el resultado se salió de lo previsto.

## En conjunto

En las 150 ejecuciones de la campaña con el Checker y el código sin cambios (EXP-010 a 022, 030 a 038, 040, 041, 050 a 052, 056 y 057; de EXP-017, solo el control), no aparece ningún registro alterado (I-01), ningún desorden dentro de la partición (I-02), ninguna escritura confirmada que falte (I-03), ninguna historia doble (I-04) ni ninguna escritura rechazada en el log (I-08). En las 70 con grupo de consumidores (EXP-018 a 020, 056, 057, 030 a 035, 038, 040 y 041) tampoco se salta ni se pierde ninguna posición de consumo (I-06), y ninguna partición tiene dos lectores a la vez (I-07). Lo no predicho y su explicación están en cada registro, en «Hallazgos no previstos».

## Fallos de un nodo o de la red

| EXP | Qué se provoca | Qué se afirma | Resultado |
|---|---|---|---|
| [EXP-010](../../../evidence/phase-2-native/EXP-010-f01-cae-seguidora/record.md) | Cae una seguidora | La partición sigue tras sacarla del ISR | `verified`; 5,9 a 7,4 s sin confirmar; 4 indeterminadas, todas en el log |
| [EXP-011](../../../evidence/phase-2-native/EXP-011-f04-retraso-en-la-copia/record.md) | La copia se retrasa 200 ms | El retraso no rompe la corrección | `verified`; latencia de 800 ms y 5 escrituras/s mientras dura (predicho: 200–450 ms) |
| [EXP-012](../../../evidence/phase-2-native/EXP-012-f05-lider-en-minoria/record.md) | La red aísla a la líder en minoría | La líder aislada no confirma; la mayoría elige otra | `verified`; 10,1 a 10,4 s sin confirmar |
| [EXP-013](../../../evidence/phase-2-native/EXP-013-f05-controlador-en-minoria/record.md) | La red aísla al controlador | El controlador aislado se retira y otro lo sustituye | `verified`; controlador nuevo en 0,5 a 0,7 s; el efecto en los datos depende de si era réplica |
| [EXP-014](../../../evidence/phase-2-native/EXP-014-f06-particion-simetrica/record.md) | La red se parte en dos y tres | Solo confirma el lado con mayoría | `verified`; 10,1 s sin confirmar; al reparar, cuatro réplicas sincronizadas en 0,1 s |
| [EXP-015](../../../evidence/phase-2-native/EXP-015-f15-cae-la-lider/record.md) | Cae la líder | Se elige otra del ISR sin perder confirmadas | `verified`; 5,9 a 8,4 s sin confirmar |
| [EXP-016](../../../evidence/phase-2-native/EXP-016-f15-cinco-caidas/record.md) | Cinco caídas seguidas de la líder | La líder cambia cinco veces sin perder confirmadas | `verified`; de 5,9 a 8,4 s sin confirmar por caída (predicho: 5–7 s) |
| [EXP-020](../../../evidence/phase-2-native/EXP-020-f03-lider-congelada/record.md) | La líder se congela 20 s y despierta | El servicio no depende de que despierte | `verified`; se vuelve a escribir a los 7,6 s y a leer a los 12,8 s |
| [EXP-031](../../../evidence/phase-2-native/EXP-031-f02-cae-y-vuelve-la-lider/record.md) | Cae la líder y vuelve | La que vuelve entra como seguidora, sin perder nada ni disputar el liderazgo | `verified`; de 5,1 a 5,9 s sin confirmar; de 1 a 4 indeterminadas; vuelve al ISR en menos de 2 s |
| [EXP-032](../../../evidence/phase-2-native/EXP-032-f03-seguidora-pausada/record.md) | Una seguidora se para y vuelve | Sale del ISR por retraso antes del cerco y vuelve sin registrarse | `verified`; sale del ISR a los 3,3 s, pero la carga pasa unos 10 s sin confirmar (predicho: 4,5 s), bloqueada en la partición que lideraba la pausada |
| [EXP-033](../../../evidence/phase-2-native/EXP-033-f07-sanar-y-reconciliar/record.md) | Se repara la red y la antigua líder se reconcilia | Al sanar descarta lo no confirmado, sin perder ni duplicar | `verified`; trunca 1 o 2 registros. De 12,3 a 12,7 s sin confirmar (predicho: 9,5–11,5 s), y **el grupo entero expulsado** por un defecto del cliente: sus latidos se quedan en el nodo aislado |

## Dos fallos a la vez

| EXP | Qué se provoca | Qué se afirma | Resultado |
|---|---|---|---|
| [EXP-050](../../../evidence/phase-2-native/EXP-050-dos-fallos-seguidoras/record.md) | Dos seguidoras a la vez | Con cuatro réplicas y un mínimo de dos, la partición sigue | `verified`; 6,4 a 7,4 s sin confirmar; después, más ritmo |
| [EXP-051](../../../evidence/phase-2-native/EXP-051-dos-fallos-lider-y-seguidora/record.md) | La líder y una seguidora a la vez | Otra réplica lidera sin perder confirmadas | `verified`; de 5,9 a 7,5 s sin confirmar; las que vuelven tardan de 5,1 a 7 s en entrar en el ISR (predicho: menos de 5 s) |
| [EXP-052](../../../evidence/phase-2-native/EXP-052-dos-fallos-controlador-y-lider/record.md) | El controlador y la líder a la vez | Se elige controlador y después líder | `verified`; de 6,9 a 8,4 s sin confirmar; un nodo tardó 12 s en volver |
| [EXP-056](../../../evidence/phase-2-native/EXP-056-dos-fallos-controlador-y-seguidora/record.md) | El controlador y una seguidora a la vez, con un grupo leyendo | Continúan la escritura, la lectura y el reparto | `verified`; de 6,8 a 8,3 s sin confirmar; el grupo conserva sus particiones |
| [EXP-057](../../../evidence/phase-2-native/EXP-057-dos-fallos-lider-congelada-y-seguidora/record.md) | La líder se congela y una seguidora muere | No hace falta que los dos nodos fallen igual | `verified`; de 10,2 a 14,8 s sin confirmar en la peor partición; todo vuelve antes de que despierte la líder |

## Clientes, grupos y carga

| EXP | Qué se provoca | Qué se afirma | Resultado |
|---|---|---|---|
| [EXP-021](../../../evidence/phase-2-native/EXP-021-rendimiento/record.md) | Lotes de 16 registros de 1 KiB | Más de 20 000 registros/s con `acks=1`; p99 por debajo de 50 ms con `acks=all` | De 54 000 a 57 700 registros/s con `acks=1`; de 39 200 a 41 300 con `acks=all` y p99 de 8 a 10 ms (predicho: la mitad de ritmo) |
| [EXP-022](../../../evidence/phase-2-native/EXP-022-f16-vuelta-a-la-normalidad/record.md) | Sobrecarga de 20 s sobre una carga normal | Al terminar, todo vuelve a la normalidad | `verified`; el ritmo se recupera en el primer segundo; 125 MiB entre los cinco nodos |
| [EXP-030](../../../evidence/phase-2-native/EXP-030-f00-linea-base-con-grupo/record.md) | Sin fallos, con reintento seguro y un grupo | Sin fallos, el grupo lee cada escritura confirmada una vez | `verified`; ~1440 escrituras/s con p99 de 4,3 ms; ninguna relectura |
| [EXP-034](../../../evidence/phase-2-native/EXP-034-f08-f09-respuestas-perdidas/record.md) | Se pierden las respuestas de la líder | Reintentar tras perder la respuesta no duplica | `verified`; un `DUPLICATE_SEQUENCE` por corte; ninguna indeterminada |
| [EXP-035](../../../evidence/phase-2-native/EXP-035-f10-f11-cliente-con-la-antigua-lider/record.md) | El cliente solo ve a la antigua líder | Un cliente que solo ve a la antigua líder no confirma nada con ella | `verified`; 12,0 s sin confirmar; el grupo, expulsado, retoma desde lo confirmado |
| [EXP-036](../../../evidence/phase-2-native/EXP-036-f12-productores-concurrentes/record.md) | Cae la líder con 32 productores a la vez | Más concurrencia no rompe el orden ni repite offsets | `verified`; ~15 000 escrituras/s; de 3500 a 4100 indeterminadas al caer la líder, como mucho 20 en el log |
| [EXP-037](../../../evidence/phase-2-native/EXP-037-f16-sobrecarga-sostenida/record.md) | Sobrecarga sostenida | El límite rechaza sin escribir y protege a las aceptadas | `verified`; del 0,8 % al 1 % rechazado; ~24 000 escrituras/s con p99 de 11 ms; p99 del rechazo de 10 ms (predicho: menos de 5 ms) |
| [EXP-038](../../../evidence/phase-2-native/EXP-038-f17-amplificacion-por-reintentos/record.md) | Cae la líder y se cuentan los reintentos | El presupuesto acota los reintentos durante una caída | `verified`; de 11 a 15 reintentos por ejecución, amplificación de 1,0004 |
| [EXP-039](../../../evidence/phase-2-native/EXP-039-f21-replica-autenticada/record.md) | Se reenvía una petición capturada | La identidad de productor impide escribir una petición capturada | Ningún reenvío con identidad se escribe; sin ella, todos |
| [EXP-018](../../../evidence/phase-2-native/EXP-018-f18-entran-y-salen-consumidores/record.md) | Entran y salen consumidores cada 5 s | Un solo lector por partición, que sigue donde lo dejó el anterior | `verified`; ninguna relectura; una partición cambia de lector en 1,8 s como mucho |
| [EXP-019](../../../evidence/phase-2-native/EXP-019-f15-controlador-con-grupos/record.md) | Cae el controlador con un grupo activo | El reparto y el progreso del grupo sobreviven | `verified`; controlador nuevo en 0,5 a 0,8 s; ningún reparto ni relectura |
| [EXP-040](../../../evidence/phase-2-native/EXP-040-reinicio-de-consumidor/record.md) | Un consumidor muere sin confirmar | Cada partición se retoma desde lo confirmado | `verified`; unas 300 relecturas; una partición hasta 19,6 s sin consumir |
| [EXP-041](../../../evidence/phase-2-native/EXP-041-f07-grupo-con-un-nodo-aislado/record.md) | Como EXP-033, con el cliente corregido | Un nodo aislado del controlador ya no deja al grupo sin latidos | `verified`; ninguna expulsión ni relectura, frente a la expulsión de todo el grupo en EXP-033 |

## Prototipo, consenso y permisos

| EXP | Qué se provoca | Qué se afirma | Resultado |
|---|---|---|---|
| [EXP-001](../../../evidence/phase-1-ray/EXP-001-baseline/record.md) | Prototipo, sin fallos | Sin fallos, se cumplen las propiedades | `verified`; ~720 escrituras/s |
| [EXP-002](../../../evidence/phase-1-ray/EXP-002-leader-worker-loss/record.md) | Prototipo, cae la líder | La caída de la líder no pierde escrituras confirmadas | `verified`; 1,9 s sin escrituras confirmadas |
| [EXP-003](../../../evidence/phase-1-ray/EXP-003-leader-worker-loss-retries/record.md) | Prototipo, cae la líder y Ray repite las llamadas | El reintento automático de Ray no duplica | **Refutada**: duplica en 4 de 5 caídas |
| [EXP-004](../../../evidence/phase-2-native/EXP-004-raft-election/record.md) | Elección de Raft | Se elige líder en menos de 2 s | Mediana de 620 ms; el pre-voto evita elecciones inútiles |
| [EXP-005](../../../evidence/phase-2-native/EXP-005-raft-processes/record.md) | Raft con procesos | Matar al líder o a todos no pierde comandos | Ningún comando perdido |
| [EXP-006](../../../evidence/phase-2-native/EXP-006-f20-operacion-no-autorizada/record.md) | Llamadas sin permiso | Una operación sin permiso no cambia nada | Rechazada sin efecto |

## Sin el mecanismo principal

| EXP | Qué se provoca | Qué se afirma | Resultado |
|---|---|---|---|
| [EXP-017](../../../evidence/phase-2-native/EXP-017-sin-esperar-al-isr/record.md) | Cae la líder con dos seguidoras atrasadas, con la espera al ISR y sin ella | Esperar al ISR es lo que evita perder confirmadas | Con la espera, `verified`. Sin ella, I-03 `violated` en las cinco: faltan de 37 000 a 45 000 (predicho: de 100 a 3000), y en dos hay además dos historias (predicho: en todas) |

## Escenarios del curso que no aplican

| Escenario | Qué prueba | Por qué no aplica |
|---|---|---|
| F13 y F14, fallo del coordinador o de un participante durante 2PC | Que una transacción entre varios participantes termine igual en todos | No hay transacciones entre particiones ([requisitos](../../requirements.md)): cada lote se escribe en una sola partición y lo confirma su ISR. No existe una fase de preparación en la que un nodo pueda quedar bloqueado |
| F19, actualizaciones CRDT desconectadas | Que réplicas que aceptan cambios por separado acaben iguales al juntarlos | Solo acepta escrituras la líder de cada partición. Una réplica aislada no confirma con `acks=all`, y al volver trunca lo que la líder no tiene, en lugar de fusionarlo (EXP-033) |

## Comparación con el prototipo

EXP-053 a EXP-055 ([`phase-3-comparison/`](../../../evidence/phase-3-comparison/README.md)): línea base, caída de la líder y caída de dos seguidoras, en el prototipo y en la versión Go. Los resultados están en el [anexo C](c-comparacion-ray.md).
