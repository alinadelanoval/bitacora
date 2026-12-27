# A. Campaña de fallos y carga

Cada experimento sigue el procedimiento de [`evidence/README.md`](../../../evidence/README.md): afirmación y predicción versionadas antes de ejecutar, cinco repeticiones, veredicto del Checker sobre el historial de cada operación y conclusión. Las medidas de tiempo se cuentan desde el fallo inyectado.

## Ejecutados

| EXP | Escenario | Afirmación | Resultado |
|---|---|---|---|
| [EXP-001](../../../evidence/phase-1-ray/EXP-001-baseline/record.md) | F0, prototipo | Sin fallos, se cumplen las propiedades | `verified`; ~720 escrituras/s |
| [EXP-002](../../../evidence/phase-1-ray/EXP-002-leader-worker-loss/record.md) | F1/F15, prototipo | La caída de la líder no pierde escrituras confirmadas | `verified`; 1,9 s sin escrituras confirmadas |
| [EXP-003](../../../evidence/phase-1-ray/EXP-003-leader-worker-loss-retries/record.md) | F15 con reintento de Ray | El reintento automático de Ray no duplica | **Refutada**: duplica en 4 de 5 caídas |
| [EXP-004](../../../evidence/phase-2-native/EXP-004-raft-election/record.md) | Elección de Raft | Se elige líder en menos de 2 s | Mediana de 620 ms; el pre-voto evita elecciones inútiles |
| [EXP-005](../../../evidence/phase-2-native/EXP-005-raft-processes/record.md) | Raft con procesos | Matar al líder o a todos no pierde comandos | Ningún comando perdido |
| [EXP-006](../../../evidence/phase-2-native/EXP-006-f20-operacion-no-autorizada/record.md) | F20 | Una operación sin permiso no cambia nada | Rechazada sin efecto |
| [EXP-010](../../../evidence/phase-2-native/EXP-010-f01-cae-seguidora/record.md) | F1, cae una seguidora | La partición sigue tras sacarla del ISR | `verified`; 5,9 a 7,4 s sin confirmar; 4 indeterminadas, todas en el log |
| [EXP-011](../../../evidence/phase-2-native/EXP-011-f04-retraso-en-la-copia/record.md) | F4, 200 ms de retraso | El retraso no rompe la corrección | `verified`; latencia de 800 ms y 5 escrituras/s mientras dura (predicho: 200–450 ms) |
| [EXP-012](../../../evidence/phase-2-native/EXP-012-f05-lider-en-minoria/record.md) | F5, líder en minoría | La líder aislada no confirma; la mayoría elige otra | `verified`; 10,1 a 10,4 s sin confirmar |
| [EXP-013](../../../evidence/phase-2-native/EXP-013-f05-controlador-en-minoria/record.md) | F5, controlador en minoría | El controlador aislado se retira y otro lo sustituye | `verified`; controlador nuevo en 0,5 a 0,7 s; el efecto en los datos depende de si era réplica |
| [EXP-014](../../../evidence/phase-2-native/EXP-014-f06-particion-simetrica/record.md) | F6, la red se parte en dos y tres | Solo confirma el lado con mayoría | `verified`; 10,1 s sin confirmar; al reparar, cuatro réplicas sincronizadas en 0,1 s |
| [EXP-015](../../../evidence/phase-2-native/EXP-015-f15-cae-la-lider/record.md) | F15, cae la líder | Se elige otra del ISR sin perder confirmadas | `verified`; 5,9 a 8,4 s sin confirmar |
| [EXP-016](../../../evidence/phase-2-native/EXP-016-f15-cinco-caidas/record.md) | F15, cinco caídas seguidas de la líder | La líder cambia cinco veces sin perder confirmadas | `verified`; de 5,9 a 8,4 s sin confirmar por caída (predicho: 5–7 s) |
| [EXP-050](../../../evidence/phase-2-native/EXP-050-dos-fallos-seguidoras/record.md) | Dos seguidoras a la vez | Con RF 4 y mínimo 2, la partición sigue | `verified`; 6,4 a 7,4 s sin confirmar; después, más ritmo |
| [EXP-051](../../../evidence/phase-2-native/EXP-051-dos-fallos-lider-y-seguidora/record.md) | La líder y una seguidora a la vez | Otra réplica lidera sin perder confirmadas | `verified`; de 5,9 a 7,5 s sin confirmar; las que vuelven tardan de 5,1 a 7 s en entrar en el ISR (predicho: menos de 5 s) |
| [EXP-052](../../../evidence/phase-2-native/EXP-052-dos-fallos-controlador-y-lider/record.md) | El controlador y la líder a la vez | Se elige controlador y después líder | `verified`; de 6,9 a 8,4 s sin confirmar; un nodo tardó 12 s en volver |

En las 50 ejecuciones de la campaña (EXP-010 a 016 y 050 a 052), el Checker no encuentra ningún registro alterado (I-01), ningún desorden dentro de la partición (I-02), ninguna escritura confirmada que falte (I-03), ninguna historia doble (I-04) ni ninguna escritura rechazada que aparezca en el log (I-08). Lo no predicho y su explicación están en cada registro, en «Hallazgos no previstos».

## Preparados, sin ejecutar

| EXP | Escenario | Qué falta |
|---|---|---|
| [EXP-017](../../../evidence/phase-2-native/EXP-017-sin-esperar-al-isr/record.md) | F15 sin esperar al ISR: el Checker debe detectar la pérdida | Aprobar la predicción y ejecutarlo |
| [EXP-018](../../../evidence/phase-2-native/EXP-018-f18-entran-y-salen-consumidores/record.md) | F18, entran y salen consumidores | Aprobar la predicción y ejecutarlo |
| [EXP-019](../../../evidence/phase-2-native/EXP-019-f15-controlador-con-grupos/record.md) | F15, cae el controlador con grupos activos | Aprobar la predicción y ejecutarlo |
| [EXP-030](../../../evidence/phase-2-native/EXP-030-f00-linea-base-con-grupo/record.md) | F0 con productor idempotente y grupo | Ejecutarlo |
| [EXP-031](../../../evidence/phase-2-native/EXP-031-f02-cae-y-vuelve-la-lider/record.md) | F2, cae la líder y vuelve | Ejecutarlo |
| [EXP-032](../../../evidence/phase-2-native/EXP-032-f03-seguidora-pausada/record.md) | F3, una seguidora se para y vuelve | Ejecutarlo |
| [EXP-033](../../../evidence/phase-2-native/EXP-033-f07-sanar-y-reconciliar/record.md) | F7, la antigua líder se reconcilia | Ejecutarlo |
| [EXP-034](../../../evidence/phase-2-native/EXP-034-f08-f09-respuestas-perdidas/record.md) | F8 y F9, respuestas perdidas | Ejecutarlo |
| [EXP-035](../../../evidence/phase-2-native/EXP-035-f10-f11-cliente-con-la-antigua-lider/record.md) | F10 y F11, el cliente con la antigua líder | Ejecutarlo |
| [EXP-036](../../../evidence/phase-2-native/EXP-036-f12-productores-concurrentes/record.md) | F12, 32 productores y cambio de líder | Ejecutarlo |
| [EXP-037](../../../evidence/phase-2-native/EXP-037-f16-sobrecarga-sostenida/record.md) | F16, sobrecarga sostenida | Ejecutarlo |
| [EXP-038](../../../evidence/phase-2-native/EXP-038-f17-amplificacion-por-reintentos/record.md) | F17, amplificación por reintentos | Ejecutarlo |
| [EXP-039](../../../evidence/phase-2-native/EXP-039-f21-replica-autenticada/record.md) | F21, réplica de una escritura autenticada | Ejecutarlo |
| [EXP-040](../../../evidence/phase-2-native/EXP-040-reinicio-de-consumidor/record.md) | Un consumidor muere sin confirmar | Ejecutarlo |

## Comparación con el prototipo

EXP-053 a EXP-055 ([`phase-3-comparison/`](../../../evidence/phase-3-comparison/README.md)): línea base, caída de la líder y caída de dos seguidoras, en el prototipo y en la versión Go. Los resultados están en el [anexo C](c-comparacion-ray.md).
