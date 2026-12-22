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
| [EXP-015](../../../evidence/phase-2-native/EXP-015-f15-cae-la-lider/record.md) | F15, cae la líder | Se elige otra del ISR sin perder confirmadas | `verified`; 5,9 a 8,4 s sin confirmar |
| [EXP-050](../../../evidence/phase-2-native/EXP-050-dos-fallos-seguidoras/record.md) | Dos seguidoras a la vez | Con RF 4 y mínimo 2, la partición sigue | `verified`; 6,4 a 7,4 s sin confirmar; después, más ritmo |

En las 25 ejecuciones de EXP-010 a EXP-050, el Checker da `verified` en I-01, I-02, I-03, I-04 e I-08. Lo no predicho y su explicación están en cada registro, en «Hallazgos no previstos».

## Preparados, a la espera de otra pieza

| EXP | Escenario | Qué falta |
|---|---|---|
| [EXP-013](../../../evidence/phase-2-native/EXP-013-f05-controlador-en-minoria/record.md), [EXP-014](../../../evidence/phase-2-native/EXP-014-f06-particion-simetrica/record.md), [EXP-016](../../../evidence/phase-2-native/EXP-016-f15-cinco-caidas/record.md) | F5 con el controlador, F6, cinco caídas | Que una réplica que vuelve se trunque por época y entre de nuevo en el ISR |
| [EXP-051](../../../evidence/phase-2-native/EXP-051-dos-fallos-lider-y-seguidora/record.md), [EXP-052](../../../evidence/phase-2-native/EXP-052-dos-fallos-controlador-y-lider/record.md) | Dos fallos con la líder | Lo mismo |
| EXP-018, EXP-019 | F18, F15 con grupos | El consumidor en grupo |
| EXP-017 | Un mecanismo desactivado | Decidir qué mecanismo se desactiva y cómo |

## Comparación con el prototipo

EXP-053 a EXP-055 ([`phase-3-comparison/`](../../../evidence/phase-3-comparison/README.md)): línea base, caída de la líder y caída de dos seguidoras, en el prototipo y en la versión Go. Resultados en el [anexo C](c-comparacion-ray.md).
