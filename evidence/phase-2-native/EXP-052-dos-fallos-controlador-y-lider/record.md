# EXP-052: dos fallos simultáneos, caen el controlador y la líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-06`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** dos fallos, W5-RF4
- **Afirmación bajo prueba:** la caída simultánea del controlador y de la líder de la partición no pierde ninguna escritura confirmada: el grupo de metadatos elige otro controlador, que cerca a la líder y elige otra.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-23, en la revisión de #123, antes de ejecutar. Dato añadido el 2026-12-29.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende. El escenario no se ejecuta si el controlador es la líder; esa repetición se descarta y se repite.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Se elige otro controlador en menos de 2 s.** Quedan tres votantes de cinco, que forman mayoría. El término de Raft sube en uno.
3. **La ventana sin escrituras `ok` dura entre 6 y 9 s.** Más que en F2: el controlador nuevo empieza con todas las sesiones renovadas, así que cerca a la antigua líder 6 s después de empezar a actuar, no 6 s después de su último latido. Después escribe el `LeaderChange` con la época 2.
4. **Si el controlador era también seguidora de la partición, el ISR pierde dos réplicas.** El `LeaderChange` deja el ISR en las dos supervivientes, igual que en EXP-051.
5. **Los dos vuelven como seguidoras.** A los 15 s se reinician; el antiguo controlador entra en Raft como seguidor y la antigua líder trunca y copia de la nueva.
6. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` del controlador y de la líder a la vez a los 5 s; `restart` de los dos a los 15 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-052-dos-fallos-controlador-y-lider/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/dos-fallos-controlador-y-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `7be4638`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Las ejecuciones 3, 4 y 5 figuran como `7be4638-dirty` en `config.json`: se lanzaron mientras se editaban documentos en el mismo árbol de trabajo (`docs/informe/` y `evidence/README.md`). No había cambios en el código.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-052`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde el paso del fallo.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Ninguna pérdida ni dos historias | I-01 a I-04 e I-08 `verified` en las cinco | Sí |
| 2. Otro controlador en menos de 2 s; el término sube en uno | 0,63, 0,60, 0,70, 0,63 y 0,56 s; término 1 → 2 | Sí |
| 3. Ventana sin `ok` de 6 a 9 s | 6,90, 7,88, 7,43, 6,91 y 8,38 s | Sí |
| 4. Si el controlador era seguidora, el ISR queda en dos | Lo era en las cinco; ISR de dos réplicas | Sí |
| 5. Los dos vuelven como seguidoras | Sí; el ISR recupera las cuatro réplicas | Sí |
| 6. Las indeterminadas, como mucho una vez; ninguna `fail` en el log | 4, 4, 2, 2 y 4 en el log; ninguna repetida; ninguna `fail` | Sí |

| Ejecución | Controlador caído | Líder nueva (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Cuatro réplicas en el ISR, desde la vuelta (s) | Ritmo antes → después (ok/s) |
|---|---|---|---|---|---|---|
| 1 | n4 | 6,85 | 6,90 | 536 (4) | 3,1 | 4181 → 3869 |
| 2 | n4 | 6,88 | 7,88 | 536 (4) | 2,0 | 3423 → 3885 |
| 3 | n3 | 7,38 | 7,43 | 572 (2) | 2,1 | 3755 → 3843 |
| 4 | n3 | 6,87 | 6,91 | 536 (2) | 2,1 | 3806 → 3261 |
| 5 | n2 | 7,38 | 8,38 | 572 (4) | **12,1** | 3415 → 3655 |

## Hallazgos no previstos

- **Un nodo tardó 12 s en volver a estar disponible.** En la ejecución 5, n2 se registró a los 15 s y no quedó disponible hasta los 27 s; n1, que arrancó a la vez, lo estuvo a los 17 s. La diferencia encaja con la espera de gRPC entre conexiones: con sus plazos por defecto, tras el intento de los 15,8 s el siguiente es hacia los 26,3 s, y cada espera varía un 20 % al azar. Si el primero de los dos se adelanta a la vuelta del nodo, hay que esperar al segundo. No afecta a lo confirmado. ADR-022 propone un máximo de 1 s.
- **Peticiones de ISR repetidas** mientras la réplica sigue cercada: 25, 7, 42, 11 y 4 rechazos.
- **Cientos de escrituras indeterminadas,** por la misma causa que en EXP-015: la carga cuenta así cada conexión rechazada.

## Conclusión e incertidumbre

- **Conclusión:** la caída simultánea del controlador y de la líder se resuelve en dos pasos: Raft elige controlador en menos de 1 s, y el nuevo nombra líder cuando vence la sesión que concede a todos. La escritura se reanuda entre 7 y 8,4 s después de la caída, sin pérdidas.
- **Límites:** una sola máquina; una partición; versión sin el máximo de ADR-022.
- **Incertidumbre restante:** la causa de los 12 s se deduce de los plazos y del momento de la vuelta; la prueba de ADR-022 la comprueba con y sin el cambio.
- **Acciones:** limitar la espera entre conexiones (ADR-022).
