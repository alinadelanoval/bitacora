# EXP-051: dos fallos simultáneos, caen la líder y una seguidora

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** dos fallos, W5-RF4
- **Afirmación bajo prueba:** la caída simultánea de la líder y una seguidora no pierde ninguna escritura confirmada; una de las dos supervivientes pasa a líder con la época siguiente, y las dos caídas vuelven como seguidoras.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-23, en la revisión de #123, antes de ejecutar. Dato añadido el 2026-12-29.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Una superviviente pasa a líder entre 5 y 7 s después.** El controlador cerca a las dos y escribe un `LeaderChange` a la primera réplica no cercada del ISR, con la época 2 y un ISR de dos réplicas. Tiene todo lo confirmado, porque lo confirmado estaba en todo el ISR.
3. **Entre 4 y 8 escrituras indeterminadas.** Las que estaban en vuelo cuando cayó la líder. Las que ya había copiado la nueva líder pueden aparecer en el log; las demás no.
4. **Las dos vuelven como seguidoras y el ISR recupera las cuatro réplicas.** Vuelven a los 12 s. La antigua líder trunca lo que no se confirmó y ninguna recupera el liderazgo por sí sola. El ISR vuelve a cuatro réplicas en menos de 5 s tras la vuelta.
5. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` de la líder y una seguidora a la vez a los 5 s; `restart` de las dos a los 12 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-051-dos-fallos-lider-y-seguidora/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/dos-fallos-lider-y-seguidora.txt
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

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-051`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde el paso del fallo.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Ninguna pérdida ni dos historias | I-01 a I-04 e I-08 `verified` en las cinco | Sí |
| 2. Una superviviente lidera entre 5 y 7 s después, con la época 2 y un ISR de dos | 5,88, 6,37, 6,38, 7,38 y 5,88 s; n3, época 2, ISR {n3, n4} | 4 de 5 |
| 3. Entre 4 y 8 indeterminadas | Entre 456 y 576 | **No** |
| 4. ISR de cuatro réplicas en menos de 5 s tras la vuelta; la antigua líder no recupera el liderazgo | 5,1, 6,1, 5,1, 7,0 y 5,3 s; n3 sigue como líder | **No** en el plazo; sí en el liderazgo |
| 5. Las indeterminadas, como mucho una vez; ninguna `fail` en el log | 1, 2, 3, 1 y 3 en el log; ninguna repetida; ninguna `fail` | Sí |

| Ejecución | ¿La líder era el controlador? | Líder nueva (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Cuatro réplicas en el ISR, desde la vuelta (s) | Ritmo antes → después (ok/s) |
|---|---|---|---|---|---|---|
| 1 | No | 5,88 | 5,93 | 460 (1) | 5,1 | 4247 → 4073 |
| 2 | No | 6,37 | 6,39 | 496 (2) | 6,1 | 3537 → 3276 |
| 3 | No | 6,38 | 6,45 | 496 (3) | 5,1 | 3745 → 3833 |
| 4 | Una de las dos | 7,38 | 7,46 | 576 (1) | 7,0 | 3398 → 3647 |
| 5 | No | 5,88 | 5,95 | 456 (3) | 5,3 | 3852 → 3399 |

**Diferencias con la predicción.**

- **Líder nueva (ejecución 4).** Uno de los dos nodos caídos era también el controlador. El nuevo concede a todos una sesión completa antes de cercar. Es el caso de EXP-052.
- **Indeterminadas.** La predicción contaba solo las escrituras en curso al caer la líder. La carga sigue intentándolo contra un proceso que ya no existe hasta que hay líder nueva, y cuenta cada conexión rechazada como indeterminada. Es lo mismo que en EXP-015.
- **Vuelta al ISR.** Las réplicas vuelven a los 12 s y se registran al momento, pero no quedan disponibles hasta entre 4 y 7 s después. Necesitan los metadatos que incluyen su registro, y el líder de Raft tarda en volver a conectar con ellas: gRPC espera cada vez más entre intentos, desde 1 s hasta 120 s. Con 12 s de caída, el intento siguiente toca hacia los 16 s.
- **Truncamiento.** Solo en la ejecución 1 tenían las que vuelven registros que descartar, tres cada una; en las demás no había nada que truncar.

## Hallazgos no previstos

- **La espera entre conexiones crece con la duración de la caída.** Tras 12 s de caída el retraso es de unos segundos; tras una de varios minutos podría llegar a dos. No afecta a lo confirmado, pero alarga el tiempo con menos copias. ADR-022 propone un máximo de 1 s.
- **Peticiones de ISR repetidas.** La líder pide la entrada de una réplica que ya está al día pero sigue cercada, y el controlador la rechaza: 19, 6, 10, 6 y 8 veces.

## Conclusión e incertidumbre

- **Conclusión:** al caer a la vez la líder y una seguidora, otra réplica confirma escrituras entre 6 y 7,5 s después, sin perder nada confirmado. Las dos vuelven como seguidoras.
- **Límites:** una sola máquina; una partición; versión sin el máximo de ADR-022.
- **Incertidumbre restante:** cuánto tarda la vuelta con el máximo de 1 s; hace falta otro experimento.
- **Acciones:** limitar la espera entre conexiones (ADR-022) y no pedir la entrada de una réplica cercada.
