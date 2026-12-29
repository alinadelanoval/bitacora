# EXP-016: F15, cinco caídas seguidas de la líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F15`, W5-RF4
- **Afirmación bajo prueba:** cinco caídas seguidas de quien lidere en cada momento, cada una con su vuelta, no pierden ninguna escritura confirmada ni dejan la partición sin líder.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-23, en la revisión de #123, antes de ejecutar. Dato añadido el 2026-12-29.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende. Sin la readmisión, el ISR pierde una réplica en cada caída y, tras la tercera, queda solo la líder: la partición rechaza las escrituras con `NOT_ENOUGH_REPLICAS`.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Cinco ventanas sin escrituras `ok`, de entre 5 y 7 s cada una.** Cada caída repite lo de EXP-015: cerco y `LeaderChange` con la época siguiente. La época acaba en 6.
3. **Antes de cada caída, el ISR tiene al menos tres réplicas.** El nodo que vuelve lo hace 8 s después de caer y la siguiente caída llega 5 s después. En ese tiempo se registra, se descerca, trunca, alcanza a la líder y entra en el ISR.
4. **Cada antigua líder trunca lo que no se confirmó.** Al volver, las cuatro réplicas acaban con el mismo log, que se compara al terminar.
5. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 90` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** cinco veces: `kill` de la líder del momento, 8 s, `restart` y 5 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-016-f15-cinco-caidas/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 90 \
    -scenario scripts/experiments/scenarios/f15-cinco-caidas.txt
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

Las ejecuciones 3, 4 y 5 figuran como `7be4638-dirty` en `config.json`: se lanzaron mientras se editaban documentos en el mismo árbol de trabajo (`docs/informe/` y `evidence/README.md`; en la 5, también registros de experimentos). No había cambios en el código.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-016`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde el paso del fallo.

## Resultado

| Predicción | Observado (5 ejecuciones, 25 caídas) | ¿Se cumple? |
|---|---|---|
| 1. Ninguna pérdida ni dos historias | I-01 a I-04 e I-08 `verified` en las cinco | Sí |
| 2. Cinco ventanas sin `ok` de 5 a 7 s; la época acaba en 6 | Cinco ventanas por ejecución, de 5,90 a 8,41 s: 13 de 25 dentro del plazo; época final 6 | **En parte** |
| 3. Antes de cada caída, al menos tres réplicas en el ISR | Cuatro antes de 24 caídas y tres antes de una | Sí |
| 4. Las cuatro réplicas acaban con el mismo log | El mismo final de log y el mismo high watermark en las cuatro; no se comparó el contenido byte a byte | Sí, con esa salvedad |
| 5. Las indeterminadas, como mucho una vez; ninguna `fail` en el log | 6, 10, 7, 9 y 7 en el log; ninguna repetida; ninguna `fail` | Sí |

| Ejecución | Ventanas sin `ok` (s) | De la vuelta a entrar en el ISR (s) | Indeterminadas (en el log) | Ritmo antes → después (ok/s) |
|---|---|---|---|---|
| 1 | 7,37, 7,37, 7,36, 7,36, 7,35 | 3,0, 2,0, 2,1, 1,0, 2,1 | 2472 (6) | 3457 → 3691 |
| 2 | 6,42, 8,41, 6,41, 6,41, 6,42 | 2,0, 2,1, 3,0, 1,1, 1,1 | 2548 (10) | 4024 → 3828 |
| 3 | 8,38, 6,88, 7,37, 7,36, 6,36 | 3,0, 1,0, 2,1, 1,0, 2,0 | 2432 (7) | 3764 → 3547 |
| 4 | 5,93, 5,93, 5,90, 6,39, 6,39 | **11,0**, 2,0, 1,1, 1,0, 2,0 | 2367 (9) | 3332 → 3241 |
| 5 | 6,87, 7,37, 6,36, 7,35, 7,35 | 3,1, 3,0, 2,1, 3,1, 3,0 | 2348 (7) | 3906 → 3808 |

**Diferencias con la predicción.** El cerco llega como se esperaba, entre 5,4 y 6,4 s después de la caída, salvo cuando cae también el controlador (la segunda caída de la ejecución 2 y la primera de la 3), que añade cerca de 1 s. A eso se suma, en varias ventanas, hasta 1 s hasta que la carga encuentra a la líder nueva. La predicción contaba solo el cerco.

## Hallazgos no previstos

- **Un nodo volvió tarde y quedaron dos copias.** En la ejecución 4, n1 arrancó 8 s después de caer y tardó otros 8 s en estar disponible. La segunda caída llegó antes, y el ISR bajó a dos réplicas, el mínimo para confirmar, hasta que n1 entró 11 s después de arrancar. No se perdió nada. La causa es la espera de gRPC entre conexiones, la misma que en EXP-051 y EXP-052.
- **Peticiones de ISR repetidas** mientras la réplica sigue cercada: 40, 52, 44, 55 y 51 rechazos.
- **Unas 480 escrituras indeterminadas por caída,** por la misma causa que en EXP-015: la carga cuenta así cada conexión rechazada.

## Conclusión e incertidumbre

- **Conclusión:** cinco caídas seguidas de la líder no pierden ninguna escritura confirmada, y el clúster acaba con las cuatro réplicas sincronizadas. El ritmo final es parecido al inicial.
- **Límites:** una sola máquina; una partición; versión sin el máximo de ADR-022.
- **Incertidumbre restante:** con caídas más seguidas que el tiempo de vuelta, el ISR podría quedar por debajo del mínimo y la partición dejaría de confirmar.
- **Acciones:** limitar la espera entre conexiones (ADR-022).
