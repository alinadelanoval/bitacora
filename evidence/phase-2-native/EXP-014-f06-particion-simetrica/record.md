# EXP-014: F6, partición simétrica con la líder en el grupo menor

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F6`, W5-RF4
- **Afirmación bajo prueba:** con la red partida en dos grupos de dos y tres nodos y la líder en el de dos, solo el grupo de tres confirma escrituras, y al reparar las cinco réplicas convergen a una sola historia.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-23, en la revisión de #122, antes de ejecutar. Dato añadido el 2026-12-29.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **El grupo de dos no confirma nada.** La líder sigue teniendo en su ISR a las dos réplicas del otro grupo, que no le piden: su HW no avanza. Si el controlador estaba en el grupo de dos, pierde el liderazgo de Raft a los 500 ms.
3. **El grupo de tres elige líder y confirma.** El controlador de ese grupo, el que había o uno nuevo, cerca a los dos nodos del otro tras su plazo de sesión y escribe un `LeaderChange` a una de sus dos réplicas, con la época 2 y un ISR de dos réplicas, que cumple `min.insync.replicas`. Si hubo cambio de controlador, el cerco llega entre 6 y 8 s después del corte; si no, entre 5 y 6,5 s.
4. **La carga no se queda con la líder aislada, pero tarda dos plazos.** La carga pregunta `GetMetadata` a todas sus semillas a la vez y se queda con la respuesta de mayor época ([`tools/loadgen/router.go`](../../../tools/loadgen/router.go)), así que una antigua líder aislada no la retiene. Pero solo pregunta cuando una escritura falla: las escrituras en curso en el corte esperan su plazo de 5 s en la antigua líder y vencen como indeterminadas; en ese momento todavía no hay cerco, todos los nodos responden con la época 1 y la carga vuelve a la antigua líder; el segundo plazo vence hacia los 10 s, ya después del cerco, y la carga encuentra la época 2. Se predice una ventana sin escrituras `ok` de entre 9,5 y 11 s (el cerco llega como muy tarde a los 8 s aunque cambie el controlador), y del orden de ocho escrituras indeterminadas (dos por escritor). Solo si el cerco llegara antes de que venzan las primeras escrituras la ventana sería de entre 5 y 6,5 s.
5. **Al reparar, el ISR vuelve a tener cuatro réplicas.** Los dos nodos aislados se descercan, pasan a seguidoras, truncan lo que no se confirmó, alcanzan a la líder y entran de nuevo en el ISR, en menos de 5 s tras la reparación.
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
- **Disparador y momento del fallo:** el corte `partition old,other | rest` a los 5 s, durante 12 s, y `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-014-f06-particion-simetrica/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f06-particion-simetrica.txt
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

Las ejecuciones 4 y 5 figuran como `7be4638-dirty` en `config.json`: se lanzaron mientras se editaban documentos en el mismo árbol de trabajo (`docs/informe/` y `evidence/README.md`). No había cambios en el código.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-014`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde el paso del fallo.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Ninguna pérdida ni dos historias | I-01 a I-04 e I-08 `verified` en las cinco | Sí |
| 2. El grupo de dos no confirma nada | Al volver, n1 y n2 descartan entre 5 y 8 registros sin confirmar; ninguna escritura `ok` durante el corte hasta que hay líder nueva | Sí |
| 3. El grupo de tres elige líder: entre 5 y 6,5 s, o entre 6 y 8 s si cambia el controlador | 5,88 y 5,87 s sin cambio (ejecuciones 2 y 3); 7,38, 7,37 y 7,38 s con cambio; época 2, ISR {n3, n4} | Sí |
| 4. Ventana de 9,5 a 11 s y unas ocho indeterminadas | 10,11 s y 8 indeterminadas en las cinco | Sí |
| 5. ISR de cuatro réplicas en menos de 5 s tras reparar | Entre 0,08 y 0,10 s | Sí |
| 6. Las indeterminadas, como mucho una vez | 0, 1, 0, 0 y 3 en el log; ninguna repetida | Sí |

| Ejecución | ¿Cambió el controlador? | Líder nueva (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Ritmo antes → después (ok/s) |
|---|---|---|---|---|---|
| 1 | Sí | 7,38 | 10,11 | 8 (0) | 3974 → 4117 |
| 2 | No | 5,88 | 10,11 | 8 (1) | 3842 → 3656 |
| 3 | No | 5,87 | 10,11 | 8 (0) | 3744 → 3520 |
| 4 | Sí | 7,37 | 10,11 | 8 (0) | 3802 → 3262 |
| 5 | Sí | 7,38 | 10,11 | 8 (3) | 3471 → 3840 |

## Hallazgos no previstos

- **La otra superviviente también trunca.** En las ejecuciones 2 y 3, n4 tenía dos registros sin confirmar que n3, la líder nueva, no tenía, y los descartó antes de copiar de ella. Es el truncamiento por época actuando entre dos réplicas que nunca estuvieron aisladas.
- **Algún cambio de ISR se rechaza al reparar.** Entre cero y dos por ejecución: la líder pide la entrada de una réplica mientras todavía está cercada, o con una época de partición que acaba de cambiar, y la repite después.

## Conclusión e incertidumbre

- **Conclusión:** con la red partida en dos y tres nodos, solo el lado con mayoría confirma. Al reparar queda una sola historia, y las cuatro réplicas vuelven a estar sincronizadas en una décima de segundo.
- **La ventana la marca la carga, no la elección.** La líder nueva está lista a los 6 o 7,4 s, pero la carga vuelve a escribir a los 10,1 s, cuando vence su segundo plazo de 5 s. Un cliente con plazos más cortos se recuperaría antes.
- **Límites:** una sola máquina; una partición; la antigua líder está siempre en el grupo de dos.
- **Acciones:** ninguna sobre el código.
