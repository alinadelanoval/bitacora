# EXP-050: dos fallos simultáneos, caen dos seguidoras

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** `0e6a2d1` (rama de las predicciones); requisitos previos abajo
- **Escenario (ID) y workload:** dos fallos, W5-RF4
- **Afirmación bajo prueba:** con factor de replicación 4 y `min.insync.replicas` 2, la caída simultánea de dos seguidoras no pierde ninguna escritura confirmada y, tras sacarlas del ISR, la partición sigue aceptando escrituras con la líder y la seguidora que quedan.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno: se puede ejecutar con el código actual, porque las seguidoras no vuelven.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **La confirmación se detiene hasta que salen del ISR.** Igual que en EXP-010, entre 5 y 7 s. Si sus sesiones vencen en la misma revisión, un solo `IsrChange` deja el ISR en dos réplicas; si no, dos seguidos, con 500 ms entre ellos.
3. **Entre 4 y 8 escrituras indeterminadas, que acaban en el log.** Por el mismo motivo que en EXP-010.
4. **La partición sigue con dos réplicas.** El ISR queda en la líder y una seguidora, que cumple `min.insync.replicas`: ninguna escritura recibe `NOT_ENOUGH_REPLICAS`, y el ritmo queda dentro de un 20 % del de F0.
5. **Raft no se interrumpe.** Quedan tres votantes de cinco. Si uno de los nodos caídos era el controlador, se añade una elección y el cerco llega entre 6 y 8 s después.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` de dos seguidoras a la vez, a los 5 s.
- **Revisión de la predicción:** versionada en `0e6a2d1` antes de ejecutar
  (es la versión ejecutada). La revisora la aprobó el
  2026-12-23 (#123), después de las ejecuciones; el procedimiento pide
  aprobarla antes.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-050-dos-fallos-seguidoras/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/dos-fallos-seguidoras.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `0e6a2d1`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `history.ndjson.gz`: cada escritura (invocación, resultado, latencia, offset) y cada lectura;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo, donde están el cerco (`nodo cercado por falta de heartbeats`), los cambios de ISR (`ISR reducido`), de líder (`líder cambiado`) y de controlador (`controlador activo`).

Las medidas de las tablas salen de esos archivos: la ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas; los tiempos se cuentan desde el paso del fallo en `faults.ndjson`; el ritmo «antes» es el de las escrituras `ok` desde el segundo 1 hasta el fallo, y el ritmo «después», el de los 8 últimos segundos.

## Resultado

- **Resultado observado:**

  | Predicción | Predicho | Observado (5 ejecuciones) | ¿Se cumple? |
  |---|---|---|---|
  | 1. Ninguna pérdida | I-01 a I-04 `verified` | `verified` en las cinco, también I-08 | Sí |
  | 2. Ventana sin `ok` | entre 5 y 7 s | 6,38, 7,43, 7,41, 6,88, 6,91 s | 3 de 5; las otras dos, 7,4 s, con el controlador entre los caídos (predicción 5) |
  | 2. Uno o dos `IsrChange` | uno, o dos separados 500 ms | dos (5,88 y 6,38 s) en la ejecución 1; uno en las demás | Sí |
  | 3. Indeterminadas | entre 4 y 8, en el log | 4 en las cinco, las 4 en el log | Sí |
  | 4. Sigue con dos réplicas | ISR de 2, ningún `NOT_ENOUGH_REPLICAS`, ritmo a ±20 % | ISR {n1, n4}, ningún error; después / antes: 1,38, 1,21, 1,47, 1,32, 1,20 | En parte: el ritmo **sube** más de un 20 % en tres |
  | 5. Raft sigue; con el controlador caído, cerco entre 6 y 8 s | tres votantes de cinco | Raft siguió en las cinco; con el controlador caído (2 a 5), cerco a los 7,38, 7,37, 6,88, 6,88 s | Sí |

- **Por ejecución:**

| Ejecución | Cambios de ISR (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Ritmo antes → después (ok/s) | ¿Cayó el controlador? |
|---|---|---|---|---|---|
| 1 | 5,88 y 6,38 | 6,38 | 4 (4) | 3782 → 5214 | no |
| 2 | 7,38 | 7,43 | 4 (4) | 3630 → 4408 | sí |
| 3 | 7,38 | 7,41 | 4 (4) | 3316 → 4868 | sí |
| 4 | 6,88 | 6,88 | 4 (4) | 3681 → 4864 | sí |
| 5 | 6,88 | 6,91 | 4 (4) | 3631 → 4375 | sí |

- **Propiedades:** `I-01`, `I-02`, `I-03`, `I-04` e `I-08` `verified` en las cinco ejecuciones.
- **Versión ejecutada:** `0e6a2d1`, que **no** incluye el cambio que hace nacer las particiones con la época de líder 1. Por eso las épocas observadas son una menos que las predichas (0 → 1 en lugar de 1 → 2); la regla es la misma.
- **Diferencias con la predicción:** el ritmo después del fallo no queda dentro de un 20 % del de antes, sino entre un 20 % y un 47 % **por encima**. La predicción solo pensaba en que no bajara.

## Hallazgos no previstos

- **Con dos seguidoras menos, se escribe más deprisa.** Cada confirmación espera a una sola seguidora en lugar de a tres, y en una sola máquina hay dos procesos menos compitiendo por la CPU. Las dos causas se mezclan aquí; separarlas pediría repetir el experimento con los nodos en máquinas distintas. A cambio, la partición queda con dos copias: una caída más la deja por debajo de `min.insync.replicas` y sin escrituras (la regla de durabilidad, no la de disponibilidad).
- **El controlador cayó en cuatro de cinco ejecuciones.** El escenario elige dos seguidoras de la partición; con cinco nodos y un controlador cualquiera, a menudo una de ellas lo es. Por eso este experimento cubre en la práctica los dos casos de la predicción 5.

## Conclusión e incertidumbre

- **Conclusión:** Bitácora tolera la caída simultánea de dos seguidoras de una partición, que es el nivel de fallos que pide el curso: Raft sigue con tres votantes, el ISR baja a dos réplicas en uno o dos cambios, las escrituras se reanudan a los 6,4 a 7,4 s y no se pierde ninguna confirmada.
- **Límites:** una sola máquina; una partición; los nodos no vuelven; no se mide qué pasa si cae una tercera réplica.
- **Incertidumbre restante:** cuánto del aumento de ritmo se debe a esperar menos copias y cuánto a la CPU liberada.
- **Acciones:** ninguna sobre el código.
