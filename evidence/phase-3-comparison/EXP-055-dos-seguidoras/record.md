# EXP-055: caen dos seguidoras a la vez, el prototipo y la versión Go

- **Fase / implementación:** comparación: prototipo Ray (`prototype/`) y versión Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-92 (#93); RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** `5dfda6a`; las dos versiones salen del mismo commit
- **Escenario (ID) y workload:** dos fallos simultáneos, W5
- **Afirmación bajo prueba:** con tres réplicas, la caída de dos seguidoras deja a la líder sola. El prototipo sigue confirmando con una sola copia, porque su ISR puede quedarse en la líder; la versión Go deja de confirmar, porque `min.insync.replicas` 2 no se cumple. Es la diferencia de garantía entre las dos versiones.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno.

1. **Ninguna pérdida en ninguna.** `verified` en I-01 a I-04 e I-08 en las 15 ejecuciones: nadie cae después, así que lo confirmado con una sola copia no se llega a perder. El riesgo del prototipo no lo ve el Checker en este escenario; lo vería si después cayera la líder.
2. **Prototipo: sigue confirmando.** Tras el fallo, entre 1 y 4 s sin escrituras `ok` (el plazo de replicación, 2 s, más la propuesta del ISR al `Controller`); después vuelve a confirmar con el ISR reducido a la líder. Ray reinicia los actores caídos, que pueden volver al ISR antes del final.
3. **Go con tres nodos: deja de confirmar hasta el final.** Quedan uno de tres votantes de Raft: sin mayoría no se cerca a nadie y el ISR no cambia, así que cada escritura espera a dos réplicas muertas y vence su plazo. Ninguna escritura `ok` desde el fallo hasta el final; todas `indeterminate` o `fail`.
4. **Go con cinco nodos: deja de confirmar y lo dice.** Raft conserva la mayoría y cerca a las dos seguidoras entre 5,5 y 8,5 s después; el ISR queda en la líder, por debajo de `min.insync.replicas` 2, y las escrituras se rechazan con `NOT_ENOUGH_REPLICAS` (`fail`). Ninguna `ok` desde el fallo hasta el final.

## Configuración y procedimiento

- **Entorno:** una máquina, las dos versiones ejecutadas una detrás de otra, en las condiciones de la comparación de [`evidence/README.md`](../../README.md#condiciones-comunes): carga W5 (`tools/loadgen/workloads/w5.json`, factor de replicación 3, `acks=all`, 4 escritores sin reintentos, plazo de 5 s), sin `fsync` por lote.
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Tres configuraciones, cinco repeticiones de cada una:**
  - `ray-N`: el prototipo, tres réplicas en un nodo Ray local, con `scripts/experiments/leader_loss.py`;
  - `go3-N`: la versión Go con tres procesos `bitacorad`, la misma topología;
  - `go5-N`: la versión Go con cinco procesos, para ver qué cambia al poder tolerar dos fallos de Raft.
- **Recursos:** `resources.json` con [`resources.py`](../../../scripts/experiments/resources.py). En el prototipo, el gateway y todos sus descendientes (incluidos los procesos de Ray); en la versión Go, los procesos `bitacorad`, desde que empieza la carga. El arranque es, en el prototipo, desde que se lanza el gateway hasta que acepta conexiones; en la versión Go, desde el primer `nodo arrancado` hasta el último `nodo disponible` de los logs.
- **Revisión de la predicción:** versionada en `5dfda6a` antes de ejecutar, pero
  ejecutada sin la aprobación previa de la revisora que pide el procedimiento.
- **Comandos de reproducción:**

  ```sh
  python scripts/experiments/leader_loss.py --out evidence/phase-3-comparison/EXP-055-dos-seguidoras/runs/ray-N --acks all --duration 30 --kill-after 5 --kill two-followers
  go run ./scripts/experiments/scenario -nodes 3 -workload tools/loadgen/workloads/w5.json -duration 30 \
    -scenario scripts/experiments/scenarios/dos-fallos-seguidoras.txt -out evidence/phase-3-comparison/EXP-055-dos-seguidoras/runs/go3-N
  ```

  `go5-N` es el segundo comando con `-nodes 5`. Mientras corre la versión Go, `python scripts/experiments/resources.py bitacorad 40 …/resources.json`.

## Evidencia

`runs/` contiene, por ejecución, la configuración, los fallos, el resumen del
LoadGen, el veredicto del Checker, los recursos y los registros de los nodos.
Los historiales están en el Release
[`evidencia-EXP-055`](https://github.com/alinadelanoval/bitacora/releases/tag/evidencia-EXP-055),
con su huella en [`SHA256SUMS`](SHA256SUMS); cómo descargarlos y comprobarlos,
en [`../README.md`](../README.md#historiales).

Las 15 ejecuciones que cuentan son del 2026-12-27. Las 14 del 2026-12-22 que
terminaron se apartaron en `afectadas-por-el-ritmo/`, porque el equipo iba
frenado: el ritmo **anterior** al fallo estaba por debajo de la mitad de la
mediana de EXP-053. El veredicto del Checker y el comportamiento tras el fallo
son los mismos en los dos grupos. `no-arrancaron/go3-3` no llegó a lanzar la
carga.

## Resultado

Mediana de cinco ejecuciones y, entre paréntesis, mínimo y máximo.

| Medida | Prototipo Ray | Go, 3 nodos | Go, 5 nodos |
|---|---|---|---|
| Escrituras `ok` desde 0,5 s después del fallo | 16 155 (15 942–17 757) | 0 | 0 |
| Tiempo sin escrituras `ok`, s | 1,87 (1,85–1,87) | Hasta el final | Hasta el final |
| Escrituras `fail` (`NOT_ENOUGH_REPLICAS`) | 0 | 0 | 1 144 (1 064–1 147) |
| Escrituras indeterminadas | 0 | 20 (20–20) | 8 (8–8) |

| Predicción | Resultado |
|---|---|
| 1. Ninguna pérdida | Se cumple: `verified` en I-01 a I-04 e I-08 en las 15 |
| 2. El prototipo sigue confirmando | Se cumple, tras 1,9 s |
| 3. Go con tres nodos deja de confirmar | Se cumple: ninguna `ok`; todas indeterminadas |
| 4. Go con cinco nodos deja de confirmar y lo dice | Se cumple: cerca a las dos entre 5,9 y 7,4 s después y rechaza con `NOT_ENOUGH_REPLICAS` |

## Hallazgos no previstos

- La carga ve el primer rechazo a los 10,1 s, no al cercar: las escrituras en
  curso esperan su plazo de 5 s, y la segunda tanda vence también antes de que
  la carga lo note.

## Conclusión e incertidumbre

Es la diferencia de garantías más clara entre las dos versiones. Con una sola
copia viva, el prototipo sigue diciendo «confirmado»: gana disponibilidad, y
perdería esas escrituras si cayera también la líder. La versión Go exige dos
copias y deja de confirmar. Con cinco votantes, además, lo dice con un error; con
tres, el cliente solo ve plazos vencidos, porque Raft se queda sin mayoría.

El escenario no mata después a la líder, así que la pérdida en el prototipo se
deduce de su regla de confirmación y no se ha observado.
