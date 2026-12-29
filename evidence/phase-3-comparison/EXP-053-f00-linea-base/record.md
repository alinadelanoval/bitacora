# EXP-053: línea base, el prototipo y la versión Go sin fallos

- **Fase / implementación:** comparación: prototipo Ray (`prototype/`) y versión Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-92 (#93); RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`
- **Commit / versión:** `5dfda6a`; las dos versiones salen del mismo commit
- **Escenario (ID) y workload:** F0, W5
- **Afirmación bajo prueba:** con la misma carga y sin fallos, la versión Go confirma más escrituras por segundo, con menos latencia y con menos memoria que el prototipo, porque cada escritura no pasa por las llamadas entre actores de Ray ni por Python.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno.

Referencia: EXP-001 midió el prototipo con esta carga (unas 720 escrituras `ok`/s, p50 de 5,3 ms) y la campaña de la versión Go con cinco nodos y W5-RF4 (unas 3 900/s, p50 de 0,8 ms).

1. **Las dos versiones, sin anomalías.** El Checker da `verified` en I-01 a I-04 e I-08 en las 15 ejecuciones; ninguna escritura `fail` ni `indeterminate`.
2. **Ritmo.** Prototipo: entre 600 y 850 escrituras `ok`/s. Go con tres nodos: entre 3 000 y 5 500/s, al menos cuatro veces más. Go con cinco nodos y la misma partición de tres réplicas: dentro de un 15 % del de tres nodos, porque los dos nodos de más no guardan la partición.
3. **Latencia de las confirmadas.** Prototipo: p50 entre 4 y 7 ms, p99 por debajo de 15 ms. Go: p50 por debajo de 1,5 ms y p99 por debajo de 3 ms.
4. **Arranque.** Prototipo: entre 5 y 10 s, por arrancar Ray. Go: menos de 3 s, de los que la mayor parte es la primera elección de Raft.
5. **Recursos.** Prototipo: más de 700 MB de memoria residente entre todos sus procesos y más de 10 procesos. Go: menos de 200 MB con tres nodos y menos de 300 MB con cinco. La CPU por escritura confirmada, al menos tres veces menor en Go.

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
  python scripts/experiments/leader_loss.py --out evidence/phase-3-comparison/EXP-053-f00-linea-base/runs/ray-N --acks all --duration 30 --kill-after 0
  go run ./scripts/experiments/scenario -nodes 3 -workload tools/loadgen/workloads/w5.json -duration 30 \
    -scenario scripts/experiments/scenarios/f00-sin-fallos.txt -out evidence/phase-3-comparison/EXP-053-f00-linea-base/runs/go3-N
  ```

  `go5-N` es el segundo comando con `-nodes 5`. Mientras corre la versión Go, `python scripts/experiments/resources.py bitacorad 40 …/resources.json`.

## Evidencia

`runs/` contiene, por ejecución, la configuración, los fallos, el resumen del
LoadGen, el veredicto del Checker, los recursos y los registros de los nodos.
Los historiales están en el Release
[`evidencia-EXP-053`](https://github.com/alinadelanoval/bitacora/releases/tag/evidencia-EXP-053),
con su huella en [`SHA256SUMS`](SHA256SUMS); cómo descargarlos y comprobarlos,
en [`../README.md`](../README.md#historiales).

## Resultado

Mediana de cinco ejecuciones y, entre paréntesis, mínimo y máximo.

| Medida | Prototipo Ray | Go, 3 nodos | Go, 5 nodos |
|---|---|---|---|
| Escrituras `ok` por segundo | 763 (739–790) | 4 189 (3 969–4 269) | 4 449 (4 400–4 461) |
| Latencia p50, ms | 4,89 (4,82–5,05) | 0,84 (0,82–0,88) | 0,79 (0,79–0,79) |
| Latencia p95, ms | 6,67 (6,44–7,40) | 1,33 (1,30–1,41) | 1,31 (1,30–1,34) |
| Latencia p99, ms | 8,42 (7,64–11,13) | 1,74 (1,70–1,83) | 1,66 (1,66–1,74) |
| Arranque, s | 2,4 (2,3–3,6) | 2,0 (2,0–2,0) | 2,0 (2,0–2,0) |
| Memoria residente máxima, MB | 1 480 (1 425–1 514) | 79 (76–82) | 130 (128–130) |
| CPU por escritura confirmada, ms | 3,47 (3,31–3,55) | 0,68 (0,67–0,69) | 0,69 (0,68–0,69) |
| Procesos | 12 | 3 | 5 |

| Predicción | Resultado |
|---|---|
| 1. Sin anomalías | Se cumple: `verified` en I-01 a I-04 e I-08 en las 15; ninguna `fail` ni `indeterminate` |
| 2. Ritmo | Se cumple: 5,5 veces más escrituras en Go con tres nodos; con cinco, un 6 % más que con tres |
| 3. Latencia | Se cumple |
| 4. Arranque | **No se cumple en el prototipo:** arranca en 2,3 a 3,6 s, no en 5 a 10. Go, en 2,0 s, sí |
| 5. Recursos | Se cumple: 19 veces menos memoria y 5 veces menos CPU por escritura en Go con tres nodos |

## Hallazgos no previstos

- El arranque de las dos versiones es parecido. La estimación de 5 a 10 s para
  Ray era demasiado alta en esta máquina.
- Con cinco nodos el ritmo es algo mayor que con tres, sin que se haya buscado
  la causa. La diferencia es menor que el 15 % predicho.

## Conclusión e incertidumbre

Con la misma carga, topología y máquina, la versión Go confirma unas cinco veces
más escrituras por segundo, con menos latencia y mucha menos memoria. No dice
cuánto se debe al lenguaje, al número de procesos o al diseño: el prototipo pasa
cada escritura por un gateway y por llamadas entre actores, y la versión Go no.
Cuatro escritores no buscan el máximo de ninguna de las dos. Una sola máquina.
