# EXP-055: caen dos seguidoras a la vez, el prototipo y la versión Go

- **Fase / implementación:** comparación: prototipo Ray (`prototype/`) y versión Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-92 (#93); RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** el de este registro; las dos versiones salen del mismo commit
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
- **Tres configuraciones, cinco repeticiones de cada una:**
  - `ray-N`: el prototipo, tres réplicas en un nodo Ray local, con `scripts/experiments/leader_loss.py`;
  - `go3-N`: la versión Go con tres procesos `bitacorad`, la misma topología;
  - `go5-N`: la versión Go con cinco procesos, para ver qué cambia al poder tolerar dos fallos de Raft.
- **Recursos:** `resources.json` con [`resources.py`](../../../scripts/experiments/resources.py). En el prototipo, el gateway y todos sus descendientes (incluidos los procesos de Ray); en la versión Go, los procesos `bitacorad`, desde que empieza la carga. El arranque es, en el prototipo, desde que se lanza el gateway hasta que acepta conexiones; en la versión Go, desde el primer `nodo arrancado` hasta el último `nodo disponible` de los logs.
- **Comandos de reproducción:**

  ```sh
  python scripts/experiments/leader_loss.py --out evidence/phase-3-comparison/EXP-055-dos-seguidoras/runs/ray-N --acks all --duration 30 --kill-after 5 --kill two-followers
  go run ./scripts/experiments/scenario -nodes 3 -workload tools/loadgen/workloads/w5.json -duration 30 \
    -scenario scripts/experiments/scenarios/dos-fallos-seguidoras.txt -out evidence/phase-3-comparison/EXP-055-dos-seguidoras/runs/go3-N
  ```

  `go5-N` es el segundo comando con `-nodes 5`. Mientras corre la versión Go, `python scripts/experiments/resources.py bitacorad 40 …/resources.json`.

## Evidencia

## Resultado

## Hallazgos no previstos

## Conclusión e incertidumbre
