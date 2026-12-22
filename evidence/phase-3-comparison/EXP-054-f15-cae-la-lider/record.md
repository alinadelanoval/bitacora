# EXP-054: cae la líder de la partición, el prototipo y la versión Go

- **Fase / implementación:** comparación: prototipo Ray (`prototype/`) y versión Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-92 (#93); RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`
- **Commit / versión:** el de este registro; las dos versiones salen del mismo commit
- **Escenario (ID) y workload:** F15, W5
- **Afirmación bajo prueba:** las dos versiones sobreviven a la caída de la líder sin perder escrituras confirmadas; el prototipo se recupera antes, porque Ray detecta la muerte del proceso al momento, y la versión Go tarda lo que su plazo de sesión, que es lo que le permite no depender de quién la detecta.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno.

Referencia: EXP-002 (prototipo, 1,9 s sin escrituras `ok`, 4 indeterminadas) y EXP-015 (Go con cinco nodos, de 5,9 a 8,4 s).

1. **Ninguna pérdida.** `verified` en I-01 a I-04 e I-08 en las 15 ejecuciones.
2. **Tiempo sin escrituras `ok`.** Prototipo: entre 1 y 3 s, porque el `Controller` se entera por Ray de que el actor murió y promueve a otra del ISR. Go: entre 5,5 y 8,5 s, el plazo de sesión (6 s) más una revisión del controlador; si la líder era también el controlador, se suma una elección de Raft y queda en la parte alta.
3. **Indeterminadas.** Prototipo: unas 4, las que estaban en curso. Go: cientos, como en EXP-015, porque cada escritor reintenta contra la líder muerta hasta que se nombra otra.
4. **Con tres nodos Go, la caída de la líder que es además controlador sigue teniendo mayoría** (dos de tres), así que la partición se recupera en todos los casos.
5. **Después, el ritmo vuelve.** En las dos versiones, el ritmo de los 8 últimos segundos está dentro de un 25 % del anterior al fallo.

## Configuración y procedimiento

- **Entorno:** una máquina, las dos versiones ejecutadas una detrás de otra, en las condiciones de la comparación de [`evidence/README.md`](../../README.md#condiciones-comunes): carga W5 (`tools/loadgen/workloads/w5.json`, factor de replicación 3, `acks=all`, 4 escritores sin reintentos, plazo de 5 s), sin `fsync` por lote.
- **Tres configuraciones, cinco repeticiones de cada una:**
  - `ray-N`: el prototipo, tres réplicas en un nodo Ray local, con `scripts/experiments/leader_loss.py`;
  - `go3-N`: la versión Go con tres procesos `bitacorad`, la misma topología;
  - `go5-N`: la versión Go con cinco procesos, para ver qué cambia al poder tolerar dos fallos de Raft.
- **Recursos:** `resources.json` con [`resources.py`](../../../scripts/experiments/resources.py). En el prototipo, el gateway y todos sus descendientes (incluidos los procesos de Ray); en la versión Go, los procesos `bitacorad`, desde que empieza la carga. El arranque es, en el prototipo, desde que se lanza el gateway hasta que acepta conexiones; en la versión Go, desde el primer `nodo arrancado` hasta el último `nodo disponible` de los logs.
- **Comandos de reproducción:**

  ```sh
  python scripts/experiments/leader_loss.py --out evidence/phase-3-comparison/EXP-054-f15-cae-la-lider/runs/ray-N --acks all --duration 30 --kill-after 5 --kill leader
  go run ./scripts/experiments/scenario -nodes 3 -workload tools/loadgen/workloads/w5.json -duration 30 \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt -out evidence/phase-3-comparison/EXP-054-f15-cae-la-lider/runs/go3-N
  ```

  `go5-N` es el segundo comando con `-nodes 5`. Mientras corre la versión Go, `python scripts/experiments/resources.py bitacorad 40 …/resources.json`.

## Evidencia

## Resultado

## Hallazgos no previstos

## Conclusión e incertidumbre
