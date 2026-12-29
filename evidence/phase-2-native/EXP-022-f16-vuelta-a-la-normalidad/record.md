# EXP-022: F16, vuelta a la normalidad tras una sobrecarga

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-87 (#104), BIT-91 (#92); ADR-020
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-04`
- **Escenario (ID) y workload:** `F16`, W5-RF4 y, durante 20 s, W8-SOBRECARGA
- **Commit / versión:** `62f3e3a`
- **Afirmación bajo prueba:** cuando la sobrecarga termina, la carga normal recupera su ritmo y su latencia en segundos y sin intervención, y la memoria de los nodos no crece con la carga. EXP-037 midió los rechazos, pero no la recuperación ni la memoria.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-29; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-29, en la revisión de #181.
- **Cambios tras la aprobación:** 2026-12-29, antes de la primera ejecución. `overload.py` mide con `elapsed_us`, que es monotónico, y no restando horas: el reloj de la máquina puede saltar (EXP-041), y un salto al final de la sobrecarga falsearía `recovery_s`. Las predicciones no cambian. Las ejecuciones previas se midieron con la hora.
- **Ejecuciones previas a la predicción.** Con otro guion, tres veces sobre `831680a`: la carga normal pasó de unas 3700 a unas 700 escrituras `ok`/s durante la sobrecarga y volvió a más de 3100 a los 2 s; memoria máxima de 126 MiB. Con `overload.py`, dos veces. Con la máquina libre se recuperó en el primer segundo, con 127 MiB; con otro programa ocupándola, a los 14 s, con 139 MiB. No cuentan como repeticiones.

El límite de escrituras en espera acota la cola de cada nodo: al irse la
sobrecarga queda poco trabajo pendiente, y la carga normal no tiene que esperar
a que se vacíe.

1. **I-01 a I-04, I-08 y AI-04 `verified`** en el historial de la carga normal, y ninguna de sus escrituras se rechaza.
2. **Durante la sobrecarga, el ritmo normal baja a entre 400 y 1200 `ok`/s,** con p99 por debajo de 30 ms: las aceptadas esperan más, pero de forma acotada.
3. **La recuperación tarda 5 s como mucho:** `recovery_s`, el primer segundo entero con al menos el 80 % del ritmo de antes, es 5 o menos.
4. **Después, el p99 es menos del doble del de antes.**
5. **La memoria residente de los cinco nodos juntos no pasa de 200 MiB.**
6. **Entre el 0,5 % y el 5 % de la segunda carga se rechaza** con `RESOURCE_EXHAUSTED`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Workload:** W5-RF4 durante 60 s; a los 15 s, W8-SOBRECARGA (128 escritores) durante 20 s.
- **Límite:** `--max-pending-writes 50`, como EXP-037, para que la sobrecarga llegue con una sola máquina.
- **Medidas que no da el Checker:** `overload/result.json` y `overload/resources.json`, que escribe `overload.py`.
- **Repeticiones:** cinco, sin otra carga en la máquina.
- **Comando de reproducción y limpieza:**

  ```sh
  for N in 1 2 3 4 5; do
    python scripts/experiments/overload.py \
      --out evidence/phase-2-native/EXP-022-f16-vuelta-a-la-normalidad/runs/$N
  done
  ```

  Cada repetición usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `62f3e3a`, lanzadas en serie desde una carpeta aparte fijada en él; ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.
- `overload/`: la segunda carga, con `result.json` (las medidas de abajo) y `resources.json`.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-022`, con su huella en `SHA256SUMS`. Máquina: AMD Ryzen 7 255, 16 hilos y 13 GB para WSL2.

**Reloj.** La hora de la máquina saltó hacia atrás, unos 1,3 s, una o dos veces en casi todas las ejecuciones. Huecos, ritmos y latencias se miden con el reloj monotónico y no cambian.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-01 a I-04, I-08 y AI-04 `verified`; ninguna escritura normal rechazada | Las seis `verified`; todas las escrituras de la carga normal, `ok` | Sí |
| 2. Durante la sobrecarga, entre 400 y 1200 `ok`/s, con p99 por debajo de 30 ms | Entre 1036 y 1144 `ok`/s; p99 de 8,2 a 9,8 ms | Sí |
| 3. La recuperación tarda 5 s como mucho | `recovery_s` = 0: el primer segundo entero ya supera el 80 % | Sí |
| 4. Después, el p99 es menos del doble del de antes | Entre 0,83 y 1,14 veces el de antes | Sí |
| 5. La memoria de los cinco nodos no pasa de 200 MiB | Entre 124 y 125 MiB | Sí |
| 6. Se rechaza entre el 0,5 % y el 5 % de la segunda carga | Entre el 1,2 % y el 1,7 % | Sí |

| Ejecución | Antes: `ok`/s y p99 (ms) | Durante | Después | Rechazadas de la segunda carga | Memoria (MiB) |
|---|---|---|---|---|---|
| 1 | 2817 · 2,80 | 1144 · 8,22 | 2758 · 2,68 | 7084 | 125 |
| 2 | 2820 · 2,28 | 1108 · 8,54 | 2789 · 2,59 | 5614 | 125 |
| 3 | 2694 · 2,84 | 1101 · 8,54 | 2698 · 2,36 | 6931 | 124 |
| 4 | 2802 · 2,41 | 1057 · 9,78 | 2846 · 2,24 | 5483 | 125 |
| 5 | 2635 · 2,67 | 1036 · 9,68 | 2651 · 2,50 | 5498 | 125 |

## Hallazgos no previstos

Ninguno.

## Conclusión e incertidumbre

- **Conclusión:** una sobrecarga de 128 escritores baja el ritmo normal al 40 %, sin rechazar ni una de sus escrituras. Al terminar, el ritmo y la latencia vuelven en el primer segundo, y la memoria queda acotada. El límite de escrituras en espera hace lo que se le pide.
- **Límites:** una sola máquina, en la que las dos cargas y los nodos comparten procesador; 20 s de sobrecarga.
- **Incertidumbre restante:** no se compara con el límite desactivado, así que la memoria acotada no se puede atribuir solo a él.
- **Acciones:** ninguna.
