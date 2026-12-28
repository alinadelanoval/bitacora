# EXP-037: sobrecarga sostenida con límite de escrituras en espera

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-87 (#104), BIT-91 (#92); RNF-02; ADR-020
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F16`, W8-SOBRECARGA, con `--max-pending-writes 50`
- **Afirmación bajo prueba:** con más escrituras a la vez de las que admite un nodo, el nodo rechaza enseguida las que no caben (`RESOURCE_EXHAUSTED`) y no escribe ninguna de ellas. Las que acepta conservan una latencia acotada y se confirman todas.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Esta combinación se ejecutó dos veces sobre `75203f0`, con 30 s de carga, como prueba de humo de las herramientas (#156). No cuentan como repeticiones.
  - **Antes de corregir la carga**, los rechazos se clasificaban como indeterminados: 5819.
  - **Después**, hubo 699 769 escrituras `ok` y 6225 `fail` `RESOURCE_EXHAUSTED` (0,9 %), ninguna indeterminada, 23 322 `ok`/s, p99 de 11,7 ms y una latencia máxima de 978 ms. Las propiedades evaluables salieron `verified`.
  - **Coste:** el Checker tardó 15 minutos con 2,1 millones de entradas. Por eso la carga se acorta a 25 s.

W8-SOBRECARGA tiene 128 escritores sobre tres particiones. Cada nodo líder
recibe unas 43 escrituras a la vez de media, con picos por encima de 50. El
límite rechaza antes de escribir, así que un rechazo cuesta una ida y vuelta
sin disco ni copia.

1. **I-01 a I-04 e I-08 `verified`, y AI-04.** Ninguna escritura rechazada aparece en el log: el Checker no informa de `rejected_write_present`.
2. **Entre el 0,2 % y el 5 % de las escrituras se rechazan** como `fail` `RESOURCE_EXHAUSTED`. Ninguna es `indeterminate`.
3. **El rechazo es rápido.** El p99 de latencia de las `fail` está por debajo de 5 ms.
4. **Las aceptadas conservan su latencia.** Al menos 15 000 escrituras `ok`/s, con p99 por debajo de 50 ms.
5. **El nodo avisa de la sobrecarga.** Al menos un líder registra `overload_started` y `overload_ended`, con el total de rechazos.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:**
  - **Carga:** W8-SOBRECARGA, con 128 escritores sin reintentos sobre tres particiones y plazo de 2 s.
  - **Límite:** `--max-pending-writes 50` en lugar de 500, para que la sobrecarga llegue con una sola máquina.
  - **Duración:** 25 s.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W8-SOBRECARGA (`tools/loadgen/workloads/w8-sobrecarga.json`), con `-duration 25`.
- **Disparador y momento del fallo:** ninguno; la sobrecarga es la propia carga. El escenario espera 20 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-037-f16-sobrecarga-sostenida/runs/N \
    -workload tools/loadgen/workloads/w8-sobrecarga.json -duration 25 \
    -node-args "--max-pending-writes 50" \
    -scenario scripts/experiments/scenarios/f00-sin-fallos.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** la latencia de las `fail` sale de `history.ndjson`; los avisos, de `nodes/`.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-037`, con su huella en `SHA256SUMS`.

El porcentaje de rechazos es `fail` / (`ok` + `fail`). Las latencias de las `fail` salen de `history.ndjson`; las de las `ok`, de `summary.json`.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-01 a I-04, I-08 y AI-04 `verified`; ninguna escritura rechazada en el log | Así en las cinco; el Checker no informa de ningún `rejected_write_present` | Sí |
| 2. Entre el 0,2 % y el 5 % de rechazos, como `fail` `RESOURCE_EXHAUSTED`; ninguna `indeterminate` | Entre el 0,79 % y el 0,97 %, todos `RESOURCE_EXHAUSTED`; ninguna indeterminada | Sí |
| 3. El rechazo es rápido: p99 de las `fail` por debajo de 5 ms | Mediana de 1,45 a 1,56 ms, pero **p99 de 9,1 a 10,0 ms** | **No** |
| 4. Las aceptadas conservan su latencia: al menos 15 000 `ok`/s, con p99 por debajo de 50 ms | Entre 23 852 y 24 519 `ok`/s, con p99 de 10,6 a 11,0 ms | Sí |
| 5. Al menos un líder registra `overload_started` y `overload_ended`, con el total de rechazos | Los tres líderes, entre 869 y 986 parejas por ejecución. La suma de sus `rejected_total` coincide exacta con las `fail` de la carga | Sí |

| Ejecución | `ok` | `fail` (%) | `ok`/s | p99 `ok` (ms) | `fail`: mediana / p99 / máximo (ms) | Parejas de avisos |
|---|---|---|---|---|---|---|
| 1 | 613 112 | 6027 (0,97) | 24 519 | 10,57 | 1,45 / 9,12 / 12,3 | 869 |
| 2 | 606 971 | 4984 (0,81) | 24 276 | 10,79 | 1,45 / 9,98 / 28,3 | 897 |
| 3 | 597 263 | 5076 (0,84) | 23 879 | 10,81 | 1,56 / 10,04 / 14,2 | 882 |
| 4 | 599 361 | 5195 (0,86) | 23 972 | 10,91 | 1,51 / 9,81 / 16,8 | 906 |
| 5 | 596 388 | 4754 (0,79) | 23 852 | 11,05 | 1,51 / 9,97 / 18,8 | 986 |

**Diferencia con la predicción.** La predicción 3 suponía que el rechazo, que no toca el disco ni espera a la copia, tendría una cola corta. La mediana lo confirma: un rechazo tarda un tercio que una escritura aceptada (4,2 ms). Pero el p99 de los rechazos es casi el de las aceptadas. Los 128 escritores y los cinco nodos comparten los 16 hilos de la máquina, y la cola la marca la espera por CPU, igual para las dos.

## Hallazgos no previstos

- **Los avisos de sobrecarga se repiten cientos de veces.** Con el código de estas ejecuciones, el nodo anota el fin de una sobrecarga al admitir la siguiente escritura. Trabajando en el límite, cada hueco que se libera produce un fin y un inicio, unas 35 parejas por segundo. La predicción 5 se cumple, pero cada pareja no es una sobrecarga distinta. Después de estas ejecuciones, el fin se anota al bajar al 80 % del límite (#162).

## Conclusión e incertidumbre

- **Conclusión:** con 128 escritores y un límite de 50 escrituras en espera por nodo, menos del 1 % se rechaza, siempre sin escribir nada y sin dejar resultados indeterminados. Las aceptadas mantienen unas 24 000 por segundo con p99 de 11 ms. El rechazo es barato en la mediana, pero su cola depende de la máquina, no del mecanismo.
- **Límites:** una sola máquina, saturada de CPU por la propia carga; 25 s por ejecución, para que el Checker no pase de unos 10 minutos por ejecución.
- **Incertidumbre restante:** separar la carga de los nodos en máquinas distintas diría cuánto de la cola es del rechazo y cuánto de la máquina.
- **Acciones:** ninguna. El cambio de los avisos ya está en #162.
