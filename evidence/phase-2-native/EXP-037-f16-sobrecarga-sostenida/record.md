# EXP-037: sobrecarga sostenida con límite de escrituras en espera

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-87 (#104), BIT-91 (#92); RNF-02; ADR-020
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
