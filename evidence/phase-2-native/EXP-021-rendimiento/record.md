# EXP-021: rendimiento de escritura con lotes de 1 KiB

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RNF-03
- **Propiedades que pone a prueba:** `I-02`, `I-08`; con `acks=all`, también `I-03` e `I-04`
- **Escenario (ID) y workload:** `F0`, W9-RENDIMIENTO
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Afirmación bajo prueba:** con cinco nodos y cuatro réplicas en una sola máquina, el sistema acepta al menos 20 000 registros de 1 KiB por segundo con `acks=1`, y el p99 con `acks=all` está por debajo de 50 ms.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-29; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-29, en la revisión de #181.
- **Cambios tras la aprobación:** 2026-12-29, antes de la primera ejecución. Se aclara la unidad de cada medida. Las predicciones no cambian.
- **Requisito previo:** W9-RENDIMIENTO y los campos `value_bytes` y `batch_records` del LoadGen, que añade otro PR.
- **Ejecuciones previas a la predicción.** Tres de cada nivel, sobre `831680a` con esa carga. No cuentan como repeticiones.
  - `acks=leader`: de 27 143 a 28 600 registros `ok`/s; p99 de 11,3 a 13,4 ms. Una de ellas tuvo 192 `fail` `UNKNOWN_TOPIC_OR_PARTITION`.
  - `acks=all`: de 25 868 a 27 694 `ok`/s; p99 de 14,3 a 15,6 ms. Latencia máxima de 1,0 a 2,3 s.

Un lote de 16 registros cuesta una petición, una escritura y una copia por
seguidora, así que el ritmo depende sobre todo del número de lotes. `acks=all`
añade a cada petición la espera al ISR.

El ritmo cuenta registros; los percentiles, peticiones de 16 registros.

1. **Con `acks=leader`, entre 22 000 y 33 000 registros `ok`/s** en cada repetición, con p99 por debajo de 25 ms.
2. **Con `acks=all`, entre 20 000 y 32 000 `ok`/s,** con p99 entre 10 y 30 ms, por debajo de los 50 ms del objetivo.
3. **`acks=all` es más lento por petición, no mucho menor en ritmo:** su p50 es entre 1,2 y 2 veces el de `leader`.
4. **Las latencias mayores de 200 ms son menos del 0,1 % de las peticiones** y la mayoría ocurre en los tres primeros segundos.
5. **Ninguna escritura `indeterminate`.** Las `fail`, si las hay, son `UNKNOWN_TOPIC_OR_PARTITION` y ocurren en el primer segundo, antes de que la líder abra la partición.
6. **I-02 e I-08 `verified`,** y con `acks=all` también I-03 e I-04. I-01 y AI-04 quedan `not_evaluable`, porque la carga no tiene lector `probe`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Workload:** W9-RENDIMIENTO (`tools/loadgen/workloads/w9-rendimiento.json`): 12 escritores sin reintentos, lotes de 16 registros de 1 KiB, 3 particiones, 30 s.
- **Disparador y momento del fallo:** ninguno.
- **Repeticiones:** cinco con cada nivel, alternadas, sin otra carga en la máquina.
- **Comando de reproducción y limpieza:**

  ```sh
  for N in 1 2 3 4 5; do for A in leader all; do
    go run ./scripts/experiments/scenario \
      -out evidence/phase-2-native/EXP-021-rendimiento/runs/$A-$N \
      -workload tools/loadgen/workloads/w9-rendimiento.json -acks $A \
      -scenario scripts/experiments/scenarios/f00-sin-fallos.txt
  done; done
  ```

  Cada repetición usa una carpeta nueva.
- **Límites conocidos:** la red de `scenario` pasa por intermediarios, que añaden
  coste, y los cinco nodos y la carga comparten procesador y disco. El
  resultado no se traslada a otra máquina.

## Evidencia

## Resultado

## Hallazgos no previstos

## Conclusión e incertidumbre
