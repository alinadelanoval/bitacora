# EXP-021: rendimiento de escritura con lotes de 1 KiB

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RNF-03
- **Propiedades que pone a prueba:** `I-02`, `I-08`; con `acks=all`, también `I-03` e `I-04`
- **Escenario (ID) y workload:** `F0`, W9-RENDIMIENTO
- **Commit / versión:** `62f3e3a`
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

Cinco repeticiones de cada nivel, alternadas, en `runs/leader-1` a `runs/leader-5` y `runs/all-1` a `runs/all-5`, con el commit `62f3e3a`, lanzadas en serie desde una carpeta aparte fijada en él; ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-021`, con su huella en `SHA256SUMS`. Máquina: AMD Ryzen 7 255, 16 hilos y 13 GB para WSL2.

**Reloj.** La hora de la máquina saltó hacia atrás, unos 1,3 s, una o dos veces en casi todas las ejecuciones. Huecos, ritmos y latencias se miden con el reloj monotónico y no cambian.

El ritmo cuenta registros de 1 KiB. Las latencias son de peticiones, cada una con un lote de 16 registros.

## Resultado

| Predicción | Observado (5 ejecuciones por nivel) | ¿Se cumple? |
|---|---|---|
| 1. `acks=leader`: entre 22 000 y 33 000 `ok`/s, con p99 por debajo de 25 ms | Entre **54 011 y 57 672**; p99 de 6,4 a 7,7 ms | **No:** el ritmo es mayor |
| 2. `acks=all`: entre 20 000 y 32 000 `ok`/s, con p99 entre 10 y 30 ms | Entre **39 223 y 41 323**; p99 de 8,2 a 9,5 ms | **No:** el ritmo es mayor y el p99, menor |
| 3. El p50 de `all` es entre 1,2 y 2 veces el de `leader` | Entre 1,8 y 1,9 veces | Sí |
| 4. Menos del 0,1 % de las peticiones pasa de 200 ms, y la mayoría en los tres primeros segundos | Ninguna con `leader` y entre el 0,04 % y el 0,06 % con `all`, pero la mayoría **no** es del arranque | En parte |
| 5. Ninguna `indeterminate`; las `fail`, `UNKNOWN_TOPIC_OR_PARTITION` en el primer segundo | Así: 16 y 128 `fail` en dos ejecuciones, todas al arrancar | Sí |
| 6. I-02 e I-08 `verified`; con `acks=all`, también I-03 e I-04 | Así en las diez | Sí |

| Ejecución | `leader`: `ok`/s · p50 · p99 (ms) | `all`: `ok`/s · p50 · p99 (ms) | `all`: peticiones de más de 200 ms (arranque + resto) |
|---|---|---|---|
| 1 | 54 011 · 2,07 · 7,67 | 41 323 · 3,68 · 8,45 | 12 + 20 |
| 2 | 57 316 · 2,00 · 6,61 | 39 223 · 3,85 · 9,52 | 12 + 32 |
| 3 | 57 115 · 1,99 · 6,92 | 40 535 · 3,77 · 8,37 | 12 + 25 |
| 4 | 57 672 · 1,97 · 6,43 | 41 204 · 3,72 · 8,16 | 12 + 30 |
| 5 | 57 114 · 1,99 · 7,18 | 39 336 · 3,85 · 8,95 | 12 + 32 |

**Se cumple RNF-03** en esta máquina: más de 20 000 registros por segundo con `acks=1` y un p99 por debajo de 50 ms con `acks=all`.

**Por qué fallan las predicciones 1 y 2.** Los rangos salían de tres ensayos por nivel que dieron la mitad del ritmo. No se sabe por qué: los ensayos no declaran su máquina ni su disco, y no se han repetido aquí. La lección es que un rango de rendimiento solo vale para la máquina en la que se midió.

**Añadido el 2026-12-29:** los ensayos se hicieron en un Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria y Linux. Es otra máquina, lo que puede explicar la diferencia; no se ha comprobado repitiéndolos.

## Hallazgos no previstos

- **Cambiar de segmento detiene la partición unos 200 ms con `acks=all`.** Todas las peticiones lentas que no son del arranque caen cerca de los offsets 64 100, 128 200, 192 300 y siguientes, que es donde se llenan 64 MB. Antes de empezar otro segmento, cada réplica fuerza el anterior al disco (`fsync`), y la confirmación espera a la más lenta. Con `acks=1` no pasa de 187 ms. A este ritmo ocurre cada 5 s en cada partición.

## Conclusión e incertidumbre

- **Conclusión:** con lotes de 16 registros de 1 KiB, cinco nodos en una sola máquina aceptan unos 57 000 registros por segundo con `acks=1` y unos 40 000 con `acks=all`. Esperar a todas las copias cuesta cerca de un 30 % de ritmo y casi duplica la latencia mediana.
- **Límites:** una sola máquina, sin red real y con intermediarios entre los nodos; 30 s por ejecución. El resultado no se traslada a otra máquina.
- **Incertidumbre restante:** la relación entre las peticiones lentas y el `fsync` sale de los offsets y del código. No se ha medido el disco.
- **Acciones:** forzar el segmento al disco en segundo plano quitaría la pausa. No se cambia antes de la entrega.
