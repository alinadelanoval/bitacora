# EXP-036: muchos productores sobre la misma partición, con cambio de líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-02, RF-03, RF-05, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F12` con `F15`, W7-CONCURRENTES
- **Afirmación bajo prueba:** 32 productores que escriben a la vez en la misma partición reciben offsets distintos y consecutivos, y la partición conserva un único orden. Esto se mantiene cuando la líder cae y otra asume en medio de la carga: la líder nueva no reutiliza ningún offset confirmado.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Ninguna con W7-CONCURRENTES. EXP-015 midió la caída de la líder con W5-RF4, cuatro escritores sobre una partición: entre 5,9 y 8,4 s sin confirmar, unas 480 indeterminadas por caída y entre 3500 y 4300 escrituras `ok`/s.

W7-CONCURRENTES tiene 32 escritores sin reintentos, cada uno con una escritura
en vuelo. Con `acks=all`, la líder confirma en cada vuelta de copia todo lo que
tiene pendiente, así que el ritmo debería crecer con la concurrencia, aunque no
en proporción. Al caer la líder, cada escritor recibe «conexión rechazada» al
instante, la cuenta como `indeterminate`, espera 50 ms y lo vuelve a intentar con
otro `id`. Son unas 20 por segundo y escritor mientras no hay líder nueva.

1. **I-01 a I-04 e I-08 `verified`, y AI-04.** I-06 e I-07 quedan `not_evaluable`, porque esta carga no tiene grupo. Cada escritura `ok` tiene un offset distinto, y la lectura final es continua desde 0 hasta el high watermark (I-02).
2. **Más ritmo que con cuatro escritores.** Antes del fallo, entre 5000 y 20 000 escrituras `ok`/s, con p99 de latencia por debajo de 30 ms.
3. **Líder nueva y entre 5 y 8,5 s sin escrituras `ok`**, como en EXP-015. La época pasa a 2 y la líder nueva continúa en el high watermark, sin repetir offsets.
4. **Entre 2000 y 6000 escrituras `indeterminate`.** Casi todas son conexiones rechazadas contra el nodo caído. Las que aparecen en el log son como mucho las que estaban en vuelo al caer (32), y ninguna aparece dos veces.
5. **Ninguna escritura `fail` aparece en el log.**

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** usa W7-CONCURRENTES (32 escritores en lugar de 4) para poner a prueba la concurrencia. El resto de la carga es como W5-RF4: una partición, RF 4, `acks=all` y escritores sin reintentos.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W7-CONCURRENTES (`tools/loadgen/workloads/w7-concurrentes.json`), 30 s.
- **Disparador y momento del fallo:** `kill` de la líder a los 5 s; no vuelve.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-036-f12-productores-concurrentes/runs/N \
    -workload tools/loadgen/workloads/w7-concurrentes.json \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-036`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde la caída. El ritmo antes del fallo cuenta las escrituras `ok` entre el primer segundo de carga y la caída.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-01 a I-04, I-08 y AI-04 `verified`; I-06 e I-07 `not_evaluable` | Así en las cinco. Lectura final continua desde 0 hasta el high watermark | Sí |
| 2. Antes del fallo, entre 5000 y 20 000 `ok`/s, con p99 por debajo de 30 ms | Entre 14 444 y 15 372 `ok`/s, con p99 de 3,5 a 4,1 ms. Unas cuatro veces más que con cuatro escritores sobre una partición (EXP-015, de 3500 a 4300) | Sí |
| 3. Líder nueva y entre 5 y 8,5 s sin `ok`; época 2, sin repetir offsets | Líder nueva entre 5,79 y 6,80 s, con la época 2; entre 5,85 y 7,81 s sin `ok`; I-02 e I-08 `verified` | Sí |
| 4. Entre 2000 y 6000 `indeterminate`; las que llegan al log, como mucho 32 y ninguna dos veces | Entre 3488 y 4096; llegan al log entre 1 y 20, una vez cada una | Sí |
| 5. Ninguna `fail` en el log | Ninguna. Hubo 32 y 16 `fail` en las ejecuciones 2 y 5 (ver hallazgos), y ninguna está en el log | Sí |

| Ejecución | `ok`/s antes del fallo | Líder nueva (s) | Sin `ok` (s) | Indeterminadas (en el log) | `fail` | Truncado en las seguidoras |
|---|---|---|---|---|---|---|
| 1 | 14 444 | 6,29 | 7,30 | 3808 (14) | 0 | 6 registros, en n3 y n4 |
| 2 | 14 945 | 5,79 | 6,79 | 3488 (9) | 32 | — |
| 3 | 15 353 | 5,80 | 5,85 | 3527 (20) | 0 | — |
| 4 | 14 905 | 6,29 | 6,34 | 3840 (3) | 0 | 5 y 10 registros, en n4 y n3 |
| 5 | 15 372 | 6,80 | 7,81 | 4096 (1) | 16 | — |

En la ejecución 5, el nodo caído era también el controlador: Raft eligió otro a los 0,57 s, y el cerco y la ventana se alargaron en cerca de 1 s.

## Hallazgos no previstos

- **Algunas escrituras reciben `NOT_LEADER` justo tras la elección.** En las ejecuciones 2 y 5, 32 y 16 escrituras fallaron con `NOT_LEADER` en unos 5 ms. Los escritores ya tenían los metadatos nuevos y escribían a la líder nueva antes de que esta aplicara la imagen que la nombra. No escriben nada y la carga las clasifica bien como `fail`.
- **Las seguidoras también truncan.** En las ejecuciones 1 y 4, n3 y n4 habían copiado de la líder caída entre 5 y 10 registros que la líder nueva no tenía, todos por encima del high watermark. Los descartan al seguir a la nueva. Ninguno estaba confirmado.

## Conclusión e incertidumbre

- **Conclusión:** con 32 escritores concurrentes, la líder confirma unas 15 000 escrituras por segundo con un p99 de 4 ms, porque cada vuelta de copia confirma todo lo pendiente. Al caer, los 32 escritores la pierden a la vez y producen miles de indeterminadas, que son intentos contra un nodo que no existe. Ninguna escritura confirmada se pierde, ningún offset se repite, y de las indeterminadas solo llegan al log las que estaban en vuelo.
- **Límites:** una sola máquina, con los 32 escritores y los cinco nodos compartiendo CPU; una partición.
- **Incertidumbre restante:** la causa de los `NOT_LEADER` sale del momento en que ocurren; la carga no anota a qué nodo escribió.
- **Acciones:** ninguna sobre el código.
