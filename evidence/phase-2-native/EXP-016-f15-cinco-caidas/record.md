# EXP-016: F15, cinco caídas seguidas de la líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F15`, W5-RF4
- **Afirmación bajo prueba:** cinco caídas seguidas de quien lidere en cada momento, cada una con su vuelta, no pierden ninguna escritura confirmada ni dejan la partición sin líder.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende. Sin la readmisión, el ISR pierde una réplica en cada caída y, tras la tercera, queda solo la líder: la partición rechaza las escrituras con `NOT_ENOUGH_REPLICAS`.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Cinco ventanas sin escrituras `ok`, de entre 5 y 7 s cada una.** Cada caída repite lo de EXP-015: cerco y `LeaderChange` con la época siguiente. La época acaba en 6.
3. **Antes de cada caída, el ISR tiene al menos tres réplicas.** El nodo que vuelve lo hace 8 s después de caer y la siguiente caída llega 5 s después. En ese tiempo se registra, se descerca, trunca, alcanza a la líder y entra en el ISR.
4. **Cada antigua líder trunca lo que no se confirmó.** Al volver, las cuatro réplicas acaban con el mismo log, que se compara al terminar.
5. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 90` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** cinco veces: `kill` de la líder del momento, 8 s, `restart` y 5 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-016-f15-cinco-caidas/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 90 \
    -scenario scripts/experiments/scenarios/f15-cinco-caidas.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

<!-- Se completa al ejecutar: runs/N/ con faults.ndjson, history.ndjson,
checker.txt y nodes/. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
