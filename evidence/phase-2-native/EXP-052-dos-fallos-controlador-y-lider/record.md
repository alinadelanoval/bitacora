# EXP-052: dos fallos simultáneos, caen el controlador y la líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-06`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** dos fallos, W5-RF4
- **Afirmación bajo prueba:** la caída simultánea del controlador y de la líder de la partición no pierde ninguna escritura confirmada: el grupo de metadatos elige otro controlador, que cerca a la líder y elige otra.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende. El escenario no se ejecuta si el controlador es la líder; esa repetición se descarta y se repite.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Se elige otro controlador en menos de 2 s.** Quedan tres votantes de cinco, que forman mayoría. El término de Raft sube en uno.
3. **La ventana sin escrituras `ok` dura entre 6 y 9 s.** Más que en F2: el controlador nuevo empieza con todas las sesiones renovadas, así que cerca a la antigua líder 6 s después de empezar a actuar, no 6 s después de su último latido. Después escribe el `LeaderChange` con la época 2.
4. **Si el controlador era también seguidora de la partición, el ISR pierde dos réplicas.** El `LeaderChange` deja el ISR en las dos supervivientes, igual que en EXP-051.
5. **Los dos vuelven como seguidoras.** A los 15 s se reinician; el antiguo controlador entra en Raft como seguidor y la antigua líder trunca y copia de la nueva.
6. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` del controlador y de la líder a la vez a los 5 s; `restart` de los dos a los 15 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-052-dos-fallos-controlador-y-lider/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/dos-fallos-controlador-y-lider.txt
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
