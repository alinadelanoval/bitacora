# EXP-050: dos fallos simultáneos, caen dos seguidoras

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** dos fallos, W5-RF4
- **Afirmación bajo prueba:** con factor de replicación 4 y `min.insync.replicas` 2, la caída simultánea de dos seguidoras no pierde ninguna escritura confirmada y, tras sacarlas del ISR, la partición sigue aceptando escrituras con la líder y la seguidora que quedan.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno: se puede ejecutar con el código actual, porque las seguidoras no vuelven.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **La confirmación se detiene hasta que salen del ISR.** Igual que en EXP-010, entre 5 y 7 s. Si sus sesiones vencen en la misma revisión, un solo `IsrChange` deja el ISR en dos réplicas; si no, dos seguidos, con 500 ms entre ellos.
3. **Entre 4 y 8 escrituras indeterminadas, que acaban en el log.** Por el mismo motivo que en EXP-010.
4. **La partición sigue con dos réplicas.** El ISR queda en la líder y una seguidora, que cumple `min.insync.replicas`: ninguna escritura recibe `NOT_ENOUGH_REPLICAS`, y el ritmo queda dentro de un 20 % del de F0.
5. **Raft no se interrumpe.** Quedan tres votantes de cinco. Si uno de los nodos caídos era el controlador, se añade una elección y el cerco llega entre 6 y 8 s después.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` de dos seguidoras a la vez, a los 5 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-050-dos-fallos-seguidoras/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/dos-fallos-seguidoras.txt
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
