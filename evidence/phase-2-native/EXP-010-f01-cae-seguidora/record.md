# EXP-010: F1, cae una seguidora y no vuelve

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F1`, W5-RF4
- **Afirmación bajo prueba:** con factor de replicación 4 y `min.insync.replicas` 2, la caída de una seguidora detiene las confirmaciones solo hasta que sale del ISR, y no se pierde ninguna escritura confirmada.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** la readmisión en el ISR y su salida por retraso. Sin ellas el experimento también se puede ejecutar, con la salida del ISR solo por el cerco.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **La confirmación se detiene hasta que la seguidora sale del ISR.** El HW es el menor LEO del ISR y la seguidora caída deja de pedir, así que ninguna escritura se confirma hasta que el controlador la cerca y escribe un `IsrChange` sin ella, entre 5 y 6,5 s después de la caída, o antes si la líder la saca por retraso. La ventana sin escrituras `ok` dura entre 5 y 7 s.
3. **Entre 4 y 8 escrituras indeterminadas.** Cada uno de los 4 escritores tiene una escritura en vuelo cuando cae la seguidora; vence a los 5 s, antes del cerco. La siguiente que envía puede vencer también si el `IsrChange` tarda más de 5 s en llegar.
4. **Las indeterminadas acaban en el log.** La líder ya había escrito esas escrituras: cuando el ISR baja a tres réplicas, el HW avanza y quedan confirmadas, de modo que aparecen una vez en la lectura final.
5. **El ISR termina con tres réplicas y el ritmo vuelve al de F0.** Tras el cambio, el ritmo de escrituras `ok` por segundo queda dentro de un 20 % del de la referencia sin fallos.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** la caída de la primera seguidora del ISR a los 5 s de carga estable (`kill follower`).
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-010-f01-cae-seguidora/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/f01-cae-seguidora.txt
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
