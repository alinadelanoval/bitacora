# EXP-015: F15, cae la líder de la partición

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F15`, W5-RF4
- **Afirmación bajo prueba:** si cae la líder de una partición y no vuelve, el controlador elige otra del ISR con la época siguiente sin intervención, y ninguna escritura confirmada se pierde.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno más allá del código actual. La líder caída no vuelve, así que no hacen falta la readmisión en el ISR ni el truncamiento por época.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, y las tres réplicas que quedan lo tienen.
2. **La partición tiene líder nueva entre 5 y 6,5 s después de la caída.** En la revisión que cerca a la antigua, el controlador escribe un `LeaderChange` a la primera réplica del ISR que sigue disponible, en el orden de asignación, con la época 2 y un ISR de tres réplicas, que cumple `min.insync.replicas` (2).
3. **La carga vuelve a escribir en cuanto hay líder nueva.** Las escrituras en curso en la caída fallan en el acto, porque la conexión con un proceso muerto se rechaza: salen como `indeterminate` (el lote pudo llegar antes) o `fail`. La carga vuelve a preguntar `GetMetadata`; mientras no hay cerco, todos los nodos siguen nombrando a la antigua y la escritura vuelve a fallar. Se predice una ventana sin escrituras `ok` de entre 5 y 7,5 s: el cerco más lo que tarda la carga en volver a preguntar.
4. **Después, el ritmo vuelve al de antes del fallo.** Con un ISR de tres réplicas en lugar de cuatro, cada confirmación espera a una seguidora menos: el ritmo de escrituras `ok` queda dentro de un 20 % del de los 5 s anteriores a la caída.
5. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 30` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` de la líder a los 5 s; no se reinicia.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-015-f15-cae-la-lider/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 30 \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt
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
