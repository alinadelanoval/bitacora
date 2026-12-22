# EXP-012: F5, la líder queda en minoría

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F5`, W5-RF4
- **Afirmación bajo prueba:** una líder separada de sus seguidoras y del controlador no confirma ninguna escritura; y la mayoría elige otra líder con la época siguiente y sigue confirmando.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno más allá del código actual. Lo que ocurre después de reparar la red (la antigua líder trunca y vuelve a copiar) es F7 y no se evalúa aquí; sin el truncamiento por época, la antigua líder no converge al volver, pero eso no afecta a la lectura final, que se hace a la líder.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **La antigua líder no confirma nada mientras está aislada.** No le llegan las peticiones de sus seguidoras, así que su HW no avanza y las escrituras que recibe vencen como indeterminadas. Ninguna `divergent_ack`.
3. **La mayoría elige otra líder con la época 2.** El controlador cerca a la antigua entre 5 y 6,5 s después del corte y escribe un `LeaderChange` a la primera réplica no cercada del ISR, con la época 2 y un ISR de tres réplicas. Las escrituras se reanudan en la nueva líder.
4. **La carga no se queda con la líder aislada, pero tarda dos plazos.** La carga pregunta `GetMetadata` a todas sus semillas a la vez y se queda con la respuesta de mayor época ([`tools/loadgen/router.go`](../../../tools/loadgen/router.go)), así que una antigua líder aislada no la retiene. Pero solo pregunta cuando una escritura falla: las escrituras en curso en el corte esperan su plazo de 5 s en la antigua líder y vencen como indeterminadas; en ese momento todavía no hay cerco, todos los nodos responden con la época 1 y la carga vuelve a la antigua líder; el segundo plazo vence hacia los 10 s, ya después del cerco, y la carga encuentra la época 2. Se predice una ventana sin escrituras `ok` de entre 9,5 y 11 s, y del orden de ocho escrituras indeterminadas (dos por escritor). Solo si el cerco llegara antes de que venzan las primeras escrituras la ventana sería de entre 5 y 6,5 s.
5. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** el corte `partition old,spare | rest` a los 5 s, durante 12 s, y `heal`, que solo deja la red como estaba. La carga sigue viendo a todos los nodos.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-012-f05-lider-en-minoria/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f05-lider-en-minoria.txt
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
