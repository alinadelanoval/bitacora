# EXP-014: F6, partición simétrica con la líder en el grupo menor

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F6`, W5-RF4
- **Afirmación bajo prueba:** con la red partida en dos grupos de dos y tres nodos y la líder en el de dos, solo el grupo de tres confirma escrituras, y al reparar las cinco réplicas convergen a una sola historia.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **El grupo de dos no confirma nada.** La líder sigue teniendo en su ISR a las dos réplicas del otro grupo, que no le piden: su HW no avanza. Si el controlador estaba en el grupo de dos, pierde el liderazgo de Raft a los 500 ms.
3. **El grupo de tres elige líder y confirma.** El controlador de ese grupo, el que había o uno nuevo, cerca a los dos nodos del otro tras su plazo de sesión y escribe un `LeaderChange` a una de sus dos réplicas, con la época 2 y un ISR de dos réplicas, que cumple `min.insync.replicas`. Si hubo cambio de controlador, el cerco llega entre 6 y 8 s después del corte; si no, entre 5 y 6,5 s.
4. **La carga no se queda con la líder aislada, pero tarda dos plazos.** La carga pregunta `GetMetadata` a todas sus semillas a la vez y se queda con la respuesta de mayor época ([`tools/loadgen/router.go`](../../../tools/loadgen/router.go)), así que una antigua líder aislada no la retiene. Pero solo pregunta cuando una escritura falla: las escrituras en curso en el corte esperan su plazo de 5 s en la antigua líder y vencen como indeterminadas; en ese momento todavía no hay cerco, todos los nodos responden con la época 1 y la carga vuelve a la antigua líder; el segundo plazo vence hacia los 10 s, ya después del cerco, y la carga encuentra la época 2. Se predice una ventana sin escrituras `ok` de entre 9,5 y 11 s (el cerco llega como muy tarde a los 8 s aunque cambie el controlador), y del orden de ocho escrituras indeterminadas (dos por escritor). Solo si el cerco llegara antes de que venzan las primeras escrituras la ventana sería de entre 5 y 6,5 s.
5. **Al reparar, el ISR vuelve a tener cuatro réplicas.** Los dos nodos aislados se descercan, pasan a seguidoras, truncan lo que no se confirmó, alcanzan a la líder y entran de nuevo en el ISR, en menos de 5 s tras la reparación.
6. **Las indeterminadas aparecen como mucho una vez.** Una escritura `indeterminate` puede estar o no en la lectura final, pero nunca dos veces (I-08 `verified`), porque la carga no reintenta. Ninguna escritura `fail` aparece en el log (sin `rejected_write_present`).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** el corte `partition old,other | rest` a los 5 s, durante 12 s, y `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-014-f06-particion-simetrica/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f06-particion-simetrica.txt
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
