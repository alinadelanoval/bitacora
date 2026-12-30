# EXP-012: F5, la líder queda en minoría

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-01`, `AI-02`, `AI-05`
- **Commit / versión:** `0e6a2d1` (rama de las predicciones); requisitos previos abajo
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
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** el corte `partition old,spare | rest` a los 5 s, durante 12 s, y `heal`, que solo deja la red como estaba. La carga sigue viendo a todos los nodos.
- **Revisión de la predicción:** versionada en `5e5f1be` antes de ejecutar
  (la versión ejecutada, `0e6a2d1`, la contiene). La revisora la aprobó el
  2026-12-23 (#122), después de las ejecuciones; el procedimiento pide
  aprobarla antes.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-012-f05-lider-en-minoria/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f05-lider-en-minoria.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `0e6a2d1`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `history.ndjson.gz`: cada escritura (invocación, resultado, latencia, offset) y cada lectura;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo, donde están el cerco (`nodo cercado por falta de heartbeats`), los cambios de ISR (`ISR reducido`), de líder (`líder cambiado`) y de controlador (`controlador activo`).

Las medidas de las tablas salen de esos archivos: la ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas; los tiempos se cuentan desde el paso del fallo en `faults.ndjson`; el ritmo «antes» es el de las escrituras `ok` desde el segundo 1 hasta el fallo, y el ritmo «después», el de los 8 últimos segundos.

## Resultado

- **Resultado observado:**

  | Predicción | Predicho | Observado (5 ejecuciones) | ¿Se cumple? |
  |---|---|---|---|
  | 1. Ninguna pérdida | I-01 a I-04 `verified` | `verified` en las cinco, también I-08 | Sí |
  | 2. La antigua líder no confirma nada aislada | ninguna `divergent_ack` | ninguna; sus escrituras vencen como indeterminadas | Sí |
  | 3. Nueva líder | entre 5 y 6,5 s, época 2, ISR de 3 | 5,88, 7,39, 6,37, 6,88, 7,39 s; n2, época 1, ISR {n2, n3, n4} | En parte (ver diferencias) |
  | 4. Ventana sin `ok` | entre 9,5 y 11 s | 10,11, 10,11, 10,42, 10,11, 10,11 s | Sí |
  | 4. Indeterminadas | unas 8 (dos por escritor) | 8 en las cinco | Sí |
  | 5. Indeterminadas, como mucho una vez | I-08 `verified` | 1, 0, 1, 1, 1 en el log; ninguna repetida | Sí |

- **Por ejecución:**

| Ejecución | Líder nueva (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Escrituras `ok` | ¿El controlador quedó en la minoría? |
|---|---|---|---|---|---|
| 1 | 5,88 | 10,11 | 8 (1) | 138403 | no |
| 2 | 7,39 | 10,11 | 8 (0) | 127275 | sí |
| 3 | 6,37 | 10,42 | 8 (1) | 126387 | no |
| 4 | 6,88 | 10,11 | 8 (1) | 129778 | sí |
| 5 | 7,39 | 10,11 | 8 (1) | 127690 | sí |

- **Propiedades:** `I-01`, `I-02`, `I-03`, `I-04` e `I-08` `verified` en las cinco ejecuciones.
- **Versión ejecutada:** `0e6a2d1`, que **no** incluye el cambio que hace nacer las particiones con la época de líder 1. Por eso las épocas observadas son una menos que las predichas (0 → 1 en lugar de 1 → 2); la regla es la misma.
- **Diferencias con la predicción:** la líder nueva llegó entre 5 y 6,5 s en dos ejecuciones (1 y 3). En las ejecuciones 2, 4 y 5 el controlador estaba en la minoría aislada, junto a la líder: la mayoría tuvo que elegir otro controlador por Raft, que empieza con un periodo de gracia antes de cercar, y la líder nueva llegó a los 6,88 y 7,39 s. Ese caso es el de EXP-013; esta predicción no lo separaba. La ventana sin `ok` no cambia, porque la decide el segundo plazo de la carga (10 s), que llega después del cerco en todos los casos.

## Hallazgos no previstos

- **El controlador cae en la minoría tres veces de cinco.** El escenario aísla a la líder de la partición y a otro nodo; el controlador es uno de los cinco nodos, elegido por Raft, y no se fija. En estas ejecuciones estaba entre los dos aislados en tres de cinco. Para separar los dos casos, el escenario tendría que elegir los nodos aislados según quién es el controlador, como hace EXP-013.

## Conclusión e incertidumbre

- **Conclusión:** una líder de partición aislada en la minoría no confirma nada mientras está aislada, y la mayoría elige otra sin perder ninguna escritura confirmada. La carga tarda unos 10 s en volver a escribir: dos plazos de 5 s, porque solo vuelve a buscar la líder cuando una escritura vence, y la primera vez todavía no hay cerco.
- **Límites:** una sola máquina; una partición; la partición de red no se repara dentro de la carga, así que no se observa qué pasa con el log de la antigua líder al volver (eso necesita el truncamiento por época).
- **Incertidumbre restante:** la ventana depende del plazo de la carga, no de Bitácora: un cliente que vuelva a preguntar los metadatos antes la acortaría hasta la del cerco (6 a 7,5 s).
- **Acciones:** ninguna sobre el código.
