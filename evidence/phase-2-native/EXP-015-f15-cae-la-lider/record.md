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
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 30` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `kill` de la líder a los 5 s; no se reinicia.
- **Revisión de la predicción:** versionada en `0e6a2d1` antes de ejecutar
  (es la versión ejecutada). La revisora la aprobó el
  2026-12-23 (#123), después de las ejecuciones; el procedimiento pide
  aprobarla antes.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-015-f15-cae-la-lider/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 30 \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt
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
  | 2. Nueva líder | entre 5 y 6,5 s, época 2, ISR de 3 | 5,88, 6,38, 5,89, 5,88, 7,38 s; n2, época 1, ISR {n2, n3, n4} | 4 de 5; época una menos (ver arriba) |
  | 3. Ventana sin `ok` | entre 5 y 7,5 s | 6,88, 7,38, 5,94, 6,90, 8,38 s | 4 de 5; la quinta, 8,38 s |
  | 4. Ritmo después | a ±20 % del de antes | después / antes: 1,11, 1,11, 1,15, 1,12, 1,15 | Sí |
  | 5. Indeterminadas, como mucho una vez; ninguna `fail` en el log | I-08 `verified` | 1, 0, 3, 0, 2 en el log; ninguna repetida; I-03 e I-04 `verified` | Sí |

- **Por ejecución:**

| Ejecución | Líder nueva (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | `NOT_LEADER` | Ritmo antes → después (ok/s) | ¿Era también el controlador? |
|---|---|---|---|---|---|---|
| 1 | 5,88 | 6,88 | 460 (1) | 0 | 3959 → 4408 | no |
| 2 | 6,38 | 7,38 | 496 (0) | 4 | 3581 → 3966 | no |
| 3 | 5,89 | 5,94 | 460 (3) | 0 | 3496 → 4024 | no |
| 4 | 5,88 | 6,90 | 459 (0) | 1 | 3624 → 4041 | no |
| 5 | 7,38 | 8,38 | 572 (2) | 4 | 3498 → 4027 | sí |

- **Propiedades:** `I-01`, `I-02`, `I-03`, `I-04` e `I-08` `verified` en las cinco ejecuciones.
- **Versión ejecutada:** `0e6a2d1`, que **no** incluye el cambio que hace nacer las particiones con la época de líder 1. Por eso las épocas observadas son una menos que las predichas (0 → 1 en lugar de 1 → 2); la regla es la misma.
- **Diferencias con la predicción:** en la ejecución 5 la líder de la partición era además el controlador; hubo que elegir otro y la líder nueva llegó a los 7,38 s, la ventana a los 8,38 s. Es el caso de EXP-052.

## Hallazgos no previstos

- **Cientos de escrituras indeterminadas, no unas pocas.** La predicción decía que las escrituras «fallan en el acto» y que la carga vuelve a intentarlo, pero no daba un número. Hubo entre 459 y 572 por ejecución, unas 8 cada 100 ms durante la ventana, todas con error de canal: la conexión con el proceso muerto se rechaza al instante, la carga pregunta los metadatos, todos los nodos siguen nombrando a la antigua líder hasta el cerco, y la escritura siguiente vuelve a fallar. Ninguna de ellas llegó a escribirse salvo las que estaban en vuelo en la caída (entre 0 y 3 en el log). La carga cuenta como indeterminado todo error de transporte, aunque la conexión ni siquiera llegara a abrirse; un cliente que distinguiera «conexión rechazada» (la petición no salió) podría contarlas como fallos seguros.
- **Algunas escrituras reciben `NOT_LEADER`.** En tres ejecuciones, entre 1 y 4 escrituras llegaron a n2 justo antes de que aplicara el `LeaderChange` y recibieron `NOT_LEADER`: n2 todavía era seguidora. Es el error previsto para ese caso y no se escriben.

## Conclusión e incertidumbre

- **Conclusión:** cuando cae la líder de una partición, el controlador la cerca y nombra otra del ISR unos 6 s después, con la época siguiente y sin perder ninguna escritura confirmada. Las escrituras se reanudan en cuanto la carga encuentra la líder nueva, y el ritmo vuelve a ser algo mayor que antes: hay una seguidora menos a la que esperar.
- **Límites:** una sola máquina; una partición; la antigua líder no vuelve (su reincorporación necesita el truncamiento por época); versión sin las particiones nacidas en época 1.
- **Incertidumbre restante:** el número de indeterminadas depende de cómo reintenta la carga, no de Bitácora; con otro cliente sería distinto. Si la antigua líder y el controlador coinciden, la ventana crece hasta unos 8,4 s (una ejecución; EXP-052 lo mide).
- **Acciones:** ninguna sobre el código. Valorar que la carga distinga una conexión rechazada de un plazo vencido.
