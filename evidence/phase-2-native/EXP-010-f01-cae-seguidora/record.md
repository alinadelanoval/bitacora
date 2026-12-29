# EXP-010: F1, cae una seguidora y no vuelve

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-03`
- **Commit / versión:** `0e6a2d1` (rama de las predicciones); requisitos previos abajo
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
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** la caída de la primera seguidora del ISR a los 5 s de carga estable (`kill follower`).
- **Revisión de la predicción:** versionada en `5e5f1be` antes de ejecutar
  (la versión ejecutada, `0e6a2d1`, la contiene). La revisora la aprobó el
  2026-12-23 (#122), después de las ejecuciones; el procedimiento pide
  aprobarla antes.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-010-f01-cae-seguidora/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/f01-cae-seguidora.txt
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

Dos intentos de la ejecución 2 no llegaron a empezar la carga y se conservan en `arranques-fallidos/1/`, con su `scenario.log`; se repitió la ejecución en `runs/2` (ver «Hallazgos no previstos»).

## Resultado

- **Resultado observado:**

  | Predicción | Predicho | Observado (5 ejecuciones) | ¿Se cumple? |
  |---|---|---|---|
  | 1. Ninguna pérdida | I-01 a I-04 `verified` | `verified` en las cinco, también I-08 | Sí |
  | 2. Cerco y cambio de ISR | entre 5 y 6,5 s | 5,88, 5,88, 5,88, 6,38, 7,38 s | 4 de 5; la quinta, 7,38 s |
  | 2. Ventana sin `ok` | entre 5 y 7 s | 5,90, 5,89, 5,93, 6,40, 7,42 s | 4 de 5; la quinta, 7,42 s |
  | 3. Indeterminadas | entre 4 y 8 | 4 en las cinco | Sí |
  | 4. Las indeterminadas acaban en el log | todas, una vez | 4 de 4 en las cinco; ninguna repetida | Sí |
  | 5. ISR final y ritmo | tres réplicas; ritmo a ±20 % | ISR {n1, n3, n4}; ritmo después / antes: 1,03, 1,04, 1,02, 1,10, 1,05 | Sí |

- **Por ejecución:**

| Ejecución | Cerco (s) | Ventana sin `ok` (s) | Indeterminadas (en el log) | Escrituras `ok` | Ritmo antes → después (ok/s) | ¿Cayó el controlador? |
|---|---|---|---|---|---|---|
| 1 | 5,88 | 5,90 | 4 (4) | 155499 | 4347 → 4459 | no |
| 2 | 5,88 | 5,89 | 4 (4) | 143121 | 3907 → 4080 | no |
| 3 | 5,88 | 5,93 | 4 (4) | 137166 | 4012 → 4097 | no |
| 4 | 6,38 | 6,40 | 4 (4) | 136622 | 3812 → 4191 | no |
| 5 | 7,38 | 7,42 | 4 (4) | 130426 | 3809 → 3990 | sí |

- **Propiedades:** `I-01`, `I-02`, `I-03`, `I-04` e `I-08` `verified` en las cinco ejecuciones. En cada una, el high watermark final es el número de escrituras `ok` más las 4 indeterminadas: todas las escrituras que la líder recibió quedaron confirmadas una vez.
- **Versión ejecutada:** `0e6a2d1`, que **no** incluye el cambio que hace nacer las particiones con la época de líder 1. Por eso las épocas observadas son una menos que las predichas (0 → 1 en lugar de 1 → 2); la regla es la misma.
- **Diferencias con la predicción:** en la ejecución 5, la seguidora que cayó era además el controlador. Hubo que elegir otro por Raft antes de cercarla, y el cerco llegó a los 7,38 s; la ventana, a los 7,42 s. La predicción no contemplaba ese caso; el de EXP-050 sí (predicción 5, entre 6 y 8 s), y lo cumple.

## Hallazgos no previstos

- **El lanzador puede no arrancar el clúster.** En un intento, un nodo no pudo escuchar en su puerto (`bind: address already in use`) y el lanzador abandonó a los 30 s, antes de la carga. Reserva los puertos y los cierra antes de lanzar los nodos ([`tests/cluster/cluster.go`](../../../tests/cluster/cluster.go), `freeAddrs`), así que otro proceso puede ocuparlos entre medias; el propio comentario lo admite. La causa probable es una conexión saliente de los nodos ya arrancados, que toma un puerto efímero del mismo rango, pero no se ha comprobado. No afecta a ninguna ejecución válida: falla antes de medir. Pasó una vez en este experimento y una en EXP-011, ejecutados seguidos.
- **El cerco llega a los 5,88 s en tres ejecuciones de cinco, igual hasta la centésima.** Con un latido cada 1 s, una sesión de 6 s y una revisión cada 500 ms, el cerco solo puede caer en unos pocos instantes después de la caída; la repetición sugiere que los latidos y las revisiones quedan alineados desde el arranque. No se ha comprobado. El valor está dentro del intervalo predicho.

## Conclusión e incertidumbre

- **Conclusión:** con RF 4 y `min.insync.replicas` 2, la caída de una seguidora detiene las confirmaciones durante el plazo de sesión más una revisión (unos 6 s) y no pierde ninguna escritura confirmada. Las 4 escrituras que vencen durante la espera quedan en el log una vez. Después, la partición sigue con tres réplicas al mismo ritmo.
- **Límites:** una sola máquina; una partición; la seguidora no vuelve (la readmisión es otro experimento); el resultado depende de los plazos de sesión y de revisión configurados.
- **Incertidumbre restante:** cuánto se alarga la ventana cuando cae el controlador se observó una vez (7,4 s); EXP-052 lo mide de forma expresa.
- **Acciones:** ninguna sobre el código.
