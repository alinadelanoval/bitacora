# EXP-019: F15, cae el controlador con grupos activos

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-06, RF-07
- **Propiedades que pone a prueba:** `I-03`, `I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** `e4eafbd`
- **Escenario (ID) y workload:** `F15`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** el reparto y el progreso de un grupo sobreviven a la caída del controlador que lo coordina.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-27, en la revisión de #159.
- **Cambios tras la aprobación:** 2026-12-28, antes de la primera ejecución. Se declara qué cliente se usa: los latidos ya no dedican todo su plazo a un nodo que no contesta (#165). Las cinco ejecuciones usan el mismo commit, que incluye ese cambio y se anota en «Commit / versión». Las predicciones no cambian.

El coordinador de los grupos vive en el controlador, y su estado está en el log
de metadatos, que replican los cinco nodos. El controlador nuevo concede a cada
nodo y a cada miembro un plazo de sesión completo antes de expulsarlo.

1. **Cambia el controlador una sola vez.** Los otros cuatro nodos eligen a uno en menos de 2 s.
2. **El grupo no se reparte de nuevo.** Los tres miembros siguen con sus particiones y su época: en el historial no hay ningún `release` entre la caída y el final de la carga.
3. **No se pierde el progreso ni hay dos lectores.** I-06 e I-07 no dan ninguna anomalía. Si ningún miembro retoma una partición, I-06 puede quedar `not_evaluable`.
4. **Las confirmaciones de offsets se retrasan, no retroceden.** Durante la elección pueden quedar `indeterminate`; después vuelven a ser `ok`, y ninguna baja de la última confirmada.
5. **Los datos dependen de los papeles del nodo caído.** En las particiones que lidera, la escritura se detiene entre 6 y 9 s y pasa a otra líder; en las que sigue, espera entre 6 y 8 s a que salga del ISR. I-01 a I-04, I-08 y AI-04 salen `verified`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 45`: cuatro escritores idempotentes y tres consumidores en grupo.
- **Disparador y momento del fallo:** a los 5 s, `kill` del controlador; 12 s después, `restart`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-019-f15-controlador-con-grupos/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/f15-cae-el-controlador.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `e4eafbd` y sin la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-019`, con su huella en `SHA256SUMS`. Las ejecuciones se escribieron en una carpeta temporal; en `runs/` se ha cambiado solo esa ruta por la del repositorio. Los tiempos se miden con `elapsed_us`, que usa un reloj monotónico.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Cambia el controlador una sola vez, en menos de 2 s | Un cambio en cada una, entre 0,52 y 0,77 s después de la caída | Sí |
| 2. Los miembros siguen con sus particiones y su época: ningún `release` entre la caída y el final | Ninguno | Sí |
| 3. I-06 e I-07 sin anomalías | `verified` en las cinco | Sí |
| 4. Las confirmaciones de offsets se retrasan, no retroceden | Tres por ejecución esperan entre 0,36 y 0,61 s, lo que tarda la elección; ninguna queda `indeterminate` ni retrocede | Sí |
| 5. La escritura se detiene entre 6 y 9 s en las particiones que lidera el nodo caído y entre 6 y 8 s en las que sigue; las demás propiedades, `verified` | 8,39 s en la única que lideraba y entre 6,88 y 7,52 s en las que seguía; las ocho propiedades, `verified` | Sí |

| Ejecución | Controlador caído y nuevo | Elección (s) | Espera máxima de una confirmación de offsets (s) | Mayor hueco sin `ok` (s) | Indeterminadas | Relecturas |
|---|---|---|---|---|---|---|
| 1 | n4 → n1 | 0,52 | 0,36 | 7,02 | 0 | 0 |
| 2 | n4 → n2 | 0,77 | 0,61 | 7,02 | 0 | 0 |
| 3 | n5 → n4 | 0,67 | 0,51 | 6,92 | 0 | 0 |
| 4 | n4 → n2 | 0,62 | 0,46 | 7,52 | 0 | 0 |
| 5 | n1 → n4 | 0,56 | 0,41 | 8,39 | 4 | 0 |

En las ejecuciones 1 a 4, el controlador solo era seguidora en los datos. En la quinta era también líder de la partición 0, que cambió de líder.

## Hallazgos no previstos

- **Una partición sin relación con el nodo caído también se detiene.** En la ejecución 5, n1 no tenía copia de la partición 1, y aun así pasó 5,28 s sin escrituras `ok`. Los nodos podían atenderla. La explicación probable es la de EXP-032: los cuatro escritores reparten sus escrituras entre las tres particiones y se quedan esperando en las afectadas. Es una propiedad de la carga, no comprobada aparte.

## Conclusión e incertidumbre

- **Conclusión:** el reparto y el progreso de un grupo sobreviven a la caída del controlador que lo coordina. El nuevo los recupera del log de metadatos: ningún miembro pierde sus particiones ni su posición, y solo notan medio segundo de espera.
- **Límites:** una sola máquina, un grupo de tres miembros y una sola caída del controlador.
- **Incertidumbre restante:** solo en una ejecución el controlador era también líder de datos.
- **Acciones:** ninguna.
