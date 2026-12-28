# EXP-040: un consumidor muere sin confirmar y otro ocupa su lugar

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-70 y BIT-71 (#87), BIT-91 (#92); RF-07, RF-08
- **Propiedades que pone a prueba:** `I-06`, `I-07`; también `I-01`–`I-04`, `I-08` y `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** reinicio de consumidor, W6-RF4-GRUPO-CAIDAS
- **Afirmación bajo prueba:** cuando un consumidor muere sin confirmar ni salir del grupo, su partición vuelve a repartirse cuando vence su sesión. Quien la recibe retoma desde lo último confirmado: no se salta nada y relee lo que el muerto había leído sin confirmar (al menos una vez). Nunca hay dos miembros vivos con la misma partición.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Esta combinación se ejecutó una vez sobre `75203f0`, con `-duration 35`, como prueba de humo de las herramientas (#156). No cuenta como repetición.
  - Hubo 3 caídas, 305 relecturas y 2402 escrituras `ok` sin leer al terminar, con I-06 (7 reanudaciones) e I-07 `verified`.
  - Los eventos del coordinador mostraron lo que se describe abajo: la partición 0 pasó 19 s sin consumirse, y `lg-3` se quedó sin partición desde el primer reparto tras la caída.
  - La predicción parte de esa ejecución y de leer `internal/group/assign.go`.

Cada 10 s, el primer consumidor (`lg-1`, después `lg-1-r1`, `lg-1-r2`…) cae
con `GroupConsumer.Abort`: deja de latir sin confirmar ni salir, y entra otro
con un identificador nuevo. Con 35 s de carga, caen tres: a los 10, 20 y 30 s.

Los miembros laten cada 3 s y el coordinador expulsa a uno tras 10 s sin
latido. El reparto es por rangos: con los miembros ordenados por identificador,
los tres primeros reciben una partición cada uno y el cuarto ninguna. No es
pegajoso, así que cada entrada o salida puede mover particiones de miembros
vivos. El sustituto `lg-1-rN` se ordena antes que `lg-2` y `lg-3`. Por eso,
mientras el muerto sigue en el grupo:
- el muerto conserva una partición, que nadie consume;
- `lg-3` se queda sin ninguna;
- una partición puede ir a otro sustituto que muere antes de tomarla.

1. **I-06 e I-07 `verified`,** y también I-01 a I-04, I-08 y AI-04. Ningún reparto deja a dos miembros vivos con la misma partición, y cada partición se retoma desde su último offset confirmado.
2. **Tres caídas** (`consumer_crashes` = 3).
3. **Cada muerto se expulsa por vencer su sesión** (`member_expelled`, `session_timeout`), entre 10 y 11,5 s después de su último latido, nunca antes.
4. **Una partición pasa entre 10 y 21 s sin consumirse** en el peor caso de cada ejecución. Son 10 s si la recibe un miembro vivo, y hasta dos sesiones si antes se le asigna a otro sustituto que muere sin tomarla.
5. **Al menos una vez.** Hay entre 50 y 1500 relecturas por ejecución: lo leído y no confirmado por el muerto, y lo que leían los miembros vivos a los que el reparto quita la partición. No hay ningún hueco: I-06 garantiza que nada entre lo confirmado y lo leído se salta.
6. **Al terminar, entre 0 y 5000 escrituras `ok` quedan sin leer por el grupo,** todas en particiones que esperaban la expulsión del último muerto. No es una pérdida, porque siguen en el log y se leerían desde lo confirmado; es lo que tarda en detectarse una caída.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga es W6-RF4-GRUPO-CAIDAS: la de EXP-030 con un consumidor que cae cada 10 s. No hay fallo de nodo.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO-CAIDAS (`tools/loadgen/workloads/w6-rf4-grupo-caidas.json`), con `-duration 35`, para que la tercera caída llegue antes del final.
- **Disparador y momento del fallo:** la propia carga, a los 10, 20 y 30 s; el escenario no inyecta nada y espera 20 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-040-reinicio-de-consumidor/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo-caidas.json -duration 35 \
    -scenario scripts/experiments/scenarios/f00-sin-fallos.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las relecturas y las escrituras sin leer, como en EXP-030. El tiempo sin consumir de cada partición va de su último `read` o `release` hasta el siguiente `acquire`. Los repartos y expulsiones salen de los eventos del coordinador en `nodes/`.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-040`, con su huella en `SHA256SUMS`.

Los tiempos se cuentan desde el comienzo del escenario. Los reintentos son `producer_attempts` − `producer_batches`. Las relecturas y las escrituras sin leer se cuentan como dice el procedimiento.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-06 e I-07 `verified`, y también I-01 a I-04, I-08 y AI-04 | Las ocho `verified` en las cinco; I-06, de 6 a 7 reanudaciones desde lo confirmado; I-07, 9 periodos de uso | Sí |
| 2. Tres caídas | `consumer_crashes` = 3 en las cinco | Sí |
| 3. Cada muerto se expulsa por vencer su sesión, entre 10 y 11,5 s después de su último latido | Los dos primeros muertos, por `session_timeout`, entre 8,8 y 9,9 s después de caer. El tercero cae a los 30 s y la carga termina antes de que venza su sesión | Sí, con una medida indirecta |
| 4. Una partición pasa entre 10 y 21 s sin consumirse en el peor caso | Entre 19,0 y 19,6 s, siempre la partición 0 | Sí |
| 5. Entre 50 y 1500 relecturas, sin huecos | Entre 247 y 318; I-06 `verified` | Sí |
| 6. Al terminar, entre 0 y 5000 escrituras sin leer, en particiones que esperan la expulsión del último muerto | Entre 2387 y 2454, todas en la partición 0, que tenía el tercer muerto | Sí |

| Ejecución | Caídas | Expulsiones (s) | Partición sin consumir (s) | Relecturas | Sin leer al terminar |
|---|---|---|---|---|---|
| 1 | 3 | 19,80 y 28,80 | 19,0 | 287 | 2454 |
| 2 | 3 | 19,79 y 28,79 | 19,0 | 318 | 2405 |
| 3 | 3 | 19,79 y 28,80 | 19,0 | 305 | 2417 |
| 4 | 3 | 19,79 y 28,79 | 19,0 | 300 | 2387 |
| 5 | 3 | 19,80 y 29,30 | 19,6 | 247 | 2427 |

El coordinador no anota cada latido, así que la predicción 3 se comprueba de forma indirecta. Los muertos laten cada 3 s, así que su último latido fue entre 0 y 3 s antes de caer. Una expulsión entre 8,8 y 9,9 s después de la caída cabe en los 10 s de sesión contados desde el último latido, y ninguna llegó antes.

Las cinco ejecuciones siguen la misma secuencia, la que describe la predicción:

1. A los 10 s cae `lg-1`, que tenía la partición 0, y entra `lg-1-r1`. El nuevo reparto da la 1 a `lg-1-r1` y deja a `lg-3` sin ninguna. La 0 sigue asignada al muerto.
2. A los 19,8 s se expulsa a `lg-1`. Según el reparto por rangos, la partición 0 va a `lg-1-r1`, que cae en ese mismo momento sin llegar a tomarla: no hay ningún `assignment_changed` que se la dé.
3. A los 28,8 s se expulsa a `lg-1-r1`, y la partición 0 va a `lg-1-r2`. Este la consume un segundo y cae a los 30 s.
4. La partición 0 queda sin consumir hasta el final.

## Hallazgos no previstos

Ninguno. La predicción se escribió después de ver este comportamiento en la prueba de humo y leer el reparto, y las cinco ejecuciones lo repiten.

## Conclusión e incertidumbre

- **Conclusión:** un consumidor que muere sin salir no pierde ni salta nada: cada partición se retoma desde lo último confirmado, con unas 300 relecturas por ejecución. El coste es de disponibilidad. Detectar la muerte cuesta una sesión completa, 10 s. Como el reparto no es pegajoso y los sustitutos se ordenan antes que los vivos, una partición puede ir a otro muerto y esperar casi dos sesiones, unos 19 s.
- **Límites:** una sola máquina; siempre cae el miembro con el identificador más bajo, el peor caso para este reparto.
- **Incertidumbre restante:** la expulsión se compara con la caída, no con el último latido, que no se anota.
- **Acciones:** un reparto que conserve las particiones de los miembros vivos, o que ordene a los sustitutos al final, acortaría la espera. No se cambia antes de la entrega: el comportamiento es correcto y está documentado.
