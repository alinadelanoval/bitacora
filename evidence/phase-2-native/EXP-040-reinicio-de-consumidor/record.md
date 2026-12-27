# EXP-040: un consumidor muere sin confirmar y otro ocupa su lugar

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-70 y BIT-71 (#87), BIT-91 (#92); RF-07, RF-08
- **Propiedades que pone a prueba:** `I-06`, `I-07`; también `I-01`–`I-04`, `I-08` y `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
