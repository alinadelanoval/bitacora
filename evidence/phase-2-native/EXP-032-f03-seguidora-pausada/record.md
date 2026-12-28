# EXP-032: una seguidora se para sin morir y vuelve

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05; ADR-018
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-03`, `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F3`, W6-RF4-GRUPO, con `--replica-lag-time-max 3s`
- **Afirmación bajo prueba:** una seguidora que se para (`SIGSTOP`) sin morir sale del ISR por retraso, por decisión de su líder y antes de que el controlador la cerque. La partición sigue confirmando con las demás, y al reanudarse la seguidora vuelve al ISR sin reiniciarse. Si además lideraba otra partición, esa partición se recupera como en una caída de líder.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Este escenario se ejecutó una vez sobre `75203f0`, como prueba de humo de las herramientas (#156). No cuenta como repetición. Se pausó n2, seguidora de la partición 0 y líder de la 1.
  - En la partición 0, la líder pidió sacarla del ISR 3,3 s después de pausarla y la readmitió 19 ms después de reanudarla.
  - La partición 1 tuvo líder nueva cuando el controlador cercó a n2, a los 5,8 s.
  - Al volver, n2 truncó 2 registros de la partición 1, y su petición de reducir el ISR como líder antigua fue rechazada.
  - No hubo indeterminadas; la escritura más lenta tardó 10,2 s. Las ocho propiedades salieron `verified`.

  La predicción parte de esa ejecución y del mecanismo.

El plazo de 3 s es menor que la sesión del controlador (6 s), y la líder revisa
el retraso de sus seguidoras cada 1,5 s. Así, la seguidora pausada sale del ISR
entre 3 y 4,5 s después de pararse, antes de que la cerquen. El resto de plazos
son los de EXP-031: cerco entre 5 y 6,5 s, `Produce` de 5 s, reintentos
idempotentes con presupuesto y sesiones de grupo de 10 s.

1. **Las ocho propiedades `verified`.**
2. **En la partición 0, la líder la saca del ISR por retraso.** La líder pide el cambio (`isr_change_requested`) entre 3 y 4,5 s después de la pausa, antes del `broker_fenced` del controlador. La partición 0 está como mucho 4,5 s sin confirmar, y ninguna de sus escrituras vence.
3. **Si la seguidora lidera otra partición, esa partición cambia de líder** con el cerco, entre 5 y 6,5 s después de la pausa, con la época 2. Su escritura en vuelo vence a los 5 s y se reintenta: la latencia máxima de la carga está entre 5 y 11 s, con entre 0 y 4 escrituras `indeterminate`.
4. **Al reanudarse a los 15 s, vuelve sin registrarse de nuevo.** Su proceso no se reinició, así que conserva su `broker_epoch` y el controlador la descerca con su primer latido. Entra en el ISR de la partición 0 en menos de 1 s.
   - En la partición que lideraba, trunca lo que no se confirmó (entre 0 y 10 registros) y pasa a seguidora.
   - Si pide un cambio de ISR como líder antigua, el controlador lo rechaza por época (`isr_change_rejected`) y no tiene efecto.
5. **Ningún miembro del grupo es expulsado.** Los consumidores siguen vivos y su coordinador está en el controlador. Si el nodo pausado es el propio controlador, Raft elige otro en menos de 2 s, que cuenta la sesión de cada miembro desde que asume.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030, y `--replica-lag-time-max 3s` en todos los nodos, en lugar de los 10 s por defecto, para que la salida por retraso llegue antes que el cerco. Con 10 s, el controlador cercaría a la seguidora antes y el experimento no distinguiría los dos mecanismos.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** `stop` (`SIGSTOP`) de la primera seguidora del ISR de la partición 0 a los 5 s; `cont` a los 15 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-032-f03-seguidora-pausada/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -node-args "--replica-lag-time-max 3s" \
    -scenario scripts/experiments/scenarios/f03-seguidora-pausada.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-032`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el tiempo desde la pausa hasta que las escrituras vuelven a confirmarse con normalidad. Cuando una sola escritura aislada parte el hueco en dos, se dan las dos partes. Los tiempos se cuentan desde la pausa.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified` | Las ocho `verified` en las cinco | Sí |
| 2. La líder de la partición 0 saca a la pausada del ISR entre 3 y 4,5 s, antes del cerco; la partición 0 está como mucho 4,5 s sin confirmar | La líder lo pide a los 3,29–3,30 s, antes del cerco. Pero la partición 0 pasa **entre 10,0 y 10,2 s** sin escrituras `ok`, salvo una aislada a los 3,3 s | **No** |
| 3. La partición que lideraba cambia de líder entre 5 y 6,5 s, con la época 2; latencia máxima entre 5 y 11 s; entre 0 y 4 `indeterminate` | Época 2 en las cinco; cambio de líder entre 5,80 y 6,30 s en cuatro, y **a los 7,30 s en la 1**; latencia máxima de 10,08 a 10,20 s; ninguna indeterminada | En parte |
| 4. Vuelve sin registrarse de nuevo y entra en el ISR de la partición 0 en menos de 1 s; trunca entre 0 y 10 registros; su petición como líder antigua se rechaza | Sin registrarse de nuevo; en el ISR de la 0 a los 0,02 s en cuatro ejecuciones y **a los 1,01 s en la 1**; trunca 1 registro en las cinco; petición rechazada en cuatro y ninguna petición en la otra | En parte |
| 5. Ningún miembro del grupo es expulsado | Ninguna expulsión ni cambio de asignación. En la ejecución 1, el nodo pausado era el controlador: Raft eligió otro en 0,63 s | Sí |

| Ejecución | Salida del ISR de la 0 (s) | Cerco y líder nueva de la 1 (s) | Partición 0 sin `ok` (s) | Latencia máxima (s) | Vuelta al ISR de la 0 (s tras reanudar) | Truncado |
|---|---|---|---|---|---|---|
| 1 | 3,30 | 7,30 | 3,32 + 6,84 | 10,17 | 1,01 | 1 registro |
| 2 | 3,30 | 6,30 | 3,30 + 6,70 | 10,08 | 0,02 | 1 registro |
| 3 | 3,29 | 5,80 | 3,29 + 6,91 | 10,20 | 0,02 | 1 registro |
| 4 | 3,29 | 5,80 | 3,29 + 6,71 | 10,08 | 0,02 | 1 registro |
| 5 | 3,29 | 5,80 | 3,31 + 6,86 | 10,18 | 0,02 | 1 registro |

En las cinco se pausó n2, seguidora de la partición 0 y líder de la 1.

**Diferencias con la predicción.**

- **Predicción 2.** La líder de la partición 0 hizo lo previsto: sacó a n2 del ISR a los 3,3 s y podía confirmar desde entonces. Pero nadie le escribía. Los cuatro escritores reparten sus escrituras por turno entre las tres particiones, así que cada uno acaba esperando a la partición 1, cuya líder estaba pausada. La predicción medía la partición 0 sin tener en cuenta que sus escritores dependen de las otras.
- **Predicción 3.** Las escrituras no se reanudan con la líder nueva, a los 5,8 s, sino a los 10 s, al reanudarse n2. La escritura en vuelo hacia n2 vence a los 5 s. Para entonces el cerco aún no ha llegado y los metadatos siguen señalando a n2, así que el reintento vuelve a ella y espera otros 5 s. La latencia máxima, dos plazos, cabe en el rango; el cerco tardío de la ejecución 1 no. Allí n2 era también el controlador, y el nuevo da a cada nodo una sesión completa desde que asume, 0,63 s después. La predicción 5 contaba con ese caso para el grupo; la 3 no lo sumó al rango.
- **Predicción 4.** En la ejecución 1, la líder pidió devolver a n2 al ISR 10 ms antes de que el controlador la descercara. Se rechazó, y la repitió 1 s después.

## Hallazgos no previstos

- **Una partición detenida detiene a todas.** Es el mismo efecto que en EXP-031, ahora con un nodo vivo: mientras una partición no responde, ninguna escritura se confirma en ninguna, aunque sus líderes puedan. Lo causa la forma de la carga, que tiene una sola escritura en vuelo por escritor y reparte por turno. Con escritores por partición, las otras dos seguirían confirmando.

## Conclusión e incertidumbre

- **Conclusión:** una seguidora pausada sale del ISR por retraso a los 3,3 s, antes de que la cerquen, sin perder nada y sin indeterminadas. La partición que lideraba cambia de líder con el cerco. Al reanudarse, el nodo vuelve en 20 ms, sin registrarse de nuevo, y descarta el único registro sin confirmar. Lo que falló fue el tiempo sin confirmar: unos 10 s, no 4,5, porque la carga queda bloqueada en la partición detenida y su reintento vuelve a la líder pausada.
- **Límites:** una sola máquina; la pausa es `SIGSTOP`, que detiene el proceso entero, no solo su copia.
- **Incertidumbre restante:** el caso del controlador pausado tiene una sola ejecución.
- **Acciones:** ninguna sobre el código. Repetirlo con escritores por partición separaría el efecto de la carga del efecto del sistema.
