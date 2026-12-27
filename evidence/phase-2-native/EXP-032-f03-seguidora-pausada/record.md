# EXP-032: una seguidora se para sin morir y vuelve

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05; ADR-018
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-03`, `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
