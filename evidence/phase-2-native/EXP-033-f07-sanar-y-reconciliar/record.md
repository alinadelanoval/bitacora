# EXP-033: la red sana y la antigua líder se reconcilia

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05; ADR-021
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-02`, `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F7`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** una líder aislada en minoría escribe lo que le llega, pero no lo confirma. Al sanar la red, descarta ese sufijo sin confirmar (truncamiento por época) y copia la historia de la mayoría: queda una sola historia. El productor idempotente vuelve a escribir en la líder nueva lo que la antigua había aceptado sin confirmar, y lo escribe una sola vez.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Este escenario se ejecutó una vez con W5-RF4 sobre `75203f0` al validar `main`, y otra después de integrar el truncamiento (#144). Hubo 8 indeterminadas y un truncamiento, con todas las propiedades `verified`. Con W6-RF4-GRUPO no se ha ejecutado. EXP-012 midió con W5-RF4 la parte del aislamiento: de 10,1 a 10,4 s sin confirmar.

Los plazos son los de EXP-031. El escenario aísla a la líder de la partición 0
junto con el nodo que no es réplica de esa partición. La carga sigue viendo a
los cinco nodos. Los otros tres tienen mayoría para Raft y al menos dos
réplicas de cada partición, así que todas las particiones siguen pudiendo
confirmar en ese lado.

La escritura que estaba en vuelo hacia la líder aislada vence a los 5 s. Si el
cerco aún no ha llegado, los metadatos todavía señalan a la antigua líder y el
reintento vuelve a ella. El siguiente vence a los 10 s y, para entonces, ya hay
líder nueva. Cada intento que vence gasta un solo testigo del presupuesto, así
que no se agota.

1. **Las ocho propiedades `verified`;** en particular, I-04: una sola historia.
2. **Entre 9,5 y 11,5 s sin escrituras `ok`.** Dos plazos de 5 s, como en EXP-012. Si el cerco llega antes del primer reintento, la ventana baja a entre 5 y 7,5 s.
3. **Entre 0 y 2 escrituras `indeterminate`.** Los reintentos (`producer_attempts` − `producer_batches`) están entre 2 y 15.
4. **Al sanar, la antigua líder trunca y se reconcilia.** Trunca una vez su sufijo sin confirmar (`log_truncated`, entre 1 y 10 registros). Lo mismo el nodo que la acompañaba, si lideraba otra partición. Las dos vuelven al ISR en menos de 3 s después de sanar.
5. **Lo truncado no se pierde ni se duplica.** Un registro truncado de un lote que la carga reintentó aparece en la lectura final una sola vez, escrito por la líder nueva (I-08). Ninguno aparece dos veces.
6. **El grupo no pierde progreso.** Si el controlador queda en el lado mayoritario, el grupo no se reparte. Si queda aislado, Raft elige otro en menos de 2 s y puede haber un reparto, sin expulsiones. I-06 e I-07 `verified`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** a los 5 s, `partition old,spare | rest`: la líder de la partición 0 y el nodo que no es réplica de esa partición quedan separados de los otros tres, en silencio. A los 17 s, `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-033-f07-sanar-y-reconciliar/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f05-lider-en-minoria.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** los registros truncados salen de `log_truncated` (offsets `from` y `to`) y de las instantáneas de `metrics/` antes y después de sanar. Su aparición en la lectura final se busca en `history.ndjson`.

## Evidencia

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
