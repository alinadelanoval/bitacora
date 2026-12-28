# EXP-033: la red sana y la antigua líder se reconcilia

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05; ADR-021
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-02`, `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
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

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-033`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el tiempo desde el corte hasta que las escrituras vuelven a confirmarse con normalidad. Cuando una sola escritura aislada parte el hueco en dos, se dan las dos partes. Los tiempos se cuentan desde el corte.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified`; una sola historia (I-04) | Las ocho `verified` en las cinco | Sí |
| 2. Entre 9,5 y 11,5 s sin escrituras `ok` | **Entre 12,26 y 12,67 s** sin `ok` en la partición 0, que solo vuelve a confirmar al sanar. Las otras dos confirman una escritura cuando el cerco reduce su ISR y vuelven a esperar | **No** |
| 3. Entre 0 y 2 `indeterminate`; reintentos entre 2 y 15 | Ninguna indeterminada; 5 reintentos en cada ejecución | Sí |
| 4. Al sanar, la antigua líder trunca una vez, entre 1 y 10 registros, y vuelve al ISR en menos de 3 s | Trunca 1 o 2 registros de la partición 0, una vez. Ella y el nodo que la acompañaba vuelven al ISR entre 0,02 y 0,5 s después de sanar | Sí |
| 5. Lo truncado no se pierde ni se duplica | I-03 e I-08 `verified`; ningún `id` aparece dos veces | Sí |
| 6. El grupo no pierde progreso; si el controlador queda en la mayoría, no se reparte | No se pierde progreso: I-06 e I-07 `verified`, ninguna escritura sin leer. Pero **los tres miembros son expulsados en las cinco ejecuciones**, también en las tres con el controlador en el lado mayoritario, y hay entre 494 y 554 relecturas | **No** |

| Ejecución | Controlador | Cerco (s) | Partición 0 sin `ok` (s) | Expulsión de los tres miembros (s) | Relecturas | Truncado |
|---|---|---|---|---|---|---|
| 1 | Aislado; n4 lo sustituye a los 0,53 s | 7,29 | 12,42 | 11,30 | 554 | 1 registro |
| 2 | En la mayoría | 5,79 y 6,29 | 12,37 | 8,79 | 494 | 1 registro |
| 3 | En la mayoría | 5,80 | 12,32 | 8,79 | 509 | 1 registro |
| 4 | En la mayoría | 5,79 y 6,30 | 12,26 | 8,79 | 541 | 1 registro |
| 5 | Aislado; n4 lo sustituye a los 0,69 s | 7,29 | 12,67 | 10,79 | 524 | 2 registros |

En las cinco se aisló a n1, líder de la partición 0, junto con n5, que no es réplica de ella. El corte duró 12 s.

**Diferencias con la predicción.**

- **Predicción 2.** El cerco eligió a la líder nueva entre 5,8 y 7,3 s, pero la carga siguió escribiendo a n1 hasta sanar. El reintento de los 5 s volvió a n1 porque la carga no tenía metadatos nuevos. El de los 10 s también: el cliente pide los metadatos a los nodos por orden de dirección, y n1 es el primero. n1 sigue contestando, y como está aislada se sigue anunciando como líder con la época 1. Es el mismo efecto que EXP-035 provoca a propósito (metadatos obsoletos), aquí con la carga viendo a todos los nodos.
- **Predicción 6.** Un miembro del grupo late a través de cualquier nodo, que reenvía el latido al controlador. El cliente (`GroupConsumer.callAny`) prueba los nodos en orden con un plazo común de 5 s y deja de probar cuando vence. n1, la primera, acepta el latido e intenta reenviarlo, pero no llega al controlador, y lo intenta durante 10 s (`routeTimeout`). Cada latido agota así los 5 s en n1 y no llega a probar los otros cuatro nodos. Con dos latidos perdidos, la sesión de 10 s vence. El log de n1 lo muestra: cinco o seis latidos cancelados por el cliente durante el corte, unos dos por miembro, y tres `UNKNOWN_MEMBER` al sanar.

## Hallazgos no previstos

- **Un defecto del cliente de grupos.** Lo explica la predicción 6. Un nodo vivo pero sin camino al controlador deja sin latidos a todo el grupo si es el primero de la lista. No se pierde nada, porque cada partición se retoma desde lo confirmado, pero el grupo relee unos 500 registros y deja de consumir durante el corte. Se corrige en un cambio aparte, con un plazo por nodo, y se comprobará con un experimento nuevo.
- **Dos `DUPLICATE_SEQUENCE` en cada ejecución, en las particiones 1 y 2.** Sus líderes no cambian, pero su ISR incluía a un nodo aislado, y la escritura en vuelo esperó a que el cerco lo sacara, entre 5,8 y 7,3 s. Esa espera supera el plazo de 5 s, así que el productor reintentó, y la líder reconoció el lote que ya tenía. Por eso hay 5 reintentos y ninguna indeterminada.

## Conclusión e incertidumbre

- **Conclusión:** con la líder aislada en minoría, el lado mayoritario elige otra sin perder ni duplicar nada, y la antigua descarta lo que no confirmó al volver. Pero los clientes no lo aprovechan mientras dura el corte. Los productores y el grupo siguen pidiendo a la líder aislada porque es la primera de su lista y aún contesta. Las escrituras esperan 12 s en lugar de 10, y el grupo es expulsado entero.
- **Límites:** una sola máquina; el nodo aislado era siempre n1, el primero de la lista de los clientes. Con otro nodo aislado, el efecto sobre el grupo no se daría.
- **Incertidumbre restante:** la explicación de la predicción 2 sale del orden en que el cliente pregunta y de lo que contesta n1. La carga no anota a qué nodo pidió los metadatos.
- **Acciones:** corregir `GroupConsumer.callAny` para que un nodo que no contesta no agote el plazo de los demás, y repetir este escenario en un experimento nuevo.
