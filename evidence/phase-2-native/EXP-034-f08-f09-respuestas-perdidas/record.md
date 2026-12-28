# EXP-034: respuestas perdidas y reintento sin duplicado

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-09; ADR-019
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F8` y `F9`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** cuando la líder escribe y confirma un lote pero su respuesta no llega al productor (F8), el productor idempotente lo reintenta con la misma secuencia. La líder reconoce la copia (F9), responde con el offset original y no la escribe otra vez: cada escritura queda una sola vez en el log.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Una versión de este escenario con un solo corte se ejecutó una vez sobre `75203f0`, como prueba de humo (#156). No cuenta como repetición.
  - Las cuatro escrituras que estaban en vuelo hacia la partición 0 iban en un mismo lote, que se reintentó al vencer el plazo de 5 s.
  - La líder lo respondió con `DUPLICATE_SEQUENCE`: hubo 43 663 intentos para 43 662 lotes y ninguna indeterminada.
  - Todas las particiones dejaron de confirmar durante el corte, porque los cuatro escritores acabaron esperando a la partición 0.
  - Con un solo corte, cada ejecución ponía a prueba un único reintento, así que el escenario se cambió, antes de esta predicción, a tres cortes de 5 s separados por 5 s.

`drop load->leader` deja pasar las peticiones de la carga a la líder de la
partición 0 y pierde sus respuestas. La líder sigue latiendo al controlador y
copiando a sus seguidoras, así que escribe, confirma y no la cercan. El plazo de
cada `Produce` es de 5 s, igual que el corte. El intento que vence lo hace
cuando el corte ya ha terminado o está a punto, y su reintento llega con la red
reparada.

1. **Las ocho propiedades `verified`;** en particular, I-08: ningún `id` aparece en dos offsets.
2. **La líder no cambia.** La partición 0 sigue en la época 1 todo el experimento y no hay `broker_fenced`.
3. **Cada corte se resuelve con un reintento que la líder reconoce.** Entre 3 y 6 respuestas `DUPLICATE_SEQUENCE` en el log de la líder, con el offset del original. `producer_attempts` − `producer_batches` está entre 3 y 10.
4. **Ninguna escritura `indeterminate` ni `fail`.**
5. **Tres ventanas sin `ok`, de entre 4,5 y 6,5 s cada una.** La latencia máxima está entre 5 y 6,5 s: un plazo vencido y su reintento.
6. **El grupo sigue sin expulsiones.** Las peticiones de los consumidores a la líder también pierden sus respuestas durante el corte, pero sus latidos van al coordinador. Si el coordinador está en la misma líder, pierden como mucho 5 s de latidos, menos que la sesión de 10 s. I-06 e I-07 `verified`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030; el productor idempotente es lo que se pone a prueba.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 45`, para que dure más que los tres cortes.
- **Disparador y momento del fallo:** `drop load->leader` a los 5, 15 y 25 s, durante 5 s cada vez, y `heal` después de cada uno.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-034-f08-f09-respuestas-perdidas/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/f08-respuestas-perdidas.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las respuestas `DUPLICATE_SEQUENCE` se cuentan en las líneas `rpc` de `nodes/`, por su `error_code`.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-034`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas, de cualquier partición. Los tiempos se cuentan desde el primer corte. Los reintentos son `producer_attempts` − `producer_batches`.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified`; ningún `id` en dos offsets | Las ocho `verified` en las cinco | Sí |
| 2. La líder no cambia | La partición 0 sigue en la época 1; ningún `broker_fenced` | Sí |
| 3. Cada corte se resuelve con un reintento que la líder reconoce: entre 3 y 6 `DUPLICATE_SEQUENCE`; reintentos entre 3 y 10 | Exactamente 3 `DUPLICATE_SEQUENCE` en cada ejecución, uno por corte, todos de n1 en la partición 0; 3 reintentos | Sí |
| 4. Ninguna `indeterminate` ni `fail` | Ninguna en las cinco | Sí |
| 5. Tres ventanas sin `ok` de entre 4,5 y 6,5 s; latencia máxima entre 5 y 6,5 s | Tres ventanas de 5,05 a 5,10 s, que empiezan con cada corte; latencia máxima de 5,08 a 5,10 s | Sí |
| 6. El grupo sigue sin expulsiones | Ninguna expulsión ni cambio de asignación; I-06 e I-07 `verified` | Sí |

| Ejecución | Ventanas sin `ok` (s) | `DUPLICATE_SEQUENCE` | Reintentos / lotes | Latencia máxima (s) |
|---|---|---|---|---|
| 1 | 5,07 · 5,07 · 5,05 | 3 | 3 / 36 918 | 5,09 |
| 2 | 5,05 · 5,06 · 5,08 | 3 | 3 / 37 266 | 5,09 |
| 3 | 5,06 · 5,09 · 5,07 | 3 | 3 / 37 094 | 5,10 |
| 4 | 5,08 · 5,09 · 5,05 | 3 | 3 / 36 829 | 5,10 |
| 5 | 5,06 · 5,06 · 5,06 | 3 | 3 / 37 244 | 5,08 |

Cada `DUPLICATE_SEQUENCE` llega unos 5 s después del comienzo de su corte, justo cuando se repara la red: es el reintento del lote cuya respuesta se perdió.

## Hallazgos no previstos

Ninguno.

## Conclusión e incertidumbre

- **Conclusión:** cuando se pierde la respuesta de una escritura ya hecha, el reintento del productor idempotente no la duplica. La líder lo reconoce por su secuencia y responde con el offset original. Las quince respuestas perdidas de la campaña se resolvieron así, sin una sola indeterminada.
- **Límites:** una sola máquina. El corte dura lo mismo que el plazo de `Produce`, así que el reintento llega siempre con la red reparada. Un corte más largo pondría a prueba varios reintentos del mismo lote, que EXP-039 cubre con el arnés.
- **Incertidumbre restante:** ninguna sobre lo predicho.
- **Acciones:** ninguna sobre el código.
