# EXP-034: respuestas perdidas y reintento sin duplicado

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-09; ADR-019
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
