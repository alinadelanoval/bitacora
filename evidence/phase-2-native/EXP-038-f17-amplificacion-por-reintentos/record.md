# EXP-038: el presupuesto de reintentos frena la amplificación

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-50 (#30), BIT-91 (#92); RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F17` con `F15`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** mientras una partición no tiene líder, el productor no multiplica sus peticiones. El presupuesto de reintentos le deja como mucho 10 seguidos, más uno por cada lote nuevo, así que la amplificación de toda la ejecución es despreciable. El coste es que un lote que agota el presupuesto antes de que haya líder nueva termina `indeterminate`, aunque el productor sea idempotente.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Esta combinación se ejecutó una vez sobre `75203f0`, al validar la carga (#152). No cuenta como repetición. Hubo 46 386 escrituras `ok` y 3 indeterminadas, las tres por «presupuesto de reintentos agotado». La carga aún no contaba intentos ni lotes. El mecanismo de abajo se dedujo del código después de esa ejecución.

La carga configura el productor con `RetryBudget: 1`: cada lote nuevo repone un
testigo, hasta un máximo de 10. Al caer la líder, los cuatro escritores acaban
bloqueados en los lotes de sus particiones, así que no se abren lotes nuevos y
el presupuesto no se repone. Cada reintento contra el nodo caído falla al
instante («conexión rechazada»). La espera entre intentos empieza en 50–100 ms y
se duplica hasta 0,5–1 s, de modo que 10 reintentos de un solo lote duran unos
5,6 s. El cerco llega entre 5 y 6,5 s después de la caída, más 0,5–1 s si el
nodo caído era también el controlador.

1. **Las ocho propiedades `verified`.**
2. **Entre 5 y 25 reintentos en toda la ejecución** (`producer_attempts` − `producer_batches`): unos 10 durante la caída y unos pocos más al buscar a la líder nueva.
3. **La amplificación de toda la ejecución está por debajo de 1,001** (`producer_attempts` / `producer_batches`).
4. **Entre 0 y 8 escrituras `indeterminate`**, todas por «presupuesto de reintentos agotado». Ninguna aparece dos veces en el log.
5. **Entre 5 y 8 s sin escrituras `ok`**, como en EXP-031.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** `kill` de la líder de la partición 0 a los 5 s; no vuelve.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-038-f17-amplificacion-por-reintentos/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** intentos y lotes, de `summary.json`; los motivos de las indeterminadas, de `errors` en el mismo archivo.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-038`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas, de cualquier partición. Los tiempos se cuentan desde la caída. Los reintentos son `producer_attempts` − `producer_batches`.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Entre 5 y 25 reintentos en toda la ejecución | Entre 11 y 15 | Sí |
| 3. Amplificación por debajo de 1,001 | 1,0004 como mucho | Sí |
| 4. Entre 0 y 8 `indeterminate`, por presupuesto; ninguna dos veces en el log | Entre 1 y 4, todas por «presupuesto de reintentos agotado»; 4 de las 10 llegan al log, una vez cada una | Sí |
| 5. Entre 5 y 8 s sin escrituras `ok` | Entre 5,05 y 5,92 s | Sí |

| Ejecución | Líder nueva (s) | Sin `ok` (s) | Reintentos / lotes | Amplificación | Indeterminadas (en el log) |
|---|---|---|---|---|---|
| 1 | 5,40 | 5,05 | 11 / 38 657 | 1,00028 | 1 (1) |
| 2 | 5,89 | 5,92 | 11 / 37 908 | 1,00029 | 1 (1) |
| 3 | 6,30 | 5,13 | 14 / 37 278 | 1,00038 | 3 (0) |
| 4 | 6,30 | 5,30 | 15 / 38 427 | 1,00039 | 4 (1) |
| 5 | 5,80 | 5,05 | 11 / 38 862 | 1,00028 | 1 (1) |

En las cinco cayó n1, líder de la partición 0; el controlador estaba en otro nodo.

Unos 10 de los reintentos son los testigos del presupuesto, gastados contra el nodo caído; el resto, los que reponen los lotes nuevos y otro reintento gasta enseguida. Las ejecuciones con más indeterminadas son las que más reintentos tienen.

## Hallazgos no previstos

Ninguno nuevo. Como en EXP-031, algunas indeterminadas se agotan en menos de 0,3 s, porque el presupuesto lo comparten los cuatro escritores.

## Conclusión e incertidumbre

- **Conclusión:** el presupuesto de reintentos acota la amplificación. Durante una caída de casi 6 s, el productor hace como mucho 15 intentos de más en toda la ejecución, frente a unos 38 000 lotes. El coste es convertir en indeterminadas de 1 a 4 escrituras que un reintento sin límite habría podido confirmar.
- **Límites:** una sola máquina; `RetryBudget: 1` y un máximo de 10 testigos, la configuración de la carga. Con otro presupuesto cambian las cifras, no el mecanismo. Añadido el 2026-12-29: no hay ejecuciones sin presupuesto, así que no se sabe cuántos reintentos evita; y la amplificación se calcula sobre todos los lotes de la ejecución, casi todos fuera de la caída.
- **Incertidumbre restante:** ninguna sobre lo predicho.
- **Acciones:** ninguna sobre el código.
