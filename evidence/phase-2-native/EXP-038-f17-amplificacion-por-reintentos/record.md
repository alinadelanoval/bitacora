# EXP-038: el presupuesto de reintentos frena la amplificación

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-50 (#30), BIT-91 (#92); RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
