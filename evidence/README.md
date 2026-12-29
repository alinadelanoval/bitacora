# Evidencia de experimentos

Cada experimento pone a prueba una afirmación sobre Bitácora con una predicción
escrita antes de ejecutarlo. Ocupa una carpeta autocontenida con su registro y
los datos de cada ejecución, de modo que cualquiera pueda comprobar el veredicto
a partir de los datos y repetir el experimento con la misma configuración.

## Estructura

```text
evidence/<fase>/EXP-NNN-<nombre>/
├── record.md              registro (plantilla en docs/experiments/TEMPLATE.md)
└── runs/
    ├── 1/                 una carpeta por ejecución, tal como la deja
    │   │                  scripts/experiments/scenario
    │   ├── config.json    opciones de la ejecución y commit del código
    │   ├── scenario.txt   pasos del escenario aplicado
    │   ├── faults.ndjson  cada fallo inyectado, con su instante
    │   ├── history.ndjson historial de operaciones del LoadGen
    │   ├── summary.json   rendimiento, latencias y resultados del LoadGen
    │   ├── loadgen.txt    salida del LoadGen
    │   ├── checker.json   veredicto del Checker por propiedad
    │   ├── checker.txt    el mismo veredicto, legible
    │   ├── nodes/         log JSON de cada nodo
    │   └── metrics/       estado de cada nodo antes, tras cada paso y al final
    ├── 2/
    └── …
```

`metrics/` tiene una instantánea por momento (`before.json`, `step-NN.json`
y `after.json`) con lo que cuenta cada nodo de sí mismo: sus réplicas con su
LEO, su high watermark, su época y el ISR en la líder, sus contadores y lo que
ve del clúster. El formato está en
[`scripts/experiments/README.md`](../scripts/experiments/README.md), «Instantáneas».

| Carpeta | Contenido |
|---|---|
| `phase-1-ray/` | Experimentos del prototipo (cerrados) |
| `phase-2-native/` | Campaña de fallos y carga de la versión Go |
| `phase-3-comparison/` | Comparación entre el prototipo y la versión Go |

Los escenarios están en `scripts/experiments/scenarios/`, con la sintaxis que
documenta `tests/cluster/scenario.go`. Una ejecución se lanza con:

```sh
go run ./scripts/experiments/scenario \
  -scenario scripts/experiments/scenarios/f01-cae-seguidora.txt \
  -workload tools/loadgen/workloads/w5-rf4.json \
  -out evidence/phase-2-native/EXP-010-f01-cae-seguidora/runs/1
```

## Condiciones comunes

Todo experimento usa estas condiciones, salvo que su registro diga en qué se
aparta y por qué.

| Parámetro | Campaña (`phase-2-native/`) | Comparación (`phase-3-comparison/`) |
|---|---|---|
| Nodos | 5 procesos `bitacorad` | 3, como el prototipo; y una fila con 5 |
| Carga | W5-RF4 (`w5-rf4.json`) | W5 (`w5.json`) |
| Factor de replicación | 4, con `min.insync.replicas` 2 | 3, con `min.insync.replicas` 2 |
| Momento del fallo | A los 5 s, con la carga estable | Igual |
| Tras el fallo | Se repara, si el escenario lo permite, y la carga sigue hasta el final | Igual |
| Repeticiones | 5 | 5 por versión |
| Máquina | Una sola, declarada en el registro | La misma para las dos versiones |
| Disco | Sin `fsync` por lote | Sin `fsync` por lote en las dos versiones |

La campaña usa la configuración que se defiende: cinco votantes de Raft y
cuatro réplicas por partición toleran dos fallos simultáneos. La comparación usa
la topología del prototipo, para que las dos versiones se midan en las mismas
condiciones; la fila con cinco nodos muestra el coste de tolerar dos fallos.

Todos los resultados son de una sola máquina: no prueban relojes, discos ni
redes físicas distintos.

## Numeración

Un número no se reutiliza nunca. Los rangos evitan que dos experimentos
preparados a la vez en ramas distintas reciban el mismo número.

| Rango | Experimentos |
|---|---|
| EXP-001–009 | Ya existentes (prototipo y primeros de la versión Go) |
| EXP-010–029 | Los que prepara Alina |
| EXP-030–049 | Los que prepara Melissa |
| EXP-050 en adelante | Conjuntos: dos fallos simultáneos y comparación |

## Revisión

Cada experimento entra por un pull request que revisa la otra integrante:

1. Quien lo prepara sube el `record.md` solo con la afirmación, la predicción
   y el procedimiento.
2. La revisora aprueba la predicción. Hasta entonces no se ejecuta.
3. Quien lo prepara ejecuta las repeticiones y completa el resultado, los
   hallazgos no previstos y la conclusión.
4. La revisora comprueba el veredicto contra `runs/` y lo aprueba.

## Reglas

- La predicción se escribe y se versiona **antes** de ejecutar. Si el plan
  cambia antes de la primera ejecución, el cambio se declara en el registro;
  después, no se cambia.
- Lo que aparece sin haberse predicho va en «Hallazgos no previstos», separado
  de la comparación con la predicción. Para confirmarlo hace falta otro
  experimento.
- Un registro cerrado no se reescribe: al repetir el experimento se crea otro
  `EXP-NNN`. Un resultado que muestra un fallo también es evidencia. Un dato que
  faltaba se puede añadir con su fecha, sin cambiar la predicción ni los
  resultados.
- Los scripts reutilizables viven en [`scripts/`](../scripts/README.md); aquí se
  conserva lo que produjo cada ejecución.
- Los historiales de más de 1 MB no se guardan en Git: van comprimidos
  (`history.ndjson.gz`) en un Release por experimento, `evidencia-EXP-NNN`, y
  `SHA256SUMS`, junto al registro, guarda la huella de cada uno. Los datos
  locales van en `evidence/local/`, que Git ignora. La norma es del 2026-12-27:
  EXP-001 a 003, 010, 011, 012, 015 y 050 son anteriores y conservan sus
  historiales en Git.
- Las propiedades se citan por su ID (`I-xx`, `AI-xx`) de
  [`docs/requirements.md`](../docs/requirements.md#invariantes-del-problema) y
  [`docs/architecture.md`](../docs/architecture.md#propiedades-de-arquitectura).
