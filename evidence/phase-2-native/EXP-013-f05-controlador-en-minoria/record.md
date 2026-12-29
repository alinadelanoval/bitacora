# EXP-013: F5 en el plano de control, el controlador queda en minoría

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`; `AI-02`, `AI-06`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F5`, W5-RF4
- **Afirmación bajo prueba:** un controlador aislado deja de decidir; la mayoría elige otro con el mismo estado, y el aislado no provoca otra elección al volver.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-23, en la revisión de #122, antes de ejecutar. Dato añadido el 2026-12-29.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Cambia el controlador una sola vez.** El líder de Raft aislado se retira a los 500 ms sin respuesta de una mayoría, y los otros cuatro eligen a uno de ellos en menos de 2 s. El término de Raft sube en uno.
3. **El nodo aislado no provoca otra elección al volver.** Con el pre-voto, mientras está aislado no sube su término; al reparar recibe los latidos del líder nuevo y lo sigue. El término no vuelve a subir tras la reparación.
4. **El efecto en los datos depende del papel del nodo aislado en la partición.** Si no es réplica, la carga no nota nada: ninguna indeterminada y el ritmo dentro de un 20 % del de F0. Si es seguidora, ocurre lo de EXP-010: el controlador nuevo concede a todos una sesión completa, así que la confirmación se detiene entre 6 y 8 s. Si es la líder, ocurre lo de EXP-012. El papel se lee de `faults.ndjson`.
5. **Al volver, el nodo se registra y se descerca.** Su sesión venció en el controlador nuevo: se registra de nuevo y, cuando ha aplicado los metadatos hasta su registro, deja de estar cercado.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** el corte `partition old | rest` del controlador a los 5 s, durante 12 s, y `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-013-f05-controlador-en-minoria/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f05-controlador-en-minoria.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `7be4638`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Las ejecuciones 4 y 5 figuran como `7be4638-dirty` en `config.json`: se lanzaron mientras se editaban documentos en el mismo árbol de trabajo (`docs/informe/` y `evidence/README.md`). No había cambios en el código.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-013`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas. Los tiempos se cuentan desde el paso del fallo.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Ninguna pérdida ni dos historias | I-01 a I-04 e I-08 `verified` en las cinco | Sí |
| 2. Cambia el controlador una vez, en menos de 2 s; el término sube en uno | 0,59, 0,51, 0,48, 0,54 y 0,68 s; término 1 → 2 | Sí |
| 3. El nodo aislado no provoca otra elección al volver | El término sigue en 2 en las cinco | Sí |
| 4. El efecto depende del papel del nodo aislado | Ver la tabla siguiente | Sí |
| 5. Al volver, se registra de nuevo y se descerca | Queda disponible y entra en el ISR 0,1 s después de reparar, **sin registrarse de nuevo** | En parte |

| Ejecución | Papel del controlador aislado | Ventana sin `ok` (s) | Indeterminadas (en el log) | Ritmo antes → después (ok/s) |
|---|---|---|---|---|
| 1 | Líder de la partición (n1) | 10,11 | 8 (1) | 4321 → 3930 |
| 2 | Líder de la partición (n1) | 10,10 | 8 (1) | 3624 → 3679 |
| 3 | Seguidora (n3) | 7,38 | 4 (4) | 3827 → 3630 |
| 4 | No es réplica (n5) | Ninguna | 0 | 3625 → 3678 |
| 5 | Seguidora (n4) | 7,38 | 4 (4) | 3802 → 3498 |

**Diferencia con la predicción.** La quinta suponía que el nodo tendría que registrarse otra vez. No hace falta: estuvo aislado, pero su proceso no se reinició, así que conserva su `broker_epoch`, y el controlador nuevo lo da por disponible con su primer latido.

## Hallazgos no previstos

- **Las indeterminadas de una seguidora aislada sí se confirman.** En las ejecuciones 3 y 5, las cuatro escrituras que vencieron estaban en el log: la líder las había escrito y se confirmaron cuando la seguidora salió del ISR, después de que venciera su plazo. Es el significado de `indeterminate`.

## Conclusión e incertidumbre

- **Conclusión:** perder al controlador en una partición de red no afecta a los datos si no es réplica. Si lo es, el coste es el de perder una seguidora o a la líder. El controlador antiguo se retira por sí solo y no estorba al volver.
- **Límites:** una sola máquina; una partición; el corte es total y silencioso: lo enviado se retiene y nadie recibe un error.
- **Incertidumbre restante:** el papel del nodo aislado depende de qué nodo gana la primera elección, así que hay solo una o dos ejecuciones de cada caso.
- **Acciones:** ninguna sobre el código.
