# EXP-031: cae la líder y vuelve sobre su disco

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-02`, `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F2`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** si la líder de una partición muere y vuelve 10 s después sobre su mismo disco, otra réplica del ISR lidera sin perder nada confirmado. La que vuelve descarta lo que no llegó a confirmarse, entra como seguidora y no recupera el liderazgo. El productor idempotente no duplica lo que reintenta.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Este escenario se ejecutó una vez con W5-RF4 sobre `75203f0`, al validar `main`: 62 264 `ok`, 480 indeterminadas y un truncamiento. Con W6-RF4-GRUPO no se ha ejecutado. La caída de la líder sin vuelta sí se ejecutó una vez con W6-RF4-GRUPO (#152): 3 indeterminadas por «presupuesto de reintentos agotado».

Los plazos salen de la configuración. Cada nodo late cada segundo y el
controlador cerca a un nodo tras 6 s sin latido: entre 5 y 6,5 s desde el
fallo. Si cae el controlador, Raft elige otro en menos de 1 s, y el nuevo da a
cada nodo una sesión completa antes de cercarlo. Cada `Produce` de la carga
tiene un plazo de 5 s. El productor idempotente reintenta con la misma
secuencia hasta 15 s desde que abre el lote, con esperas de 50 ms a 1 s entre
intentos y un presupuesto de 10 reintentos que repone un testigo por lote
nuevo. Los miembros del grupo laten cada 3 s, el coordinador, que vive en el
nodo controlador, los expulsa tras 10 s sin latido, y confirman lo leído cada
500 ms. Un nodo que vuelve reconecta con los demás en 1 s como mucho
(ADR-022).

Con tres particiones de cuatro réplicas en cinco nodos, cada nodo es réplica de
dos o tres particiones y lidera como mucho una. El nodo que el escenario elige
por su papel en la partición 0 suele tener otro papel en las demás.

Al caer la líder, la carga recibe enseguida «conexión rechazada» y reintenta
cada 0,5–1 s. Diez reintentos de un solo lote duran unos 5,6 s, casi lo mismo
que el cerco, así que el presupuesto puede agotarse justo antes de que haya
líder nueva. El lote que lo agota termina `indeterminate` aunque el productor
sea idempotente.

1. **Las ocho propiedades `verified`.**
2. **Líder nueva en la partición 0 entre 5 y 7,5 s después de la caída**, con la época 2 y un ISR de tres réplicas.
3. **Entre 5 y 8 s sin escrituras `ok` en todas las particiones.** Los cuatro escritores acaban esperando a la partición 0, o a una partición en la que el nodo caído era seguidora: su líder no confirma hasta que el cerco lo saca del ISR.
4. **Entre 0 y 8 escrituras `indeterminate`**, todas por «presupuesto de reintentos agotado». Ninguna aparece dos veces en el log y ninguna `fail` aparece en él. Los reintentos (`producer_attempts` − `producer_batches`) están entre 5 y 25.
5. **La que vuelve entra como seguidora.** Arranca a los 15 s y queda disponible en menos de 2 s. Trunca como mucho una vez por partición (`log_truncated`), entra en el ISR de todas sus particiones en menos de 3 s tras volver y no recupera el liderazgo de la partición 0.
6. **El grupo no se reparte por la caída.** Los consumidores siguen vivos: ningún `member_expelled`, I-06 e I-07 `verified`. Si el nodo caído era también el controlador, puede haber como mucho un reparto nuevo, sin expulsiones.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** `kill` de la líder de la partición 0 a los 5 s; `restart` sobre su carpeta a los 15 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-031-f02-cae-y-vuelve-la-lider/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f02-cae-y-vuelve-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** la ventana sin `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas; los tiempos de líder nueva, truncamiento y vuelta al ISR salen de los eventos de `nodes/` (`leader_changed`, `log_truncated`, `isr_changed`).

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-031`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas, de cualquier partición. Los tiempos se cuentan desde la caída. Los reintentos son `producer_attempts` − `producer_batches`.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Líder nueva entre 5 y 7,5 s, con la época 2 y un ISR de tres | Entre 5,80 y 6,30 s; época 2; ISR de tres réplicas | Sí |
| 3. Entre 5 y 8 s sin escrituras `ok` | Entre 5,05 y 5,85 s | Sí |
| 4. Entre 0 y 8 `indeterminate`, por presupuesto; ninguna dos veces; reintentos entre 5 y 25 | Entre 1 y 4, todas por «presupuesto de reintentos agotado»; 3 de las 11 llegan al log, una vez cada una; ninguna `fail`; entre 11 y 16 reintentos | Sí |
| 5. Vuelve como seguidora, disponible en menos de 2 s y en el ISR en menos de 3 s | Disponible 1,0 s después de arrancar y en el ISR de sus dos particiones entre 1,1 y 1,8 s después; no recupera el liderazgo; trunca 1 registro en una sola ejecución | Sí |
| 6. El grupo no se reparte por la caída | Ningún cambio de asignación ni expulsión hasta el final | Sí |

| Ejecución | Ventana sin `ok` (s) | Partición 0 sin `ok` (s) | Líder nueva (s) | Indeterminadas (en el log) | Reintentos | Truncado al volver |
|---|---|---|---|---|---|---|
| 1 | 5,05 | 6,88 | 6,30 | 1 (1) | 12 | — |
| 2 | 5,52 | 5,83 | 5,80 | 2 (0) | 13 | — |
| 3 | 5,33 | 7,30 | 6,30 | 3 (0) | 14 | 1 registro |
| 4 | 5,33 | 5,93 | 5,80 | 4 (1) | 16 | — |
| 5 | 5,85 | 6,81 | 5,80 | 1 (1) | 11 | — |

En las cinco ejecuciones cayó n1, líder de la partición 0 y seguidora de la 2, y el controlador estaba en otro nodo. La partición 2 dejó de confirmar hasta que el cerco sacó a n1 de su ISR, en el mismo instante en que la 0 cambiaba de líder.

## Hallazgos no previstos

- **Algunas indeterminadas no llegan a reintentarse.** En las ejecuciones 3 y 4, tres lotes se dieron por indeterminados entre 0,06 y 0,32 s después de abrirse. El presupuesto es del productor, que comparten los cuatro escritores, y otro lote ya lo había gastado contra el nodo caído.
- **La primera petición para devolverla al ISR se rechaza.** Entre 0,1 y 0,8 s después de arrancar, las líderes piden añadir a n1, pero el controlador aún no la ha descercado y rechaza el cambio (`isr_change_rejected`). Lo repiten 1 s después y entra. Esa espera de 1 s es la mayor parte de lo que tarda en volver al ISR.

## Conclusión e incertidumbre

- **Conclusión:** la caída y la vuelta de una líder cuestan entre 5 y 6 s sin escrituras confirmadas, como mucho 4 resultados indeterminados y ninguna pérdida. El grupo no se entera. El nodo que vuelve se reincorpora en menos de 2 s, sin disputar el liderazgo.
- **Límites:** una sola máquina; el nodo caído nunca fue el controlador en estas cinco ejecuciones.
- **Incertidumbre restante:** con el controlador como nodo caído, el cerco tarda cerca de 1 s más (EXP-016, EXP-052). Aquí no se midió.
- **Acciones:** ninguna sobre el código.
