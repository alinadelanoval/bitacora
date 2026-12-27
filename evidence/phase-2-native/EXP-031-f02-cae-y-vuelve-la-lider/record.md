# EXP-031: cae la líder y vuelve sobre su disco

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05, RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-01`, `AI-02`, `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
