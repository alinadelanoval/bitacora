# EXP-035: el cliente se queda con la antigua líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05, RF-09; ADR-017
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-02`, `AI-04`
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
- **Escenario (ID) y workload:** `F10` y `F11`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** un cliente que queda aislado junto con la antigua líder solo recibe de ella metadatos obsoletos (F10). Aun así, no puede confirmar nada que contradiga a la mayoría. Lo que lee de ella (F11) es siempre lo que ya estaba confirmado: nunca un registro que después se descarte. Al reparar la red, el cliente encuentra a la líder nueva, y el grupo retoma desde lo confirmado.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Este escenario se ejecutó una vez sobre `75203f0`, como prueba de humo (#156). No cuenta como repetición. Hubo 38 867 escrituras `ok`, ninguna indeterminada y una latencia máxima de 12,0 s. Los tres miembros del grupo volvieron a tomar sus particiones a los 17,3 s, con 507 relecturas. Las ocho propiedades salieron `verified`.

Los plazos son los de EXP-031. El escenario deja en un lado a la líder de la
partición 0 y a la carga, y en el otro a los otros cuatro nodos, durante 12 s.
La antigua líder no puede confirmar, porque su ISR tiene réplicas del otro lado,
ni reducir su ISR, porque no llega al controlador. Si ella misma era el
controlador, pierde la mayoría de Raft y tampoco puede escribir metadatos. El
otro lado tiene mayoría y elige otra líder con la época 2.

1. **Las ocho propiedades `verified`.**
2. **Ninguna escritura se confirma durante el corte.** Hay entre 12 y 16 s sin escrituras `ok`, desde el corte hasta poco después de reparar.
3. **Metadatos obsoletos (F10).** Durante el corte, la carga solo obtiene respuesta de la antigua líder, que se sigue anunciando como líder con la época 1. Nada escrito con la época 1 después de la elección de la época 2 llega a confirmarse (I-04).
4. **Lecturas de la antigua líder (F11).** El lector `probe` sigue leyendo de ella. Su high watermark no avanza durante el corte: las muestras `watermark` tienen época 1 y un valor constante. Nunca entrega un registro sin confirmar, así que ninguna relectura posterior encuentra otro registro en el mismo offset (I-01).
5. **Al reparar, la antigua líder trunca y vuelve como seguidora.** Trunca entre 1 y 10 registros en cada partición que lideraba (`log_truncated`) y entra en el ISR en menos de 3 s. Entre 0 y 4 escrituras `indeterminate`, por agotar los 15 s de entrega; los reintentos (`producer_attempts` − `producer_batches`) están entre 3 y 15.
6. **El grupo pierde a sus miembros y retoma desde lo confirmado.** Los tres miembros pasan 12 s sin llegar al coordinador, más que la sesión de 10 s, y son expulsados, quede el coordinador en el lado que quede. Al reparar, vuelven a unirse y cada partición se retoma desde su último offset confirmado (I-06). Hay entre 0 y 1500 relecturas, de lo leído desde la última confirmación.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** a los 5 s, `partition old,load | rest`, en silencio; a los 17 s, `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-035-f10-f11-cliente-con-la-antigua-lider/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f10-cliente-con-la-antigua-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las relecturas del grupo, como en EXP-030; las muestras `watermark` de la antigua líder durante el corte, del historial.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `51b843e`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-035`, con su huella en `SHA256SUMS`.

La ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas, de cualquier partición. Los tiempos se cuentan desde el corte. Los reintentos son `producer_attempts` − `producer_batches`.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Ninguna escritura se confirma durante el corte: entre 12 y 16 s sin `ok` | Entre 12,00 y 12,01 s sin `ok` en el conjunto; la partición 0, entre 12,24 y 12,41 s | Sí |
| 3. Metadatos obsoletos: nada escrito con la época 1 tras elegirse la 2 llega a confirmarse | La partición 0 pasa a la época 2 entre 5,80 y 6,30 s; I-04 `verified`: ninguna escritura confirmada en dos historias | Sí |
| 4. El `probe` lee de la antigua líder; su high watermark no avanza; I-01 | Una sola muestra por ejecución durante el corte, con la época 1 y el high watermark en el que n1 trunca después; I-01 `verified` | Sí, con una muestra |
| 5. Al reparar, la antigua líder trunca entre 1 y 10 registros y entra en el ISR en menos de 3 s; entre 0 y 4 `indeterminate`; reintentos entre 3 y 15 | Trunca 1 registro de la partición 0, la única que lideraba. Entra en el ISR de sus dos particiones entre 0,02 y 0,83 s después de reparar; ninguna indeterminada; 7 reintentos | Sí |
| 6. El grupo pierde a sus miembros y retoma desde lo confirmado, con entre 0 y 1500 relecturas | Los tres expulsados entre 8,39 y 8,79 s; I-06 `verified`, de 6 a 8 reanudaciones desde lo confirmado; entre 357 y 592 relecturas; ninguna escritura sin leer | Sí |

| Ejecución | Cerco y época 2 (s) | Sin `ok` (s) | Expulsión (s) | Relecturas | Reintentos | `DUPLICATE_SEQUENCE` |
|---|---|---|---|---|---|---|
| 1 | 5,89 | 12,00 | 8,39 | 357 | 7 | 0 |
| 2 | 5,80 | 12,01 | 8,79 | 504 | 7 | 0 |
| 3 | 5,80 | 12,00 | 8,79 | 495 | 7 | 1 |
| 4 | 5,80 | 12,00 | 8,79 | 592 | 7 | 2 |
| 5 | 6,30 | 12,00 | 8,79 | 471 | 7 | 1 |

En las cinco quedaron n1, líder de la partición 0, y la carga a un lado, y los otros cuatro nodos, con el controlador, al otro. La expulsión llega antes de 10 s porque cuenta desde el último latido, que fue entre 1,2 y 1,6 s antes del corte.

## Hallazgos no previstos

- **El `probe` se queda parado durante el corte.** Recorre las tres particiones por turno, y las líderes de la 1 y la 2 están al otro lado. La primera petición a una de ellas no vuelve hasta reparar, así que la predicción 4 se apoya en una sola muestra por ejecución. Coincide con lo previsto, pero no muestra que la antigua líder no avance durante 12 s; solo que su high watermark era el que conserva al truncar.

## Conclusión e incertidumbre

- **Conclusión:** un cliente que solo ve a la antigua líder no consigue confirmar nada con ella. Lo que esta escribe con la época 1 se descarta al volver, sin perder escrituras confirmadas ni duplicarlas. El grupo, sin acceso al coordinador, es expulsado y retoma desde lo confirmado, con unas 500 relecturas.
- **Límites:** una sola máquina; el corte es total y silencioso.
- **Incertidumbre restante:** la predicción 4 tiene una sola muestra por ejecución. Haría falta un lector que solo pida a la antigua líder para observar su high watermark durante todo el corte.
- **Acciones:** ninguna sobre el código.
