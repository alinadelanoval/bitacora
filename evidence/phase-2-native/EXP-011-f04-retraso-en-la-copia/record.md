# EXP-011: F4, retraso en la copia entre réplicas

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`; `AI-03`, `AI-04`
- **Commit / versión:** `0e6a2d1` (rama de las predicciones); requisitos previos abajo
- **Escenario (ID) y workload:** `F4`, W5-RF4
- **Afirmación bajo prueba:** un retraso de 200 ms en las respuestas que una seguidora recibe de la líder sube la latencia de las confirmaciones, pero no produce errores, ni saca a la seguidora del ISR, ni rompe ninguna propiedad.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno: se puede ejecutar con el código actual. Si ya existe la salida del ISR por retraso, su plazo debe ser mayor que 200 ms.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **La latencia sube y el ritmo baja.** Cada escritura espera a que la seguidora retrasada pida desde un offset posterior, y cada respuesta llega 200 ms tarde. La mediana de latencia de las escrituras `ok` durante el retraso queda entre 200 y 450 ms, frente a menos de 10 ms en F0, y el ritmo baja a 25 escrituras por segundo o menos: cada petición de la seguidora recoge lo que escribieron los 4 escritores mientras esperaba.
3. **Ningún error ni indeterminada.** 200 ms es mucho menor que el plazo de 5 s de cada escritura y que el plazo de sesión: ninguna escritura vence y el ISR no cambia.
4. **Al reparar, la latencia vuelve a la de F0 en menos de 1 s.** Basta con que la seguidora reciba la respuesta pendiente.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `delay follower->old 200ms` a los 5 s, durante 10 s, y `heal`.
- **Revisión de la predicción:** versionada en `5e5f1be` antes de ejecutar
  (la versión ejecutada, `0e6a2d1`, la contiene). La revisora la aprobó el
  2026-12-23 (#122), después de las ejecuciones; el procedimiento pide
  aprobarla antes.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-011-f04-retraso-en-la-copia/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/f04-retraso-en-la-copia.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `0e6a2d1`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `history.ndjson.gz`: cada escritura (invocación, resultado, latencia, offset) y cada lectura;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo, donde están el cerco (`nodo cercado por falta de heartbeats`), los cambios de ISR (`ISR reducido`), de líder (`líder cambiado`) y de controlador (`controlador activo`).

Las medidas de las tablas salen de esos archivos: la ventana sin escrituras `ok` es el mayor hueco entre dos escrituras confirmadas consecutivas; los tiempos se cuentan desde el paso del fallo en `faults.ndjson`; el ritmo «antes» es el de las escrituras `ok` desde el segundo 1 hasta el fallo, y el ritmo «después», el de los 8 últimos segundos.

Dos intentos de la ejecución 2 no llegaron a empezar la carga y se conservan en `arranques-fallidos/1/`, con su `scenario.log`; se repitió la ejecución en `runs/2` (ver «Hallazgos no previstos»).

## Resultado

- **Resultado observado:**

  | Predicción | Predicho | Observado (5 ejecuciones) | ¿Se cumple? |
  |---|---|---|---|
  | 1. Ninguna pérdida | I-01 a I-04 `verified` | `verified` en las cinco, también I-08 | Sí |
  | 2. Mediana de latencia durante el retraso | entre 200 y 450 ms | 802,3 a 802,9 ms; mínimo 800,6 ms (una escritura, 401 ms) | **No** |
  | 2. Ritmo durante el retraso | 25 escrituras/s o menos | 4,9 a 5,1 escrituras/s | Sí |
  | 3. Ningún error ni indeterminada | 0 y 0 | 0 y 0; el ISR no cambia | Sí |
  | 4. Recuperación al reparar | menos de 1 s | primera escritura por debajo de 10 ms entre 0,03 y 0,04 s después | Sí |

- **Por ejecución:**

  | Ejecución | Mediana durante el retraso (ms) | Ritmo durante el retraso (ok/s) | Vuelta a < 10 ms (s) | Errores |
  |---|---|---|---|---|
  | 1 | 802,5 | 5,0 | 0,03 | 0 |
  | 2 | 802,9 | 5,1 | 0,04 | 0 |
  | 3 | 802,4 | 4,9 | 0,03 | 0 |
  | 4 | 802,9 | 5,0 | 0,04 | 0 |
  | 5 | 802,3 | 5,0 | 0,03 | 0 |

- **Propiedades:** `I-01`, `I-02`, `I-03`, `I-04` e `I-08` `verified` en las cinco ejecuciones.
- **Diferencias con la predicción:** la latencia es el doble del máximo predicho. La predicción contaba un retraso de 200 ms por petición de la seguidora; el intermediario de red de las pruebas retrasa **los dos sentidos**, la petición y la respuesta ([`tests/cluster/network.go`](../../../tests/cluster/network.go), `pump`), y cada confirmación necesitó dos idas y vueltas: 4 × 200 ms = 800 ms. El ritmo sí queda por debajo de la cota: los 4 escritores se confirman juntos cada 0,8 s, unas 5 escrituras por segundo.

## Hallazgos no previstos

- **El lanzador puede no arrancar el clúster.** En un intento, un nodo no pudo escuchar en su puerto (`bind: address already in use`) y el lanzador abandonó a los 30 s, antes de la carga. Reserva los puertos y los cierra antes de lanzar los nodos ([`tests/cluster/cluster.go`](../../../tests/cluster/cluster.go), `freeAddrs`), así que otro proceso puede ocuparlos entre medias; el propio comentario lo admite. La causa probable es una conexión saliente de los nodos ya arrancados, que toma un puerto efímero del mismo rango, pero no se ha comprobado. No afecta a ninguna ejecución válida: falla antes de medir. Pasó una vez en este experimento y una en EXP-011, ejecutados seguidos.
- **Cada confirmación espera dos idas y vueltas, no una.** Con el retraso en los dos sentidos, una ida y vuelta cuesta 400 ms; las escrituras tardan 800 ms (salvo una de 401 ms entre las cinco ejecuciones). La hipótesis es que la escritura llega a la líder cuando la petición de la seguidora ya está de vuelta, de modo que hace falta una petición para recibirla y otra, con el offset nuevo, para que la líder sepa que la tiene (la confirmación implícita de ADR-012). No está comprobada: haría falta registrar en la líder la hora de cada `ReplicaFetch`.

## Conclusión e incertidumbre

- **Conclusión:** un retraso de red en una sola seguidora del ISR no provoca pérdidas, errores ni cambios de ISR, pero frena todas las escrituras con `acks=all` a la velocidad de esa seguidora: de unas 3 700 a 5 confirmaciones por segundo. Al reparar la red, la latencia vuelve en menos de 0,1 s.
- **Límites:** una sola máquina; el retraso es fijo y se aplica en los dos sentidos; solo una seguidora retrasada; 200 ms queda muy por debajo del plazo de sesión, así que la seguidora nunca sale del ISR.
- **Incertidumbre restante:** por qué cada confirmación necesita dos idas y vueltas.
- **Una seguidora lenta frena la partición sin límite de tiempo.** Una réplica solo sale del ISR cuando se la cerca, es decir, cuando deja de enviar latidos. Una seguidora lenta pero viva sigue enviándolos, así que se queda en el ISR y todas las escrituras con `acks=all` van a su paso mientras dure el retraso: aquí, 10 s seguidos a 800 ms. Kafka la saca del ISR si no se pone al día en `replica.lag.time.max.ms` (30 s por defecto en 4.1.0). No afecta a la durabilidad; sí a la disponibilidad ante una réplica degradada. Un experimento con un retraso más largo que esa tolerancia lo mediría.
- **Acciones:** `scripts/experiments/README.md` decía que `delay` retrasa solo las respuestas; se corrige en el mismo cambio que este resultado.
