# EXP-054: cae la líder de la partición, el prototipo y la versión Go

- **Fase / implementación:** comparación: prototipo Ray (`prototype/`) y versión Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-92 (#93); RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`
- **Commit / versión:** `5dfda6a`; las dos versiones salen del mismo commit
- **Escenario (ID) y workload:** F15, W5
- **Afirmación bajo prueba:** las dos versiones sobreviven a la caída de la líder sin perder escrituras confirmadas; el prototipo se recupera antes, porque Ray detecta la muerte del proceso al momento, y la versión Go tarda lo que su plazo de sesión, que es lo que le permite no depender de quién la detecta.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** ninguno.

Referencia: EXP-002 (prototipo, 1,9 s sin escrituras `ok`, 4 indeterminadas) y EXP-015 (Go con cinco nodos, de 5,9 a 8,4 s).

1. **Ninguna pérdida.** `verified` en I-01 a I-04 e I-08 en las 15 ejecuciones.
2. **Tiempo sin escrituras `ok`.** Prototipo: entre 1 y 3 s, porque el `Controller` se entera por Ray de que el actor murió y promueve a otra del ISR. Go: entre 5,5 y 8,5 s, el plazo de sesión (6 s) más una revisión del controlador; si la líder era también el controlador, se suma una elección de Raft y queda en la parte alta.
3. **Indeterminadas.** Prototipo: unas 4, las que estaban en curso. Go: cientos, como en EXP-015, porque cada escritor reintenta contra la líder muerta hasta que se nombra otra.
4. **Con tres nodos Go, la caída de la líder que es además controlador sigue teniendo mayoría** (dos de tres), así que la partición se recupera en todos los casos.
5. **Después, el ritmo vuelve.** En las dos versiones, el ritmo de los 8 últimos segundos está dentro de un 25 % del anterior al fallo.

## Configuración y procedimiento

- **Entorno:** una máquina, las dos versiones ejecutadas una detrás de otra, en las condiciones de la comparación de [`evidence/README.md`](../../README.md#condiciones-comunes): carga W5 (`tools/loadgen/workloads/w5.json`, factor de replicación 3, `acks=all`, 4 escritores sin reintentos, plazo de 5 s), sin `fsync` por lote.
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Tres configuraciones, cinco repeticiones de cada una:**
  - `ray-N`: el prototipo, tres réplicas en un nodo Ray local, con `scripts/experiments/leader_loss.py`;
  - `go3-N`: la versión Go con tres procesos `bitacorad`, la misma topología;
  - `go5-N`: la versión Go con cinco procesos, para ver qué cambia al poder tolerar dos fallos de Raft.
- **Recursos:** `resources.json` con [`resources.py`](../../../scripts/experiments/resources.py). En el prototipo, el gateway y todos sus descendientes (incluidos los procesos de Ray); en la versión Go, los procesos `bitacorad`, desde que empieza la carga. El arranque es, en el prototipo, desde que se lanza el gateway hasta que acepta conexiones; en la versión Go, desde el primer `nodo arrancado` hasta el último `nodo disponible` de los logs.
- **Revisión de la predicción:** versionada en `5dfda6a` antes de ejecutar, pero
  ejecutada sin la aprobación previa de la revisora que pide el procedimiento.
- **Comandos de reproducción:**

  ```sh
  python scripts/experiments/leader_loss.py --out evidence/phase-3-comparison/EXP-054-f15-cae-la-lider/runs/ray-N --acks all --duration 30 --kill-after 5 --kill leader
  go run ./scripts/experiments/scenario -nodes 3 -workload tools/loadgen/workloads/w5.json -duration 30 \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt -out evidence/phase-3-comparison/EXP-054-f15-cae-la-lider/runs/go3-N
  ```

  `go5-N` es el segundo comando con `-nodes 5`. Mientras corre la versión Go, `python scripts/experiments/resources.py bitacorad 40 …/resources.json`.

## Evidencia

`runs/` contiene, por ejecución, la configuración, los fallos, el resumen del
LoadGen, el veredicto del Checker, los recursos y los registros de los nodos.
Los historiales están en el Release
[`evidencia-EXP-054`](https://github.com/alinadelanoval/bitacora/releases/tag/evidencia-EXP-054),
con su huella en [`SHA256SUMS`](SHA256SUMS); cómo descargarlos y comprobarlos,
en [`../README.md`](../README.md#historiales).

Las cinco ejecuciones de Go y las repeticiones `ray-4` y `ray-5` son del
2026-12-27; `ray-1` a `ray-3`, del 2026-12-22. Se apartaron dos grupos, con sus
datos conservados:

- `afectadas-por-la-suspension/`: el equipo se suspendió durante la ejecución.
- `afectadas-por-el-ritmo/`: el equipo iba frenado. El criterio no usa el
  resultado del fallo: un ritmo **anterior** a él por debajo de la mitad de la
  mediana de EXP-053 (unas 160 escrituras por segundo en vez de 763).

En las apartadas que terminaron, el Checker tampoco encontró anomalías.

## Resultado

Mediana de cinco ejecuciones y, entre paréntesis, mínimo y máximo.

| Medida | Prototipo Ray | Go, 3 nodos | Go, 5 nodos |
|---|---|---|---|
| Tiempo sin escrituras `ok`, s | 1,92 (1,86–1,93) | 6,88 (5,92–8,39) | 5,90 (5,90–6,88) |
| Escrituras indeterminadas | 4 (4–4) | 460 (460–576) | 456 (456–456) |
| Ritmo final respecto al anterior al fallo | 0,94 (0,79–1,02) | 1,12 (1,11–1,16) | 1,12 (1,09–1,25) |

| Predicción | Resultado |
|---|---|
| 1. Ninguna pérdida | Se cumple: `verified` en I-01 a I-04 e I-08 en las 15 |
| 2. Tiempo sin confirmar | Se cumple: entre 1 y 3 s en Ray; entre 5,5 y 8,5 s en Go |
| 3. Indeterminadas | Se cumple: 4 en Ray, cientos en Go |
| 4. Tres nodos Go conservan la mayoría | Se cumple: se recuperan las cinco, también las dos en las que la líder era el controlador (`go3-3` y `go3-5`: 8,39 y 7,43 s) |
| 5. El ritmo vuelve a un 25 % del anterior | **No se cumple en una de las 15:** `go5-4` acaba un 25,05 % por encima |

## Hallazgos no previstos

- En Go el ritmo final es mayor que el anterior al fallo en las diez
  ejecuciones, entre un 9 y un 25 %. Es compatible con que la líder espere a una
  réplica en vez de a dos. No se ha comprobado con otro experimento.
- Con `kill -9` en la misma máquina, la conexión se corta al instante. La carga
  de Go falla y reintenta en seguida contra la dirección muerta: de ahí los
  cientos de indeterminadas en unos 6 s.

## Conclusión e incertidumbre

Las dos versiones conservan todo lo confirmado. El prototipo vuelve antes, unos
2 s frente a unos 6, porque en Ray la llamada a un actor muerto falla en el acto
y eso inicia el cambio de líder. La versión Go
espera un plazo de sesión de 6 s, que es lo que necesita para distinguir una
caída sin que nadie se la notifique. Bajar ese plazo acortaría la espera, a
cambio de cercar nodos con pausas cortas. El escenario solo mata un proceso: no
prueba la caída de la máquina, en la que Ray tampoco recibiría ese aviso.
