# EXP-056: dos fallos simultáneos, caen el controlador y una seguidora

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-06, RF-07, RF-09, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`–`I-08`; `AI-04`
- **Escenario (ID) y workload:** dos fallos, W6-RF4-GRUPO
- **Commit / versión:** `62f3e3a`
- **Afirmación bajo prueba:** la caída simultánea del controlador y de una seguidora no pierde escrituras confirmadas ni progreso de un grupo, y tanto la escritura como la lectura continúan. Este par solo se ha observado de paso en EXP-050, sin consumidores.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-29; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-29, en la revisión de #181.
- **Cambios tras la aprobación:** 2026-12-29, antes de la primera ejecución. Los huecos se miden con `elapsed_us`, que es monotónico, y no restando horas: el reloj de la máquina puede saltar (EXP-041). Las predicciones no cambian.
- **Requisito previo:** el arreglo del consumidor que conserva metadatos sin líder (BIT-71).
- **Ejecuciones previas a la predicción.** Cuatro válidas; no cuentan como repeticiones.
  - **Sin el arreglo, una:** la escritura se detuvo 7,4 s, pero un consumidor dejó de leer su partición y no volvió: leyó 2162 de 21 549 registros. Había pedido los metadatos en los 21 ms que pasan entre cercar a la líder y nombrar a otra.
  - **Con el arreglo, tres:** entre 6,8 y 7,4 s sin escribir ni leer; las tres particiones se leyeron hasta el final, salvo unos 900 registros por partición en una de ellas.

Con tres particiones y cuatro réplicas, el controlador y la seguidora de la
partición 0 son también líderes o seguidoras de las otras dos: el fallo prueba
varios papeles a la vez. El controlador nuevo concede a todos una sesión
completa, así que cerca a los dos nodos unos 6 s después de empezar.

1. **I-01 a I-04, I-06 a I-08 y AI-04 `verified`.** Ninguna escritura confirmada se pierde ni aparece dos veces.
2. **Otro nodo es controlador en menos de 2 s.**
3. **Cada partición vuelve a confirmar entre 6 y 9 s después de la caída,** por debajo de 10 s.
4. **La lectura se reanuda en las tres particiones en menos de 10 s,** y queda sin leer menos del 5 % de lo confirmado en cada una.
5. **El grupo no se reparte de nuevo:** ningún `release` entre la caída y el final de la carga.
6. **Los dos nodos vuelven y los tres ISR terminan con cuatro réplicas.**

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 45`: cuatro escritores idempotentes y tres consumidores en grupo sobre tres particiones.
- **Disparador y momento del fallo:** `kill` del controlador y de la primera seguidora de la partición 0 a los 5 s; `restart` de los dos a los 20 s.
- **Ejecuciones que se descartan:** si el controlador es la líder de la partición 0, que es EXP-052, o es esa misma seguidora, que es un solo fallo. Se anotan y se repiten.
- **Medida que no da el Checker:** los registros confirmados que el grupo no llegó a leer, y el mayor hueco entre dos lecturas y entre dos escrituras `ok` de cada partición, que salen de `history.ndjson`, con `elapsed_us`. El Checker comprueba que no se lea mal, no que se siga leyendo.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario \
    -out evidence/phase-2-native/EXP-056-dos-fallos-controlador-y-seguidora/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/dos-fallos-controlador-y-seguidora.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones válidas en `runs/1` a `runs/5`, con el commit `62f3e3a`, lanzadas en serie desde una carpeta aparte fijada en él; ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-056`, con su huella en `SHA256SUMS`. Máquina: AMD Ryzen 7 255, 16 hilos y 13 GB para WSL2.

**Reloj.** La hora de la máquina saltó hacia atrás, unos 1,3 s, una o dos veces en casi todas las ejecuciones. Huecos, ritmos y latencias se miden con el reloj monotónico y no cambian. La hora de un cerco sale del log del nodo; cuando el salto cae cerca, caben dos valores y se toma el compatible con el momento en que vuelven las escrituras.

**Ejecuciones descartadas:** dos de siete intentos, el primero y el tercero. En los dos, el controlador era n2, la misma seguidora que había que matar, así que solo había un fallo. Es el criterio escrito antes de ejecutar.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-01 a I-04, I-06 a I-08 y AI-04 `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Otro controlador en menos de 2 s | Entre 0,50 y 1,28 s | Sí |
| 3. Cada partición vuelve a confirmar entre 6 y 9 s | Entre 6,80 y 8,33 s | Sí |
| 4. La lectura se reanuda en menos de 10 s; sin leer, menos del 5 % | Entre 6,80 y 8,33 s; nada sin leer | Sí |
| 5. El grupo no se reparte de nuevo | Ningún `release` ni expulsión | Sí |
| 6. Los dos nodos vuelven y los tres ISR terminan con cuatro réplicas | Así en las cinco | Sí |

| Ejecución | Controlador nuevo (s) | Cerco (s) | Sin `ok` en las particiones 0 / 1 / 2 (s) | Indeterminadas |
|---|---|---|---|---|
| 1 | 0,51 | 6,78 | 6,80 / 7,81 / 7,81 | 9 |
| 2 | 0,50 | 7,29 | 7,30 / 7,36 / 8,33 | 10 |
| 3 | 0,61 | 6,79 | 6,81 / 6,87 / 6,82 | 4 |
| 4 | 0,85 | 7,28 | 7,29 / 7,41 / 7,35 | 3 |
| 5 | 1,28 | 7,79 | 7,81 / 7,88 / 7,83 | 11 |

## Hallazgos no previstos

- **Entre 3 y 11 escrituras indeterminadas por ejecución.** La predicción no decía cuántas. Los productores hicieron entre 13 y 20 reintentos: contra un nodo muerto la conexión falla en el acto, y el presupuesto de diez reintentos se agota antes del cerco, como en EXP-031. Ninguna aparece dos veces.

## Conclusión e incertidumbre

- **Conclusión:** la caída simultánea del controlador y de una seguidora no pierde escrituras confirmadas ni progreso del grupo. La escritura y la lectura vuelven en menos de 8,4 s, y los consumidores conservan sus particiones.
- **Límites:** una sola máquina.
- **Incertidumbre restante:** ninguna sobre lo predicho.
- **Acciones:** ninguna. El arreglo del consumidor (#182) era un requisito previo, y ningún consumidor dejó de leer.
