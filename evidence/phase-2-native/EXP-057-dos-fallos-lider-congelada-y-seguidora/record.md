# EXP-057: dos fallos simultáneos de distinto tipo, la líder congelada y una seguidora caída

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-06, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`–`I-08`; `AI-04`
- **Escenario (ID) y workload:** dos fallos, `F3` y `F1`, W6-RF4-GRUPO
- **Commit / versión:** `62f3e3a`
- **Afirmación bajo prueba:** la tolerancia a dos fallos no depende de que los dos nodos fallen de la misma forma: con la líder congelada y una seguidora muerta no se pierde nada confirmado, y el servicio continúa sin que ninguna vuelva.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-29; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-29, en la revisión de #181.
- **Cambios tras la aprobación:** 2026-12-29, antes de la primera ejecución. Los huecos se miden con `elapsed_us`, que es monotónico, y no restando horas: el reloj de la máquina puede saltar (EXP-041). Las predicciones no cambian.
- **Requisitos previos:** #171 y el arreglo del consumidor que conserva metadatos sin líder (BIT-71).
- **Ejecuciones previas a la predicción,** todas con #171; no cuentan como repeticiones.
  - **Sin el arreglo, dos:** en una, un consumidor dejó de leer su partición para el resto de la carga; en la otra, la escritura se detuvo 14,4 s.
  - **Con el arreglo, tres:** 14,6, 10,6 y 10,3 s sin escrituras `ok` en la partición peor; hueco de lectura de 12,8 a 14,6 s; todo lo confirmado se leyó.

La partición 0 pierde a la vez a su líder y una seguidora, y las dos que quedan
son justo el mínimo de `min.insync.replicas`. El controlador las cerca a los
6 s. El resto de la espera es del cliente, que prueba nodos que rechazan la
conexión y uno que la acepta y no contesta.

1. **I-01 a I-04, I-06 a I-08 y AI-04 `verified`.**
2. **El controlador cerca a los dos nodos entre 5 y 9 s después del fallo,** y las particiones que lideraban pasan a la época 2.
3. **La peor partición tarda entre 9 y 16 s en volver a confirmar.** En la mayoría de las repeticiones supera los 10 s que RNF-02 fija para la caída de un solo nodo.
4. **En todo caso, el servicio vuelve antes de que despierte la líder,** a los 20 s: no depende de ella.
5. **La lectura se reanuda en las tres particiones en menos de 16 s,** y queda sin leer menos del 5 % de lo confirmado en cada una.
6. **Al volver los dos nodos, los tres ISR terminan con cuatro réplicas.**

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 45`: cuatro escritores idempotentes y tres consumidores en grupo sobre tres particiones.
- **Disparador y momento del fallo:** a los 5 s, `SIGSTOP` a la líder de la partición 0 y `kill` de su primera seguidora; a los 25 s, `SIGCONT` y `restart`.
- **Medida que no da el Checker:** los registros confirmados que el grupo no llegó a leer, y el mayor hueco entre dos lecturas y entre dos escrituras `ok` de cada partición, que salen de `history.ndjson`, con `elapsed_us`. El Checker comprueba que no se lea mal, no que se siga leyendo.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario \
    -out evidence/phase-2-native/EXP-057-dos-fallos-lider-congelada-y-seguidora/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/dos-fallos-lider-congelada-y-seguidora.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `62f3e3a`, lanzadas en serie desde una carpeta aparte fijada en él; ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-057`, con su huella en `SHA256SUMS`. Máquina: AMD Ryzen 7 255, 16 hilos y 13 GB para WSL2.

**Reloj.** La hora de la máquina saltó hacia atrás, unos 1,3 s, una o dos veces en casi todas las ejecuciones. Huecos, ritmos y latencias se miden con el reloj monotónico y no cambian. La hora de un cerco sale del log del nodo; cuando el salto cae cerca, caben dos valores y se toma el compatible con el momento en que vuelven las escrituras.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-01 a I-04, I-06 a I-08 y AI-04 `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Los dos nodos, cercados entre 5 y 9 s; sus particiones pasan a la época 2 | Cercados entre 5,38 y 7,28 s. En la ejecución 3, la partición 0 llega a la **época 3** | En parte |
| 3. La peor partición tarda entre 9 y 16 s; en la mayoría, más de 10 | Entre 10,22 y 14,82 s; más de 10 en las cinco | Sí |
| 4. El servicio vuelve antes de que despierte la líder, a los 20 s | Sí, como tarde a los 14,82 s | Sí |
| 5. La lectura se reanuda en menos de 16 s; sin leer, menos del 5 % | Como tarde a los 14,82 s; nada sin leer | Sí |
| 6. Los tres ISR terminan con cuatro réplicas | Así en las cinco | Sí |

| Ejecución | Cerco (s) | Sin `ok` en las particiones 0 / 1 / 2 (s) | Sin leer la peor partición (s) | Indeterminadas |
|---|---|---|---|---|
| 1 | 5,39 | 10,28 / 6,41 / 5,43 | 12,81 | 0 |
| 2 | 7,28 | 14,82 / 14,82 / 7,51 | 14,82 | 1 |
| 3 | 5,38 y 5,88 | 10,22 / 6,90 / 5,44 | 12,81 | 0 |
| 4 | 6,28 | 10,25 / 7,31 / 6,33 | 12,81 | 0 |
| 5 | 6,28 | 10,28 / 6,79 / 6,30 | 12,81 | 0 |

En la ejecución 2, el nodo congelado era también el controlador: Raft eligió otro a los 0,50 s, y el cerco esperó una sesión entera desde entonces. En ella, el mayor hueco de la partición 2 empieza después del cerco, a los 7,3 s.

## Hallazgos no previstos

- **El controlador puede nombrar líder a un nodo que ya ha caído.** En la ejecución 3 cercó a la líder a los 5,38 s y nombró a n2, que estaba muerta pero aún no había agotado su plazo. En la revisión siguiente, 0,5 s después, cercó también a n2 y nombró a n3 con la época 3. No se pierde nada: cuesta una época y medio segundo.

## Conclusión e incertidumbre

- **Conclusión:** la tolerancia a dos fallos no exige que los dos nodos fallen igual. Con la líder congelada y una seguidora muerta no se pierde nada confirmado, y el servicio vuelve sin ninguna de las dos. Tarda más que con dos caídas limpias: de 10,2 a 14,8 s.
- **Límites:** una sola máquina. Los 10 s de RNF-02 se refieren a la caída de un nodo, no a este caso, que los supera siempre.
- **Incertidumbre restante:** una sola ejecución con el controlador congelado.
- **Acciones:** ninguna antes de la entrega.
