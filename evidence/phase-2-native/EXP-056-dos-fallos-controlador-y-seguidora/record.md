# EXP-056: dos fallos simultáneos, caen el controlador y una seguidora

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-06, RF-07, RF-09, RNF-01
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`–`I-08`; `AI-04`
- **Escenario (ID) y workload:** dos fallos, W6-RF4-GRUPO
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

## Resultado

## Hallazgos no previstos

## Conclusión e incertidumbre
