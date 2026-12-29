# EXP-020: F3 y F10, la líder se congela y despierta

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-06, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`–`I-08`; `AI-04`
- **Escenario (ID) y workload:** `F3` y `F10`, W6-RF4-GRUPO
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Afirmación bajo prueba:** los clientes no dependen de que una líder congelada despierte, y al despertar no confirma nada con su época antigua. EXP-032 pausó una seguidora; aquí se pausa la líder.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-29; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-29, en la revisión de #181.
- **Cambios tras la aprobación:** 2026-12-29, antes de la primera ejecución. Los huecos se miden con `elapsed_us`, que es monotónico, y no restando horas: el reloj de la máquina puede saltar (EXP-041). Las predicciones no cambian.
- **Requisitos previos:** #171 y el arreglo del consumidor que conserva metadatos sin líder (BIT-71). Sin el primero, la escritura no vuelve hasta que la líder despierta: 20,0 s en tres ensayos.
- **Ejecuciones previas a la predicción.** Tres con #171: 7,6 s sin escrituras `ok` en las tres particiones, y un hueco de lectura de 12,8 s en la partición 0. No cuentan como repeticiones.

Un proceso muerto rechaza la conexión; uno congelado la acepta y no contesta.
El cliente gasta en él parte de su plazo antes de preguntar a otro nodo. Una
lectura en vuelo espera hasta 10,2 s, los 200 ms de `max_wait` más 10 s de
margen, y después hacen falta metadatos nuevos: la primera petición puede ir
al nodo congelado, que retiene la mitad del plazo de 5 s.

1. **I-01 a I-04, I-06 a I-08 y AI-04 `verified`.** La líder congelada no confirma nada con la época 1 después de que exista la 2.
2. **La partición 0 vuelve a confirmar en menos de 10 s,** aunque la pausa dure 20: el controlador cerca a la líder a los 6 s y los productores encuentran a la nueva.
3. **La lectura de la partición 0 tarda más, entre 10 y 14 s,** por el plazo de la lectura que estaba en vuelo.
4. **El grupo no se reparte de nuevo:** ningún `release` entre el fallo y el final de la carga.
5. **Los consumidores leen las tres particiones hasta el final.** Queda sin leer menos del 5 % de lo confirmado en cada una.
6. **Al despertar, la antigua líder pasa a seguidora y vuelve al ISR,** que termina con cuatro réplicas.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 45`: cuatro escritores idempotentes y tres consumidores en grupo sobre tres particiones.
- **Disparador y momento del fallo:** `SIGSTOP` a la líder de la partición 0 a los 5 s; `SIGCONT` a los 25 s.
- **Medida que no da el Checker:** los registros confirmados que el grupo no llegó a leer, y el mayor hueco entre dos lecturas y entre dos escrituras `ok` de cada partición, que salen de `history.ndjson`, con `elapsed_us`. El Checker comprueba que no se lea mal, no que se siga leyendo.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario \
    -out evidence/phase-2-native/EXP-020-f03-lider-congelada/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/f03-lider-congelada.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

## Resultado

## Hallazgos no previstos

## Conclusión e incertidumbre
