# EXP-019: F15, cae el controlador con grupos activos

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-06, RF-07
- **Propiedades que pone a prueba:** `I-03`, `I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F15`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** el reparto y el progreso de un grupo sobreviven a la caída del controlador que lo coordina.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-27, en la revisión de #159.
- **Cambios tras la aprobación:** 2026-12-28, antes de la primera ejecución. Se declara qué cliente se usa: los latidos ya no dedican todo su plazo a un nodo que no contesta (#165). Las cinco ejecuciones usan el mismo commit, que incluye ese cambio y se anota en «Commit / versión». Las predicciones no cambian.

El coordinador de los grupos vive en el controlador, y su estado está en el log
de metadatos, que replican los cinco nodos. El controlador nuevo concede a cada
nodo y a cada miembro un plazo de sesión completo antes de expulsarlo.

1. **Cambia el controlador una sola vez.** Los otros cuatro nodos eligen a uno en menos de 2 s.
2. **El grupo no se reparte de nuevo.** Los tres miembros siguen con sus particiones y su época: en el historial no hay ningún `release` entre la caída y el final de la carga.
3. **No se pierde el progreso ni hay dos lectores.** I-06 e I-07 no dan ninguna anomalía. Si ningún miembro retoma una partición, I-06 puede quedar `not_evaluable`.
4. **Las confirmaciones de offsets se retrasan, no retroceden.** Durante la elección pueden quedar `indeterminate`; después vuelven a ser `ok`, y ninguna baja de la última confirmada.
5. **Los datos dependen de los papeles del nodo caído.** En las particiones que lidera, la escritura se detiene entre 6 y 9 s y pasa a otra líder; en las que sigue, espera entre 6 y 8 s a que salga del ISR. I-01 a I-04, I-08 y AI-04 salen `verified`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 45`: cuatro escritores idempotentes y tres consumidores en grupo.
- **Disparador y momento del fallo:** a los 5 s, `kill` del controlador; 12 s después, `restart`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-019-f15-controlador-con-grupos/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 45 \
    -scenario scripts/experiments/scenarios/f15-cae-el-controlador.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
