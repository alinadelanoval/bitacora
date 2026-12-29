# EXP-018: F18, entran y salen consumidores

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-07
- **Propiedades que pone a prueba:** `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** `e4eafbd`
- **Escenario (ID) y workload:** `F18`, W6-RF4-CHURN
- **Afirmación bajo prueba:** mientras los miembros de un grupo entran y salen, ninguna partición tiene dos lectores a la vez y quien la recibe sigue donde lo dejó el anterior.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-27, en la revisión de #159.
- **Cambios tras la aprobación:** 2026-12-28, antes de la primera ejecución. La carga dura 43 s en vez de 45: con 45, la novena salida coincidía con el final, y un traspaso a medias habría hecho fallar la predicción 3 sin relación con el mecanismo. Los consumidores siguen leyendo 1 s más, así que paran 4 s después de la última salida.
- **Ejecuciones previas a la predicción.** La carga W6-RF4-CHURN se ejecutó una vez, 25 s y sobre este mismo código, para validar que los consumidores entran y salen por turno. No cuenta como repetición, y la predicción estaba escrita antes y no se ha cambiado. Dio 40 188 escrituras `ok`, las ocho propiedades `verified`, 10 reanudaciones y tantas lecturas del grupo como registros visibles.

El tema tiene tres particiones y el grupo, tres miembros. Cada 5 s sale uno, por
turno, y vuelve 5 s después. Sale de forma ordenada: confirma lo leído y suelta
sus particiones. Los miembros laten cada 3 s, y cada 200 ms mientras les falta
una partición que otro todavía no ha soltado.

1. **Un lector por partición.** I-07 sale `verified`: los periodos de uso de una partición no se solapan nunca.
2. **Nadie pierde la posición.** I-06 sale `verified`, con al menos una reanudación por cada salida.
3. **Ningún registro se lee dos veces ni se salta.** Como toda salida confirma antes de soltar, el número de lecturas del grupo es igual al de registros visibles de la lectura final.
4. **Una partición cambia de lector en menos de 4 s.** Al salir un miembro, los demás lo saben en su siguiente latido, 3 s como mucho. Al volver, espera a que otro la suelte en su siguiente latido y la recibe en uno de los suyos.
5. **La escritura no lo nota.** Ninguna escritura `indeterminate` ni `fail`; las épocas de líder no cambian. I-01 a I-04, I-08 y AI-04 salen `verified`.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-CHURN (`tools/loadgen/workloads/w6-rf4-churn.json`), con `-duration 43`: cuatro escritores idempotentes y tres consumidores en grupo.
- **Disparador y momento del fallo:** no se inyecta ningún fallo en los nodos; la carga saca a un consumidor cada 5 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-018-f18-entran-y-salen-consumidores/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-churn.json -duration 43 \
    -scenario scripts/experiments/scenarios/f00-sin-fallos.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `e4eafbd` y sin la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-018`, con su huella en `SHA256SUMS`. Las ejecuciones se escribieron en una carpeta temporal; en `runs/` se ha cambiado solo esa ruta por la del repositorio. Los tiempos se miden con `elapsed_us`, que usa un reloj monotónico.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. I-07 `verified`: los periodos de uso de una partición no se solapan | `verified`, con 20 periodos de uso en cada ejecución | Sí |
| 2. I-06 `verified`, con al menos una reanudación por salida | `verified`; 17 o 18 reanudaciones por ejecución, con ocho salidas | Sí |
| 3. Tantas lecturas del grupo como registros visibles | Iguales en las cinco, sin ninguna repetida | Sí |
| 4. Una partición cambia de lector en menos de 4 s | 1,81 s como mucho; la mitad, en menos de 0,4 s | Sí |
| 5. Ninguna escritura `indeterminate` ni `fail`; las épocas de líder no cambian; las demás propiedades, `verified` | Todas `ok`; una sola época por partición; las ocho propiedades, `verified` | Sí |

| Ejecución | Escrituras `ok` | Lecturas del grupo | Relecturas | Cambio más lento (s) |
|---|---|---|---|---|
| 1 | 69 237 | 69 237 | 0 | 1,81 |
| 2 | 67 591 | 67 591 | 0 | 1,41 |
| 3 | 68 113 | 68 113 | 0 | 1,81 |
| 4 | 70 365 | 70 365 | 0 | 1,41 |
| 5 | 68 196 | 68 196 | 0 | 1,81 |

## Hallazgos no previstos

Ninguno.

## Conclusión e incertidumbre

- **Conclusión:** mientras los consumidores entran y salen, cada partición tiene un solo lector y quien la recibe sigue donde lo dejó el anterior. Ningún registro se salta ni se lee dos veces.
- **Límites:** una sola máquina, tres miembros y salidas ordenadas, que confirman antes de soltar. Un miembro que muere sin confirmar sí provoca relecturas: lo mide EXP-040.
- **Incertidumbre restante:** no se prueba que varios miembros salgan a la vez.
- **Acciones:** ninguna.
