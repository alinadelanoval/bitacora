# EXP-011: F4, retraso en la copia entre réplicas

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`; `AI-03`, `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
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
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 40` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** `delay follower->old 200ms` a los 5 s, durante 10 s, y `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-011-f04-retraso-en-la-copia/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 40 \
    -scenario scripts/experiments/scenarios/f04-retraso-en-la-copia.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

## Evidencia

<!-- Se completa al ejecutar: runs/N/ con faults.ndjson, history.ndjson,
checker.txt y nodes/. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
