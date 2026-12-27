# EXP-013: F5 en el plano de control, el controlador queda en minoría

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-09
- **Propiedades que pone a prueba:** `I-01`–`I-04`; `AI-02`, `AI-06`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar; requisitos previos abajo
- **Escenario (ID) y workload:** `F5`, W5-RF4
- **Afirmación bajo prueba:** un controlador aislado deja de decidir; la mayoría elige otro con el mismo estado, y el aislado no provoca otra elección al volver.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-22; el commit que añade este registro.
- **Requisitos previos:** Se ejecuta sobre un commit que incluya la época en `Produce` y `Fetch`, la readmisión en el ISR y el truncamiento por época de una réplica que vuelve. Con el código actual, una réplica que vuelve no se trunca ni entra de nuevo en el ISR: en ese caso el experimento no se ejecuta, porque el resultado no diría nada sobre el diseño que se defiende.

Los plazos de las predicciones salen de la configuración: cada nodo late cada
segundo, el controlador revisa las sesiones cada 500 ms y cerca a un nodo tras
6 s sin latido, y cada escritura de la carga tiene un plazo de 5 s y no se
reintenta. Desde la caída hasta el cerco pasan entre 5 y 6,5 s, según cuánto
antes del fallo llegara el último latido.

1. **Ninguna pérdida ni dos historias.** El Checker da `verified` en I-01, I-02, I-03 e I-04: ninguna `lost_write`, ninguna `divergent_ack`, ningún hueco ni repetición de offsets. Las escrituras confirmadas lo fueron con todo el ISR, que contiene siempre una réplica superviviente.
2. **Cambia el controlador una sola vez.** El líder de Raft aislado se retira a los 500 ms sin respuesta de una mayoría, y los otros cuatro eligen a uno de ellos en menos de 2 s. El término de Raft sube en uno.
3. **El nodo aislado no provoca otra elección al volver.** Con el pre-voto, mientras está aislado no sube su término; al reparar recibe los latidos del líder nuevo y lo sigue. El término no vuelve a subir tras la reparación.
4. **El efecto en los datos depende del papel del nodo aislado en la partición.** Si no es réplica, la carga no nota nada: ninguna indeterminada y el ritmo dentro de un 20 % del de F0. Si es seguidora, ocurre lo de EXP-010: el controlador nuevo concede a todos una sesión completa, así que la confirmación se detiene entre 6 y 8 s. Si es la líder, ocurre lo de EXP-012. El papel se lee de `faults.ndjson`.
5. **Al volver, el nodo se registra y se descerca.** Su sesión venció en el controlador nuevo: se registra de nuevo y, cuando ha aplicado los metadatos hasta su registro, deja de estar cercado.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con
  `-duration 45` para que la carga dure más que el escenario.
- **Disparador y momento del fallo:** el corte `partition old | rest` del controlador a los 5 s, durante 12 s, y `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-013-f05-controlador-en-minoria/runs/N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f05-controlador-en-minoria.txt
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
