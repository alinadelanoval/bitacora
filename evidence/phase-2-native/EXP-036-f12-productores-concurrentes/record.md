# EXP-036: muchos productores sobre la misma partición, con cambio de líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-02, RF-03, RF-05, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F12` con `F15`, W7-CONCURRENTES
- **Afirmación bajo prueba:** 32 productores que escriben a la vez en la misma partición reciben offsets distintos y consecutivos, y la partición conserva un único orden. Esto se mantiene cuando la líder cae y otra asume en medio de la carga: la líder nueva no reutiliza ningún offset confirmado.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Ninguna con W7-CONCURRENTES. EXP-015 midió la caída de la líder con W5-RF4, cuatro escritores sobre una partición: entre 5,9 y 8,4 s sin confirmar, unas 480 indeterminadas por caída y entre 3500 y 4300 escrituras `ok`/s.

W7-CONCURRENTES tiene 32 escritores sin reintentos, cada uno con una escritura
en vuelo. Con `acks=all`, la líder confirma en cada vuelta de copia todo lo que
tiene pendiente, así que el ritmo debería crecer con la concurrencia, aunque no
en proporción. Al caer la líder, cada escritor recibe «conexión rechazada» al
instante, la cuenta como `indeterminate`, espera 50 ms y lo vuelve a intentar con
otro `id`. Son unas 20 por segundo y escritor mientras no hay líder nueva.

1. **I-01 a I-04 e I-08 `verified`, y AI-04.** I-06 e I-07 quedan `not_evaluable`, porque esta carga no tiene grupo. Cada escritura `ok` tiene un offset distinto, y la lectura final es continua desde 0 hasta el high watermark (I-02).
2. **Más ritmo que con cuatro escritores.** Antes del fallo, entre 5000 y 20 000 escrituras `ok`/s, con p99 de latencia por debajo de 30 ms.
3. **Líder nueva y entre 5 y 8,5 s sin escrituras `ok`**, como en EXP-015. La época pasa a 2 y la líder nueva continúa en el high watermark, sin repetir offsets.
4. **Entre 2000 y 6000 escrituras `indeterminate`.** Casi todas son conexiones rechazadas contra el nodo caído. Las que aparecen en el log son como mucho las que estaban en vuelo al caer (32), y ninguna aparece dos veces.
5. **Ninguna escritura `fail` aparece en el log.**

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** usa W7-CONCURRENTES (32 escritores en lugar de 4) para poner a prueba la concurrencia. El resto de la carga es como W5-RF4: una partición, RF 4, `acks=all` y escritores sin reintentos.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W7-CONCURRENTES (`tools/loadgen/workloads/w7-concurrentes.json`), 30 s.
- **Disparador y momento del fallo:** `kill` de la líder a los 5 s; no vuelve.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-036-f12-productores-concurrentes/runs/N \
    -workload tools/loadgen/workloads/w7-concurrentes.json \
    -scenario scripts/experiments/scenarios/f15-cae-la-lider.txt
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
