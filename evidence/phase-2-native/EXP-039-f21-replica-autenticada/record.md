# EXP-039: réplica de una escritura autenticada

- **Fase / implementación:** Go (`cmd/bitacorad`, perfil completo con `--tokens`)
- **Issue y requisitos:** BIT-86 (#33), BIT-91 (#92); RF-11; ADR-009, ADR-019; [`docs/confianza.md`](../../../docs/confianza.md)
- **Propiedades que pone a prueba:** `I-08` ante un reenvío malicioso; el modelo de confianza
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F21`, arnés propio ([`tests/faults/exp039_test.go`](../../../tests/faults/exp039_test.go))
- **Afirmación bajo prueba:** alguien que captura una escritura legítima, con su token y sus bytes, puede reenviarla. El token autentica a quien envía, no a la petición.
  - Si el lote lleva identidad de productor, la líder reconoce los reenvíos como copias y no los escribe.
  - Si no la lleva, cada reenvío es una escritura nueva.
  - Un reenvío tardío, fuera de la ventana de deduplicación, se rechaza por estar fuera de orden y tampoco se escribe.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** El arnés se ejecutó dos veces para comprobarlo. Ninguna de las dos cuenta como repetición.
  - **Tres rondas, sobre `75203f0` (#156):** los 15 reenvíos con identidad se respondieron con `DUPLICATE_SEQUENCE` y el offset original, y quedó una copia de cada valor. Sin identidad quedaron seis copias por ronda.
  - **Siete rondas, con el reenvío tardío añadido en este PR:** el reenvío tardío se respondió con `OUT_OF_ORDER_SEQUENCE`, y el primer valor siguió con una sola copia.

El arnés arranca cinco procesos con autenticación y crea un tema de una
partición con RF 4. En cada una de las 20 rondas, el productor legítimo envía
dos escrituras: una con identidad de productor y otra sin ella. Un segundo
cliente, con el mismo token de productor, reenvía cada petición cinco veces, byte
a byte. Al final, ese cliente reenvía la primera petición con identidad, que
para entonces tiene 19 lotes más nuevos detrás; la líder solo recuerda los 5
últimos de cada productor.

1. **Con identidad, ningún reenvío se escribe.** Los 100 reenvíos de cada ejecución (20 rondas × 5) reciben `DUPLICATE_SEQUENCE` con el offset del original; `idem_copies` es `{1: 20}`.
2. **Sin identidad, todos los reenvíos se escriben.** `plain_written` es 100 y `plain_copies` es `{6: 20}`: el original y sus cinco reenvíos. La autenticación no lo impide, como declara el modelo de confianza.
3. **El reenvío tardío se rechaza** con `OUT_OF_ORDER_SEQUENCE` y no se escribe: el primer valor sigue con una copia.
4. **Ninguna respuesta inesperada:** `idem_other` y `plain_other` son 0 en las cinco ejecuciones.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030; cinco procesos `bitacorad` con `--tokens` y token de clúster, que arranca el arnés.
- **En qué se aparta de las condiciones comunes:** no usa el LoadGen ni el Checker; el arnés cuenta las respuestas y las copias en la lectura final. Hay un tema de una partición con RF 4 y ningún fallo de nodo: el fallo es el reenvío.
- **Configuración y semilla:** 20 rondas, 5 reenvíos por petición (`exp039Replays`).
- **Disparador:** el reenvío tras cada petición legítima, y el reenvío tardío al final.
- **Comando de reproducción y limpieza:**

  ```sh
  BITACORA_EXP039_OUT=evidence/phase-2-native/EXP-039-f21-replica-autenticada/runs/N \
    BITACORA_EXP039_ROUNDS=20 go test -count=1 -run TestEXP039 -timeout 10m ./tests/faults
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una deja `runs.ndjson` (una línea por ronda) y `summary.json`.

## Evidencia

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
