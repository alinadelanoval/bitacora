# EXP-039: réplica de una escritura autenticada

- **Fase / implementación:** Go (`cmd/bitacorad`, perfil completo con `--tokens`)
- **Issue y requisitos:** BIT-86 (#33), BIT-91 (#92); RF-11; ADR-009, ADR-019; [`docs/confianza.md`](../../../docs/confianza.md)
- **Propiedades que pone a prueba:** `I-08` ante un reenvío malicioso; el modelo de confianza
- **Commit / versión:** `51b843e`, el de `main` con esta predicción ya fusionada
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

Cinco repeticiones del arnés `tests/faults/exp039_test.go`, en `runs/1` a `runs/5`, con el commit `51b843e`, lanzadas desde una carpeta aparte fijada en ese commit. Cada una contiene:

- `runs.ndjson`: una línea por ronda, con el offset de cada original y lo que respondió la líder a sus reenvíos;
- `summary.json`: los totales que compara la predicción;
- `runner.log`: la salida de `go test`.

Los archivos son pequeños y están en Git; este experimento no tiene Release.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Con identidad, ningún reenvío se escribe: 100 `DUPLICATE_SEQUENCE` con el offset original; `idem_copies` = `{1: 20}` | `idem_duplicate` = 100 e `idem_same_offset` = 100; `idem_copies` = `{1: 20}` en las cinco | Sí |
| 2. Sin identidad, todos se escriben: `plain_written` = 100 y `plain_copies` = `{6: 20}` | Así en las cinco | Sí |
| 3. El reenvío tardío se rechaza con `OUT_OF_ORDER_SEQUENCE` y no se escribe | `late_replay` = `ERROR_CODE_OUT_OF_ORDER_SEQUENCE` en las cinco; el primer valor sigue con una copia | Sí |
| 4. Ninguna respuesta inesperada | `idem_other` = 0 y `plain_other` = 0 en las cinco | Sí |

Cada ejecución deja 141 registros en la partición. Son 20 escrituras con identidad, 120 sin ella (20 originales y 100 reenvíos) y la escritura con la que el arnés espera a que la partición acepte escrituras. Las cinco tardaron entre 3 y 5 s.

## Hallazgos no previstos

Ninguno.

## Conclusión e incertidumbre

- **Conclusión:** la autenticación dice quién puede escribir, no si una petición es nueva. Un cliente con el token de productor puede reenviar byte a byte una petición capturada. Sin identidad de productor, cada reenvío es una escritura más. Con ella, la líder reconoce los reenvíos de los 5 últimos lotes y los responde con el offset original, y uno más antiguo se rechaza por secuencia. En ningún caso se escribe.
- **Límites:** cinco procesos en una máquina, con un tema de una partición. El reenvío es de una petición entera, sin modificarla. Quien puede modificarla puede dar otra secuencia, y eso lo impide solo el modelo de confianza, no el protocolo.
- **Incertidumbre restante:** ninguna sobre lo predicho.
- **Acciones:** ninguna sobre el código.
