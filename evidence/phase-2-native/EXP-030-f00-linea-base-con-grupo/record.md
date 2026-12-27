# EXP-030: línea base con productor idempotente y grupo de consumidores

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-07, RF-09, RNF-02
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F0`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** sin fallos, una carga que escribe con el productor idempotente y consume con un grupo cumple las ocho propiedades que evalúa el Checker, sin reintentos ni relecturas. Es la referencia de ritmo y latencia de EXP-031 a EXP-040.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** Alina no puede revisar estos días. La predicción se aprueba en autorrevisión y llega a `main` antes de la primera ejecución; el resultado se revisa contra `runs/` como en los demás experimentos.
- **Ejecuciones previas a la predicción.** Antes de escribir este registro, la misma combinación se ejecutó una vez, sobre `75203f0`, para validar la carga (#152). No cuenta como repetición. Dio 54 657 escrituras `ok`, ninguna indeterminada, 1366 `ok`/s con p99 de 4,6 ms y las ocho propiedades `verified`. Los rangos de abajo parten de esa ejecución y del mecanismo.

Cada escritor espera su respuesta antes de enviar la siguiente, así que el ritmo
lo marca la ida y vuelta de una escritura con `acks=all`, de unos 3 ms: cuatro
escritores dan del orden de 1300 escrituras por segundo.

1. **Las ocho propiedades `verified`.** I-01 a I-04, I-06, I-07, I-08 y AI-04.
2. **Ningún reintento.** Ninguna escritura `indeterminate` ni `fail`; `producer_attempts` es igual a `producer_batches`.
3. **Entre 1000 y 2000 escrituras `ok` por segundo**, con p99 de latencia por debajo de 10 ms.
4. **El grupo se reparte en el primer segundo y no cambia.** Cada miembro acaba con una partición; el Checker cuenta entre 3 y 6 periodos de uso en I-07, y ningún miembro es expulsado (`member_expelled`).
5. **El grupo lee cada escritura `ok` una vez.** Ninguna escritura `ok` queda sin leer por el grupo y hay menos de 100 relecturas, todas del reparto inicial.
6. **El high watermark nunca retrocede.** Entre 100 y 130 muestras (una por segundo y partición durante 40 s), ninguna por debajo de la anterior con la misma líder (AI-04).

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina (WSL2, Linux 6.18, 16 hilos, 13 GB), cinco procesos `bitacorad` en `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de [`evidence/README.md`](../../README.md#condiciones-comunes), salvo la carga.
- **En qué se aparta de las condiciones comunes:** usa W6-RF4-GRUPO en lugar de W5-RF4. Tiene el mismo factor de replicación (4) y el mismo mínimo de réplicas sincronizadas (2), pero son 3 particiones, los escritores usan el productor idempotente y tres consumidores leen en grupo. Es lo que hace evaluables I-06, I-07, AI-04 e I-08 con reintentos ([`tools/loadgen/README.md`](../../../tools/loadgen/README.md)).
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO (`tools/loadgen/workloads/w6-rf4-grupo.json`), con `-duration 40`.
- **Disparador y momento del fallo:** ninguno; el escenario espera 20 s.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-030-f00-linea-base-con-grupo/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f00-sin-fallos.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las relecturas del grupo son las lecturas con `group` de un par (partición, offset) que el grupo ya había leído; las escrituras sin leer son las `ok` que ninguna lectura del grupo devuelve. Se cuentan sobre `history.ndjson`.

## Evidencia

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
