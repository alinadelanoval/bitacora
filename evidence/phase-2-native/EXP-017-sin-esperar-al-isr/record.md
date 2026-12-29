# EXP-017: confirmar sin esperar al ISR

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-03`, `I-04`; `AI-01`
- **Commit / versión:** `e4eafbd`
- **Escenario (ID) y workload:** `F15` con dos seguidoras atrasadas, W5-RF4
- **Afirmación bajo prueba:** esperar a todo el ISR antes de confirmar es lo que evita perder escrituras al caer la líder; sin esa espera se pierden, y el Checker lo detecta.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** MaureenSales, 2026-12-27, en la revisión de #159.
- **Cambios tras la aprobación:** 2026-12-28, antes de la primera ejecución. La predicción 4 lleva un número, que antes no tenía, y el procedimiento avisa de la marca `-dirty`.

Se comparan dos variantes con el mismo escenario. El control es el código sin
cambios. En la otra, [`sin-esperar-al-isr.patch`](sin-esperar-al-isr.patch)
cambia una línea de `Partition.advance`: el high watermark sube hasta el final
del log de la líder sin tener en cuenta a las seguidoras. Todo lo demás es igual.

Las dos primeras seguidoras del ISR piden a la líder con 200 ms de retraso en
cada sentido. El controlador elige a la primera cuando cae la líder, y en ese
momento le falta lo escrito durante la última ida y vuelta.

1. **Control: ninguna pérdida.** Con el código sin cambios, I-01 a I-04 e I-08 salen `verified` en las cinco ejecuciones. Mientras dura el retraso, la confirmación espera a las seguidoras atrasadas y la latencia sube por encima de 400 ms.
2. **Sin la espera: escrituras confirmadas que faltan.** El Checker da I-03 `violated` con `lost_write` en las cinco ejecuciones. Faltan entre cien y tres mil escrituras: lo que la carga confirma en una ida y vuelta de unos 400 ms.
3. **Sin la espera: dos historias.** La líder nueva reutiliza los offsets perdidos y confirma en ellos otras escrituras, así que I-04 sale `violated` con `divergent_ack`.
4. **Sin la espera, la latencia no sube con el retraso.** El p99 de las escrituras `ok` entre los 5 y los 10 s queda por debajo de 20 ms, frente a más de 400 ms en el control. Es lo que se gana al no esperar, y el motivo por el que la pérdida pasa inadvertida hasta que cae la líder.
5. **Las pérdidas están juntas.** Los offsets que faltan son consecutivos y terminan en el último que confirmó la líder antigua.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** una máquina, cinco procesos `bitacorad` en
  `127.0.0.1`, Go 1.26.10, sin `-race`; las condiciones comunes de
  [`evidence/README.md`](../../README.md#condiciones-comunes), con la carga que
  se indica.
- **Máquina:** Intel Core i7-9750H, 12 hilos, 7,5 GiB de memoria, Linux. Dato
  añadido el 2026-12-29; la predicción y los resultados no cambian.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W5-RF4 (`tools/loadgen/workloads/w5-rf4.json`), con `-duration 45`.
- **Disparador y momento del fallo:** a los 5 s se retrasan las dos seguidoras; a los 10 s, `kill` de la líder, que no vuelve.
- **Comando de reproducción y limpieza:**

  Control, `runs/control-1` a `runs/control-5`:

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-017-sin-esperar-al-isr/runs/control-N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f15-lider-con-copia-atrasada.txt
  ```

  Sin la espera, `runs/sin-espera-1` a `runs/sin-espera-5`. El parche se aplica
  antes y se retira después. Mientras está puesto, el código tiene un cambio sin
  confirmar, así que `config.json` marca estas cinco ejecuciones como `-dirty`:
  el código que se ejecuta es ese commit más el parche, y nada más.

  ```sh
  git apply evidence/phase-2-native/EXP-017-sin-esperar-al-isr/sin-esperar-al-isr.patch
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-017-sin-esperar-al-isr/runs/sin-espera-N \
    -workload tools/loadgen/workloads/w5-rf4.json -duration 45 \
    -scenario scripts/experiments/scenarios/f15-lider-con-copia-atrasada.txt
  git apply -R evidence/phase-2-native/EXP-017-sin-esperar-al-isr/sin-esperar-al-isr.patch
  ```

## Evidencia

Cinco ejecuciones del control, `runs/control-1` a `runs/control-5`, y cinco sin la espera, `runs/sin-espera-1` a `runs/sin-espera-5`, con el commit `e4eafbd`. Las cinco últimas llevan la marca `-dirty` por el parche. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario, con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log` y `metrics/`: el log de cada nodo y su estado en cada paso.

En las ejecuciones sin la espera, el Checker describe una por una decenas de miles de anomalías. Aquí, `checker.txt` conserva el veredicto de cada propiedad y sus tres primeras anomalías; `checker.txt` y `checker.json` completos van comprimidos en el Release.

Los historiales (`history.ndjson.gz`) van en el Release `evidencia-EXP-017`, con su huella en `SHA256SUMS`. Las ejecuciones se escribieron en una carpeta temporal; en `runs/` se ha cambiado solo esa ruta por la del repositorio. Los tiempos se miden con `elapsed_us`, que usa un reloj monotónico.

## Resultado

| Predicción | Observado | ¿Se cumple? |
|---|---|---|
| 1. Control: I-01 a I-04 e I-08 `verified`; latencia por encima de 400 ms durante el retraso | `verified` en las cinco, sin ninguna escritura confirmada que falte; latencia mediana de 803 ms durante el retraso | Sí |
| 2. Sin la espera: I-03 `violated` con `lost_write` en las cinco; faltan entre cien y tres mil escrituras | `violated` en las cinco, pero faltan entre **37 284 y 45 148** | En parte: la pérdida sí, el tamaño no |
| 3. Sin la espera: I-04 `violated` con `divergent_ack` | Solo en las ejecuciones 2 y 3. En las otras tres, la líder nueva no llegó a confirmar nada | **No** |
| 4. Sin la espera, p99 por debajo de 20 ms entre los 5 y los 10 s, frente a más de 400 ms en el control | Entre 0,9 y 1,4 ms, frente a unos 804 ms | Sí |
| 5. Los offsets que faltan son consecutivos y terminan en el último que confirmó la líder antigua | Así en las cinco | Sí |

| Ejecución sin la espera | Offsets confirmados que faltan | Cuántos | ISR tras la caída | I-04 | Escrituras después de la caída |
|---|---|---|---|---|---|
| 1 | 35 677 a 80 671 | 44 995 | n2 | `verified` | Ninguna `ok`; 604 rechazadas |
| 2 | 38 101 a 80 839 | 42 739 | n2, n3 | `violated` | Vuelven 21,9 s después |
| 3 | 39 670 a 84 817 | 45 148 | n2, n3 | `violated` | Vuelven 16,9 s después |
| 4 | 35 243 a 72 526 | 37 284 | n2 | `verified` | Ninguna `ok`; 564 rechazadas |
| 5 | 41 075 a 84 567 | 43 493 | n2 | `verified` | Ninguna `ok`; 560 rechazadas |

**I-01 e I-02 también salen `violated` en las ejecuciones 2 y 3.** No se predijo. Es la misma causa que en I-04: la líder nueva escribe otros registros en offsets que ya se habían leído, así que el mismo lector ve dos valores en un offset (I-01) y dos lectores no ven la misma secuencia (I-02). En las otras tres no se reescribe ningún offset, y las dos salen `verified`. *(Añadido el 2026-12-29, en la revisión de #176; los datos no cambian.)*

**Por qué faltan tantas.** La predicción contaba con que las seguidoras retrasadas recibieran datos en cada ida y vuelta de 400 ms, y quedaran atrás solo en la última. No fue así: recibieron lo que ya estaba en camino y, desde entre 0,2 y 0,4 s después del retraso, nada más. Sin la espera, la líder escribe entre 8000 y 10 000 veces por segundo, y la siguiente respuesta que preparó para ellas era grande, de hasta 1 MiB. gRPC empieza con una ventana de 64 KB por llamada: es lo que puede enviar antes de recibir permiso para seguir. Con 400 ms por permiso, una respuesta de 1 MiB en una conexión que no ha llevado antes otra grande tarda **6,8 s** (seis medidas con el mismo intermediario de red, entre 6,84 y 6,85 s). La líder cae a los 5 s, antes de que llegue. Se pierde casi todo lo confirmado desde el retraso.

**Por qué no siempre hay dos historias.** Con el parche, la líder comunica a las seguidoras un high watermark sin respaldo. Al cambiar la líder, una copia que tiene más registros que la nueva debe borrarlos, pero el almacenamiento se niega a truncar por debajo de su high watermark. La copia n4, que no sufría el retraso y lo tenía todo, queda fuera del ISR en las cinco. En las ejecuciones 1, 4 y 5, n3 tenía entre uno y tres registros más que n2 y también queda fuera. Con una sola réplica en el ISR, `min.insync.replicas` rechaza las escrituras, y sin escrituras nuevas no hay offsets confirmados dos veces.

## Hallazgos no previstos

- **El límite mínimo de réplicas contiene parte del daño.** En tres de las cinco ejecuciones, la partición deja de aceptar escrituras en lugar de confirmar otras sobre los mismos offsets. No recupera lo perdido.
- **La copia más completa no se elige.** n4 tenía todos los registros, pero el controlador elige a la primera réplica disponible del ISR. Con la espera activa es correcto, porque todo el ISR tiene lo confirmado; sin ella, la elección deja de ser segura.
- **La copia es lenta en una red con mucha latencia.** La ventana inicial de gRPC limita la primera respuesta grande. No afecta a la corrección, y en la red local no se nota. Ampliarla se puede estudiar aparte.

## Conclusión e incertidumbre

- **Conclusión:** esperar a todo el ISR es lo que evita perder escrituras confirmadas. Con la espera no falta ninguna en cinco ejecuciones; sin ella faltan decenas de miles en las cinco, y el Checker las detecta todas las veces. El precio de la espera, con esa red, es pasar de 1 ms a unos 800 ms por escritura.
- **Límites:** una sola máquina, un solo retraso y una partición. El número de escrituras perdidas depende de la carga y del retraso, y no debe leerse como una propiedad del sistema.
- **Incertidumbre restante:** la explicación del tamaño de la pérdida se apoya en una medida aparte de la red, no en una captura del tráfico de estas ejecuciones.
- **Acciones:** ninguna sobre el código. Una predicción futura sobre la cantidad perdida tiene que contar con la ventana de gRPC.
