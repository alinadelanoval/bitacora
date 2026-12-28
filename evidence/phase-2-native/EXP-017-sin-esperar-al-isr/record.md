# EXP-017: confirmar sin esperar al ISR

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-05, RF-09
- **Propiedades que pone a prueba:** `I-03`, `I-04`; `AI-01`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
