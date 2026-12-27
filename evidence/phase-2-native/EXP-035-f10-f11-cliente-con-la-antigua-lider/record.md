# EXP-035: el cliente se queda con la antigua líder

- **Fase / implementación:** Go (`cmd/bitacorad`)
- **Issue y requisitos:** BIT-91 (#92); RF-04, RF-05, RF-09; ADR-017
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-02`, `AI-04`
- **Commit / versión:** el de la ejecución, que se declara al ejecutar
- **Escenario (ID) y workload:** `F10` y `F11`, W6-RF4-GRUPO
- **Afirmación bajo prueba:** un cliente que queda aislado junto con la antigua líder solo recibe de ella metadatos obsoletos (F10). Aun así, no puede confirmar nada que contradiga a la mayoría. Lo que lee de ella (F11) es siempre lo que ya estaba confirmado: nunca un registro que después se descarte. Al reparar la red, el cliente encuentra a la líder nueva, y el grupo retoma desde lo confirmado.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Este escenario se ejecutó una vez sobre `75203f0`, como prueba de humo (#156). No cuenta como repetición. Hubo 38 867 escrituras `ok`, ninguna indeterminada y una latencia máxima de 12,0 s. Los tres miembros del grupo volvieron a tomar sus particiones a los 17,3 s, con 507 relecturas. Las ocho propiedades salieron `verified`.

Los plazos son los de EXP-031. El escenario deja en un lado a la líder de la
partición 0 y a la carga, y en el otro a los otros cuatro nodos, durante 12 s.
La antigua líder no puede confirmar, porque su ISR tiene réplicas del otro lado,
ni reducir su ISR, porque no llega al controlador. Si ella misma era el
controlador, pierde la mayoría de Raft y tampoco puede escribir metadatos. El
otro lado tiene mayoría y elige otra líder con la época 2.

1. **Las ocho propiedades `verified`.**
2. **Ninguna escritura se confirma durante el corte.** Hay entre 12 y 16 s sin escrituras `ok`, desde el corte hasta poco después de reparar.
3. **Metadatos obsoletos (F10).** Durante el corte, la carga solo obtiene respuesta de la antigua líder, que se sigue anunciando como líder con la época 1. Nada escrito con la época 1 después de la elección de la época 2 llega a confirmarse (I-04).
4. **Lecturas de la antigua líder (F11).** El lector `probe` sigue leyendo de ella. Su high watermark no avanza durante el corte: las muestras `watermark` tienen época 1 y un valor constante. Nunca entrega un registro sin confirmar, así que ninguna relectura posterior encuentra otro registro en el mismo offset (I-01).
5. **Al reparar, la antigua líder trunca y vuelve como seguidora.** Trunca entre 1 y 10 registros en cada partición que lideraba (`log_truncated`) y entra en el ISR en menos de 3 s. Entre 0 y 4 escrituras `indeterminate`, por agotar los 15 s de entrega; los reintentos (`producer_attempts` − `producer_batches`) están entre 3 y 15.
6. **El grupo pierde a sus miembros y retoma desde lo confirmado.** Los tres miembros pasan 12 s sin llegar al coordinador, más que la sesión de 10 s, y son expulsados, quede el coordinador en el lado que quede. Al reparar, vuelven a unirse y cada partición se retoma desde su último offset confirmado (I-06). Hay entre 0 y 1500 relecturas, de lo leído desde la última confirmación.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** a los 5 s, `partition old,load | rest`, en silencio; a los 17 s, `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-035-f10-f11-cliente-con-la-antigua-lider/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f10-cliente-con-la-antigua-lider.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las relecturas del grupo, como en EXP-030; las muestras `watermark` de la antigua líder durante el corte, del historial.

## Evidencia

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
