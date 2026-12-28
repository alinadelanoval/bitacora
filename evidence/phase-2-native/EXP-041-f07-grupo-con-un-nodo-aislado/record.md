# EXP-041: el grupo sigue latiendo con un nodo aislado

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-07
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** `695f167`, el de `main` con esta predicción ya fusionada, que incluye el arreglo de los latidos (#165)
- **Escenario (ID) y workload:** `F7`, W6-RF4-GRUPO, el mismo escenario que EXP-033
- **Afirmación bajo prueba:** un nodo vivo pero sin camino al controlador ya no deja sin latidos al grupo. Cada miembro espera a ese nodo como mucho la mitad del plazo de una llamada y la repite en el siguiente, así que ninguno es expulsado mientras la mayoría de los nodos responde.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-27; el commit que añade este registro.
- **Aprobación:** en autorrevisión, como EXP-030.
- **Ejecuciones previas a la predicción.** Con el arreglo, ninguna. Sin él, EXP-033 ejecutó cinco veces el mismo escenario sobre `51b843e`, y sus resultados son la base de la predicción 5. En las cinco, los tres miembros fueron expulsados entre 8,8 y 11,3 s después del corte, con entre 494 y 554 relecturas. El log de n1 mostró cinco o seis latidos cancelados por el cliente y tres `UNKNOWN_MEMBER` al sanar.

El escenario aísla a n1, líder de la partición 0 y primer nodo de la lista de
los clientes, junto con n5, durante 12 s. La carga ve a los cinco nodos.

El arreglo cambia dos cosas en las llamadas de grupo del cliente (latido,
confirmación y consulta de posiciones):
- **Plazo por nodo.** Mientras quedan otros nodos por probar, cada uno tiene
  como mucho la mitad del plazo que queda. Con el plazo de 5 s, n1 retiene la
  primera llamada 2,5 s, y n2 la atiende con los 2,5 s restantes.
- **Primero, el que respondió.** Desde ese momento, el miembro pregunta primero
  a n2 y no vuelve a esperar a n1.

Un miembro late cada 3 s, y el coordinador lo expulsa tras 10 s sin latido. El
peor caso es un latido justo antes del corte y el siguiente, 3 s después,
retenido 2,5 s en n1: el miembro pasa unos 5,5 s sin latido atendido, menos
que la sesión. Si el controlador está entre los aislados, Raft elige otro en
menos de 1 s, y el nuevo da a cada miembro una sesión completa desde que asume.

El arreglo no toca la escritura ni los metadatos del productor, así que la
parte de los datos debería repetir EXP-033.

1. **Las ocho propiedades `verified`.**
2. **Ningún miembro es expulsado.** Ningún `member_expelled` en las cinco ejecuciones, y ningún cambio de asignación entre el corte y el final de la carga.
3. **Al nodo aislado se le espera como mucho una vez por llamada en curso.** El log de n1 tiene como mucho dos llamadas de grupo canceladas por miembro durante el corte (un latido y una confirmación que empezaran a la vez) y ninguna respuesta `UNKNOWN_MEMBER` ni `ILLEGAL_GENERATION` al sanar.
4. **El grupo no relee.** Menos de 50 relecturas por ejecución, frente a unas 500 en EXP-033, y ninguna escritura `ok` sin leer al terminar. I-06 e I-07 `verified`.
5. **Los datos, como en EXP-033.** La partición 0 pasa entre 12 y 13 s sin escrituras `ok`, porque el productor sigue recibiendo de n1 los metadatos viejos. Entre 0 y 2 escrituras `indeterminate`. n1 trunca entre 1 y 10 registros al sanar, y los dos nodos aislados vuelven al ISR en menos de 3 s.
6. **Con el controlador aislado, tampoco hay reparto.** En las ejecuciones en que el controlador es n1 o n5, Raft elige otro en menos de 2 s, y las predicciones 2 y 3 se cumplen igual.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** como EXP-030.
- **En qué se aparta de las condiciones comunes:** la carga, como EXP-030.
- **Configuración y semilla:** `config.json`, que guarda el comando.
- **Workload:** W6-RF4-GRUPO, con `-duration 40`.
- **Disparador y momento del fallo:** a los 5 s, `partition old,spare | rest`: la líder de la partición 0 y el nodo que no es réplica de esa partición quedan separados de los otros tres, en silencio. A los 17 s, `heal`.
- **Comando de reproducción y limpieza:**

  ```sh
  go run ./scripts/experiments/scenario -out evidence/phase-2-native/EXP-041-f07-grupo-con-un-nodo-aislado/runs/N \
    -workload tools/loadgen/workloads/w6-rf4-grupo.json -duration 40 \
    -scenario scripts/experiments/scenarios/f05-lider-en-minoria.txt
  ```

  Cinco repeticiones, `runs/1` a `runs/5`, desde una carpeta aparte fijada en el commit de la ejecución. Cada una usa una carpeta nueva.

- **Medidas que no da el Checker:** las relecturas y las escrituras sin leer se cuentan como en EXP-030. Las llamadas de grupo canceladas son las líneas `rpc` de `nodes/n1.log` con método `Heartbeat`, `CommitOffsets` o `FetchCommittedOffsets` y error `Canceled` entre el corte y la reparación.

## Evidencia

Cinco repeticiones en `runs/1` a `runs/5`, con el commit `695f167`. Se lanzaron desde una carpeta aparte, fijada en ese commit, así que ninguna lleva la marca `-dirty`. Cada una contiene:

- `config.json` y `scenario.txt`: el comando y los pasos;
- `faults.ndjson`: cada paso del escenario con su hora y los nodos elegidos;
- `summary.json` y `loadgen.txt`: totales, ritmo y latencias, y los intentos y lotes del productor;
- `checker.json` y `checker.txt`: el veredicto de cada propiedad;
- `nodes/nN.log`: el log estructurado de cada nodo;
- `metrics/`: el estado de los nodos en cada paso.

Los historiales (`history.ndjson.gz`) están en el Release `evidencia-EXP-041`, con su huella en `SHA256SUMS`.

Un primer intento de lanzar las cinco no llegó a arrancar ningún nodo. El script que las lanzaba creaba antes la carpeta de cada ejecución, y el programa de escenarios se niega a escribir en una que ya existe. Esas carpetas solo tenían el mensaje de error, se borraron, y las cinco se lanzaron de nuevo.

**Reloj.** En estas ejecuciones, el reloj de pared de la máquina saltó hacia delante entre 1,5 y 2,0 s, una o dos veces por ejecución. Se detecta porque cambia de golpe la diferencia entre la hora (`ts`) y el tiempo desde el comienzo de la carga (`elapsed_us`), que se mide con un reloj monotónico. Todos los tiempos de este registro se han corregido restando los saltos anteriores a cada instante; sin corregir, cada salto parece un hueco sin escrituras en todas las particiones a la vez. Ninguna de las ejecuciones de EXP-030 a EXP-040 tuvo saltos de más de 0,5 s.

La ventana sin escrituras `ok` es el tiempo desde el corte hasta que las escrituras vuelven a confirmarse con normalidad. Las llamadas de grupo canceladas son las líneas `rpc` de `nodes/n1.log` con método `Heartbeat` o `CommitOffsets` que terminan en error, cada una con su duración.

## Resultado

| Predicción | Observado (5 ejecuciones) | ¿Se cumple? |
|---|---|---|
| 1. Las ocho propiedades `verified` | Las ocho `verified` en las cinco | Sí |
| 2. Ningún miembro es expulsado ni cambia la asignación | Ningún `member_expelled` y ningún cambio de asignación entre el corte y el final de la carga, en las cinco | Sí |
| 3. Como mucho dos llamadas de grupo canceladas por miembro en n1; ningún `UNKNOWN_MEMBER` ni `ILLEGAL_GENERATION` | Seis por ejecución, tres latidos y tres confirmaciones, todas retenidas **2,50 s**; ninguna respuesta de miembro desconocido ni de generación ilegal | Sí |
| 4. Menos de 50 relecturas; ninguna escritura sin leer | Ninguna relectura y ninguna escritura sin leer en las cinco; I-06 e I-07 `verified` | Sí |
| 5. Los datos, como en EXP-033: entre 12 y 13 s sin `ok` en la partición 0; entre 0 y 2 indeterminadas; trunca entre 1 y 10 registros; vuelta al ISR en menos de 3 s | Entre 12,00 y 12,34 s; ninguna indeterminada; trunca 1 o 2 registros; los dos nodos aislados vuelven al ISR entre 0,02 y 0,51 s después de sanar | Sí |
| 6. Con el controlador aislado, tampoco hay reparto | En las ejecuciones 2 y 5 el controlador era uno de los aislados; Raft eligió otro a los 0,50 y 0,67 s, y no hubo expulsiones ni reparto | Sí |

| Ejecución | Controlador | Cerco y líder nueva (s) | Partición 0 sin `ok` (s) | Llamadas canceladas en n1 | Expulsiones | Relecturas | Saltos del reloj (s) |
|---|---|---|---|---|---|---|---|
| 1 | En la mayoría | 5,80 | 12,34 | 6 | 0 | 0 | 1,58 y 1,94 |
| 2 | Aislado; n2 lo sustituye a los 0,50 s | 6,90 | 12,01 | 6 | 0 | 0 | 1,78 |
| 3 | En la mayoría | 6,31 | 12,34 | 6 | 0 | 0 | 1,53 y 2,00 |
| 4 | En la mayoría | 5,87 | 12,30 | 6 | 0 | 0 | 1,66 |
| 5 | Aislado; n2 lo sustituye a los 0,67 s | 7,31 | 12,00 | 6 | 0 | 0 | 1,79 |

**Comparación con EXP-033**, el mismo escenario sin el arreglo:

| Medida | EXP-033 (`51b843e`) | EXP-041 (`695f167`) |
|---|---|---|
| Miembros expulsados | Los tres, en las cinco | Ninguno |
| Llamadas de grupo canceladas en n1 | Cinco o seis latidos, retenidos 5 s | Seis llamadas, retenidas 2,5 s |
| `UNKNOWN_MEMBER` al sanar | Tres por ejecución | Ninguno |
| Relecturas | Entre 494 y 554 | Ninguna |
| Partición 0 sin `ok` | De 12,26 a 12,67 s | De 12,00 a 12,34 s |

Los tres miembros pagan una sola vez la espera a n1, de 2,5 s, en un latido y en una confirmación que empezaron a la vez. Después preguntan primero a n2, que reenvía al controlador, y no vuelven a esperar.

## Hallazgos no previstos

- **El reloj de pared salta en la máquina de pruebas.** La explicación está en «Evidencia». La consecuencia para la medida es que los huecos se deben medir con `elapsed_us` o con latencias, nunca restando horas, si una ejecución puede tener saltos. Para el sistema no tiene consecuencias: los plazos de los nodos y del cliente usan el reloj monotónico de Go, y las ejecuciones no muestran ningún efecto.

## Conclusión e incertidumbre

- **Conclusión:** con el arreglo, un nodo vivo pero aislado del controlador ya no deja sin latidos al grupo. Cada miembro lo espera una vez, 2,5 s, y sigue a través del siguiente nodo, también cuando el controlador está entre los aislados. El grupo no se reparte ni relee nada, frente a la expulsión completa y unas 500 relecturas de EXP-033. Los datos se comportan igual que sin el arreglo.
- **Límites:** una sola máquina; el nodo aislado es siempre n1, el primero de la lista, que es el peor caso para el cliente.
- **Incertidumbre restante:** el productor sigue recibiendo de n1 los metadatos viejos durante el corte, y la partición 0 no confirma hasta sanar. El arreglo no lo cubre, y el registro de la corrección lo declara.
- **Acciones:** ninguna sobre el código. El análisis de futuras ejecuciones debe usar `elapsed_us`.
