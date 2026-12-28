# EXP-041: el grupo sigue latiendo con un nodo aislado

- **Fase / implementación:** Go (`cmd/bitacorad`, `pkg/client`)
- **Issue y requisitos:** BIT-91 (#92); RF-06, RF-07
- **Propiedades que pone a prueba:** `I-01`–`I-04`, `I-06`, `I-07`, `I-08`; `AI-04`
- **Commit / versión:** el de `main` con esta predicción ya fusionada, que incluye el arreglo de los latidos (#165)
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

<!-- Se completa al ejecutar. -->

## Resultado

<!-- Se completa al ejecutar. -->

## Hallazgos no previstos

<!-- Se completa al ejecutar. -->

## Conclusión e incertidumbre

<!-- Se completa al ejecutar. -->
