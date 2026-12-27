# Pruebas de fallos

Escenarios de fallo controlado automatizados (`F1`, `F2`, `F5`, `F7`, `F8`,
`F15`…). Cada caso:

- identifica el escenario, la propiedad que pone a prueba (`I-xx`, `AI-xx`) y
  el experimento que lo registra en `evidence/`;
- usa el Checker para decidir el resultado, no solo la ausencia de error;
- espera por condición, nunca con pausas fijas.

## Casos

- `raft_test.go`: cinco procesos `bitacorad` reales en `127.0.0.1`, sobre sus
  directorios de datos. Matan al líder con `SIGKILL` (`F1`, `F2`), a dos nodos
  a la vez (`F2`) o a los cinco y los relanzan (`F15`), y comprueban con el
  `applied.ndjson` de cada nodo que ningún comando confirmado se pierde, que
  ninguno se aplica dos veces y que ningún índice tiene comandos distintos en
  dos nodos (`AI-06`, `I-03`). También, que un directorio vacío sin `--init`
  no arranca. Compilan `bitacorad` al empezar, con `-race` si la prueba lo
  usa, y no necesitan red externa.
- `partition_test.go`: la líder de una partición queda en minoría por un corte de
  red, con clientes a los dos lados (`F5`), y la red sana (`F7`). Solo la mayoría
  confirma, y al sanar no falta nada de lo confirmado (`I-03`, `I-04`). La
  antigua líder borra lo que escribió sola y acaba con el mismo log (`AI-05`).
- `truncation_test.go`: una líder escribe lotes que nadie copia, muere y se
  reinicia con otra ya elegida (`F2`). Los borra y acaba con el mismo log que la
  nueva (`I-01`, `I-04`, `AI-05`).
- `groups_test.go`: grupos de consumidores contra cinco nodos. Un consumidor que
  muere en silencio, el controlador parado, y consumidores que entran, salen y
  mueren sin parar mientras muere el controlador (`F18`): ninguna partición la
  usan dos consumidores vivos y ningún progreso confirmado se pierde (`I-06`,
  `I-07`). La última escribe su historial y lo juzga el Checker.
- `exp005_test.go`: el arnés de `EXP-005`; solo se ejecuta con
  `BITACORA_EXP005_OUT`.
- `exp039_test.go`: el arnés de `EXP-039` (`F21`, réplica de una escritura
  autenticada capturada, con identidad de productor y sin ella); solo se
  ejecuta con `BITACORA_EXP039_OUT`, y `BITACORA_EXP039_ROUNDS` fija las rondas
  (20 por defecto).

`BITACORA_FAULTS_DATA` sitúa los directorios de los nodos en otra carpeta; el
temporal de la prueba puede estar en memoria, donde `fsync` no escribe en
ningún disco.
