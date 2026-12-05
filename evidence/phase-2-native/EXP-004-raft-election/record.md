# EXP-004: elección de líder del Raft propio

- **Fase / implementación:** Go (`internal/raft`)
- **Issue y requisitos:** BIT-03 (#20); RNF de disponibilidad del grupo de metadatos
- **Propiedades que pone a prueba:** `AI-06` (un solo líder por término, base de
  la seguridad del grupo de metadatos)
- **Commit / versión:** código `f949e89`; predicción `7088f29`; ejecutado el 2026-12-02 con Go 1.26.10 (linux/amd64)
- **Escenario (ID) y workload:** arranque, caída del líder (`F1`) y
  aislamiento y reconexión de un seguidor; sin carga de datos
- **Afirmación bajo prueba:** con cinco nodos, plazo de elección en
  [500 ms, 1000 ms) y latido cada 50 ms, el grupo elige líder en menos de 2 s
  al arrancar y tras perder al líder; con pre-voto, un seguidor que vuelve tras
  quedar aislado no cambia ni el líder ni el término.

## Predicción (escrita antes de ejecutar)

- **Fecha y commit de la predicción:** 2026-12-02, `7088f29`.
- La herramienta se probó antes con 2 repeticiones en una carpeta temporal para
  comprobar que funciona; esa ejecución no forma parte de la evidencia.

1. **Arranque.** Gana normalmente el primer nodo cuyo plazo vence: el mínimo de
   cinco plazos uniformes en [500, 1000) ms tiene media 500 + 500/6 ≈ 583 ms. A
   eso se suman una ronda de pre-voto y otra de voto, unos 10–20 ms con 1–5 ms
   por mensaje. Mediana prevista entre 550 y 700 ms; percentil 95 por debajo de
   1,2 s (un voto dividido añade otro plazo). Ninguna repetición por encima de
   2 s.
2. **Caída del líder.** El último latido llegó como mucho 50 ms antes de la
   caída, así que el primer plazo vence entre 450 y 1000 ms después; con cuatro
   nodos, el mínimo tiene media ≈ 600 ms. Mediana prevista entre 500 y 700 ms;
   percentil 95 por debajo de 1,2 s; ninguna por encima de 2 s.
3. **Reconexión con pre-voto.** El seguidor aislado no obtiene mayoría en el
   pre-voto, así que no incrementa su término. Al volver, recibe los latidos
   del líder: 0 cambios de líder y 0 subidas de término en las 30 repeticiones.
4. **Reconexión sin pre-voto.** Aislado 3 s, el seguidor se presenta cada
   500–1000 ms: su término sube unas 4 veces. Al volver, su petición de voto
   con término mayor hace que todos lo adopten y el líder se retire: subida de
   término en las 30 repeticiones. El líder cambia en una parte de ellas: como
   los logs están vacíos en esta versión, el nodo que vuelve puede ganar.

## Configuración y procedimiento

- **Entorno, versiones y nodos:** un proceso, cinco nodos en memoria, Go
  1.26.10, `-race` desactivado.
- **Configuración:** [`config.yaml`](config.yaml).
- **Disparador del fallo:** `Node.Stop` del líder (caída) y
  `MemNetwork.Isolate` / `Heal` (aislamiento).
- **Comando de reproducción:**
  `go run ./tools/raftexp -out evidence/phase-2-native/EXP-004-raft-election -runs 30`

## Evidencia

- `runs.ndjson`: una línea por repetición.
- `summary.json`: mínimo, mediana, percentil 95 y máximo por escenario, y
  conteos de cambios de líder y de término.

## Resultado

- **Resultado observado** (`summary.json`, 30 repeticiones por escenario, ninguna fuera de plazo):

| Escenario | Mínimo | Mediana | Percentil 95 | Máximo | Otros |
|---|---|---|---|---|---|
| Arranque | 525 ms | 618 ms | 723 ms | 728 ms | Líder en el término 1 en las 30 |
| Caída del líder | 534 ms | 616 ms | 824 ms | 1245 ms | Término 2 en 29; término 3 en 1 |
| Reconexión con pre-voto | — | — | — | — | 0 cambios de líder, 0 subidas de término |
| Reconexión sin pre-voto | — | — | — | — | 27 cambios de líder; subida de término en las 30, de 4 o 5 |

- **Propiedades:** `AI-06` `verified` en lo que este experimento observa: ninguna repetición terminó sin un único líder reconocido por todos. La comprobación continua de dos líderes en un término está en las pruebas de `internal/raft`, no en esta herramienta.
- **Diferencias con la predicción:**
  - Arranque y caída: dentro de lo previsto. Ninguna repetición supera los 2 s. El máximo de la caída (1245 ms, término 3) corresponde a una segunda ronda: una elección o un pre-voto sin mayoría y otro plazo.
  - Reconexión sin pre-voto: el líder cambió en 27 de 30, más de lo que sugería «una parte». El nodo que vuelve envía su petición de voto con el término más alto y, con los logs vacíos, su log está tan actualizado como el de cualquiera, así que casi siempre gana.

## Conclusión e incertidumbre

- **Conclusión:** con cinco nodos, plazo en [500, 1000) ms y latido de 50 ms, el grupo elige líder en unos 620 ms de mediana al arrancar y tras perder al líder, siempre por debajo de 2 s en estas 60 repeticiones. El pre-voto evita por completo la elección inútil al reconectar un seguidor aislado; sin él, se produce siempre.
- **Límites:**
  - Red en memoria en un solo proceso: sin E/S de red real ni procesos separados.
  - `fsync` del estado en el disco local; su coste real se medirá con el nodo completo.
  - Logs vacíos: la regla del log más actualizado se comprueba en las pruebas unitarias, no aquí. Con logs reales, el nodo que vuelve sin pre-voto no podría ganar si le faltan entradas, pero seguiría forzando la elección.
  - 30 repeticiones: el percentil 95 es orientativo.
- **Incertidumbre restante:** el tiempo con gRPC y procesos separados, y con un líder colgado en vez de detenido.
- **Acciones:** repetir con el nodo completo sobre gRPC (BIT-40).
