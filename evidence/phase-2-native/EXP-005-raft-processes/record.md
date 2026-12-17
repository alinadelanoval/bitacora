# EXP-005: caídas de procesos reales del grupo de metadatos

- **Fase / implementación:** Go (`cmd/bitacorad`, `internal/raft`)
- **Issue y requisitos:** BIT-05 (#41); RF-05, RNF-02
- **Propiedades que pone a prueba:** `AI-06` (el estado confirmado no diverge
  entre nodos) e `I-03` (lo confirmado sobrevive a los fallos declarados)
- **Commit / versión:** código `6b19eef`; predicción `5e003c4`; ejecutado el
  2026-12-14 con Go 1.26.10 (linux/amd64)
- **Escenario (ID) y workload:** `F1` y `F2` (SIGKILL al líder y vuelta sobre
  su directorio) y `F15` (SIGKILL a los cinco y reinicio); comandos
  secuenciales de un solo cliente
- **Afirmación bajo prueba:** con cinco procesos `bitacorad`, el log en disco
  sincronizado antes de responder y de contar, y el transporte gRPC sin
  reintentos, ningún comando confirmado se pierde al matar al líder ni al
  matar y reiniciar los cinco, y el grupo vuelve a confirmar en menos de 2 s.

## Predicción (escrita antes de ejecutar)

- **Fecha:** 2026-12-14.
- El arnés se probó antes con 2 repeticiones en una carpeta temporal: primero
  con los directorios en `/tmp`, que vive en memoria (propuestas de 0,5 ms: el
  `fsync` no llegaba a ningún disco), y después en el disco (unos 3,7 ms por
  propuesta). Esas ejecuciones no forman parte de la evidencia, pero sí han
  informado la predicción 2.

1. **Nada confirmado se pierde.** En las 30 repeticiones, `lost` = 0 y ningún
   índice con comandos distintos: un comando solo se confirma cuando una
   mayoría lo tiene sincronizado en disco, y la mayoría que elige al nuevo
   líder siempre incluye a uno de ellos.
2. **Latencia de cada propuesta en régimen estable.** El líder sincroniza y
   después envía; los seguidores sincronizan en paralelo y responden. Son dos
   `fsync` seguidos (unos 2,5 ms cada uno en este disco) más la red local:
   mediana por repetición entre 3 y 6 ms.
3. **Recuperación tras matar al líder.** El último latido llegó como mucho
   50 ms antes; el primero de los cuatro plazos restantes vence de media a unos
   600 ms. Se suman el pre-voto y el voto (con el `fsync` del término y del
   voto), la entrada vacía del nuevo término y hasta 50 ms de espera del
   cliente: mediana entre 600 y 750 ms, percentil 95 por debajo de 1,2 s y
   ninguna por encima de 2 s.
4. **Recuperación tras matar a los cinco.** El arranque de cada proceso y la
   lectura de un log de unas 25 entradas cuestan milisegundos; domina el
   primer plazo de elección de cinco nodos (media ≈ 583 ms): mediana entre 600
   y 800 ms y ninguna por encima de 2 s.
5. **Resultados desconocidos:** 0. El cliente propone de uno en uno y las
   caídas ocurren entre dos propuestas, así que ningún líder se retira con una
   propuesta en vuelo.

## Configuración y procedimiento

- **Entorno:** una máquina (12 CPU), cinco procesos en `127.0.0.1`, datos en
  btrfs sobre NVMe, sin `-race`.
- **Configuración:** [`config.yaml`](config.yaml).
- **Disparador del fallo:** `SIGKILL` (`os.Process.Kill`) al líder o a los
  cinco procesos.
- **Comando de reproducción:** el de `config.yaml`.

## Evidencia

- `runs.ndjson`: una línea por repetición.
- `summary.json`: por escenario, mínimo, mediana, percentil 95 y máximo de la
  recuperación, mediana de la latencia de propuesta, y totales de comandos
  confirmados, desconocidos y perdidos.

## Resultado

- **Resultado observado** (`summary.json`; 20 repeticiones de `leader_sigkill`
  y 10 de `all_sigkill_restart`, todas completas):

| Escenario | Recuperación: mínimo | Mediana | Percentil 95 | Máximo | Propuesta: mediana | Confirmados | Desconocidos | Perdidos |
|---|---|---|---|---|---|---|---|---|
| SIGKILL al líder | 558 ms | 667 ms | 825 ms | 876 ms | 4,3 ms | 680 | 0 | 0 |
| SIGKILL a los cinco y reinicio | 566 ms | 719 ms | 1027 ms | 1027 ms | 4,4 ms | 240 | 0 | 0 |

- **Propiedades:**
  - `I-03` `verified` en estas 30 repeticiones: los 920 comandos confirmados
    estaban en todos los nodos vivos al final, también tras matar a los cinco.
  - `AI-06` `verified` en lo que se observa: ningún índice con comandos
    distintos en dos nodos y ningún comando aplicado dos veces.
- **Diferencias con la predicción:**
  - Predicciones 1, 3, 4 y 5: dentro de lo previsto. El nuevo líder fue cada
    vez uno distinto de los cinco posibles.
  - Predicción 2 (latencia de propuesta): la mediana, 4,3 ms, está dentro de
    lo previsto, pero el percentil 95 es de unos 56 ms. Las propuestas lentas
    son las primeras de cada repetición, justo después de arrancar o
    reiniciar los procesos. Es un efecto del cliente del arnés: empieza cada
    propuesta por `n1` y, si su conexión gRPC todavía no está lista (se
    intentó antes de que `n1` escuchara y gRPC espera antes de reintentar),
    la llamada falla y el cliente espera 50 ms antes de probar otro nodo. Se
    comprobó fuera de la evidencia con un cliente que empieza por el último
    líder que confirmó: 4 + 2 repeticiones sin ninguna propuesta por encima
    de 20 ms (mediana de unos 4 ms, máximo de unos 7 ms).

## Conclusión e incertidumbre

- **Conclusión:** con cinco procesos reales, el log sincronizado en disco y el
  transporte gRPC, matar al líder o a los cinco no pierde ningún comando
  confirmado, y el grupo vuelve a confirmar en unos 0,7 s de mediana, siempre
  por debajo de 1,1 s en estas repeticiones. Cada comando cuesta unos 4 ms, que
  son dos `fsync` seguidos (el del líder y el de los seguidores) más la red
  local.
- **Límites:**
  - Un solo host: la red es `127.0.0.1` y los cinco procesos comparten el
    disco; con discos separados, los `fsync` de los seguidores no competirían.
  - `SIGKILL` conserva la caché de páginas del sistema operativo: este
    experimento no reproduce un apagón de la máquina, que es lo que exige el
    `fsync`.
  - Un solo cliente secuencial y comandos pequeños; sin carga concurrente.
  - 20 y 10 repeticiones: los percentiles son orientativos.
- **Incertidumbre restante:** la recuperación con carga concurrente y con un
  log largo, y el comportamiento ante un líder colgado en vez de muerto.
- **Acciones:** que el cliente del arnés empiece por el último líder conocido,
  como haría un cliente real, para no mezclar su espera con la del sistema en
  próximos experimentos.
