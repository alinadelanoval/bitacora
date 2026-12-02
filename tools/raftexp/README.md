# raftexp

Mide la elección de líder de `internal/raft` con cinco nodos sobre la red en
memoria: tiempo hasta el primer líder, tiempo hasta un líder nuevo tras
detener al anterior, y efecto de reconectar un seguidor aislado con y sin
pre-voto.

```sh
go run ./tools/raftexp -out evidence/phase-2-native/EXP-004-raft-election -runs 30
```

Escribe `runs.ndjson` (una línea por repetición) y `summary.json` (mínimo,
mediana, percentil 95 y máximo por escenario). Sale con 1 si alguna
repetición no termina en su plazo.
