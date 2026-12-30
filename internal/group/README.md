# internal/group

Reglas de los grupos de consumidores, acordes con
[`docs/contract.md`](../../docs/contract.md#grupos-de-consumidores) y
[ADR-002](../../docs/decisions/ADR-002-reconciliacion-incremental-de-grupos.md):

- `assign.go`: el reparto `range`. Los casos de `testdata/range_cases.json` son
  los mismos que comprueba el prototipo.
- `state.go`: la membresía. Entrar, latir y salir devuelven un estado nuevo en
  el que ninguna partición está en la asignación actual de dos miembros.

Son funciones puras. Las sesiones y los plazos los lleva `internal/controller`,
y el estado se guarda en los metadatos replicados (`internal/metadata`).
