# internal/coordinator

Coordinador de los grupos de consumidores. Actúa en el controlador activo:

- `Heartbeat`: entrar, latir y salir. Aplica las reglas de `internal/group` y
  guarda el resultado en los metadatos solo si cambia.
- `CommitOffsets`, `CommittedOffsets` y `ResetOffsets`: el progreso del grupo.
- `Run`: expulsa a quien deja de latir o no deja a tiempo una partición.

Cada cambio de membresía lleva la revisión del grupo sobre la que se decidió, y
la máquina de estados lo rechaza si ya no es la actual. Los plazos están solo en
memoria: un controlador nuevo concede a cada miembro una sesión completa. El
razonamiento está en
[ADR-016](../../docs/decisions/ADR-016-coordinador-en-el-controlador.md).
