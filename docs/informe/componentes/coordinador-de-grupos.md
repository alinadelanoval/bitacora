# Coordinador de grupos

## Responsabilidad

Reparte las particiones de los temas de un grupo entre sus miembros, de modo que
cada partición tenga como máximo un lector, y guarda hasta dónde ha confirmado
el grupo en cada partición. Expulsa a los miembros que dejan de latir o que no
sueltan a tiempo una partición. No lee ni escribe registros.

## Ubicación

Paquetes `internal/coordinator` (sesiones, plazos y progreso) e
`internal/group` (las reglas de reparto, funciones puras sin red ni reloj).
Actúa en el controlador activo. Cualquier nodo atiende el servicio público
`Groups` y reenvía la petición al controlador por el servicio interno
`GroupCoordinator`, que solo admite el token de clúster.

## Entradas y salidas

- **Entradas:** `Heartbeat` (entrar con época de miembro 0, latir, salir con
  −1), `CommitOffsets`, `FetchCommittedOffsets` y `ResetGroupOffsets`.
- **Salidas:** en cada latido, la época del miembro, el intervalo de latido, las
  particiones utilizables y las pendientes; los comandos `GroupChange`,
  `CommitOffsets` y `ResetOffsets`.

## Estado

- **Replicado:** la membresía completa de cada grupo, con su revisión, y los
  offsets confirmados.
- **En memoria:** el último latido de cada miembro y los plazos para soltar
  particiones. Un controlador nuevo concede a cada miembro una sesión completa.

## Dependencias y protocolo

Depende del log de metadatos y de que exista un controlador. El reenvío desde
otro nodo repite los intentos fallidos durante 10 s como máximo, porque las
cuatro operaciones se pueden repetir.

## Cómo decide

1. Un miembro entra y las reglas `range` calculan el reparto objetivo.
2. Si una partición objetivo de un miembro la tiene todavía otro, el nuevo la
   recibe como **pendiente** y al anterior se le pide que la suelte.
3. El anterior confirma su progreso y deja de nombrarla en su latido; solo
   entonces pasa a **utilizable** para el nuevo. Ninguna partición está nunca
   en la asignación utilizable de dos miembros.
4. Sin latido en 10 s, o sin soltar en 15 s, el miembro sale y sus particiones
   se reparten.
5. `CommitOffsets` solo se acepta con la época de miembro vigente y para
   particiones asignadas; un offset nunca retrocede salvo con
   `ResetGroupOffsets` y el grupo vacío.

Cada cambio lleva la revisión del grupo sobre la que se decidió y la máquina de
estados lo rechaza si ya no es la actual.

## Por qué este diseño

Coordinar en el controlador reutiliza la elección y la replicación que ya
existen ([ADR-016](../../decisions/ADR-016-coordinador-en-el-controlador.md)).
Un coordinador por grupo, elegido por hash, repartiría la carga, pero
necesitaría un segundo mecanismo de conmutación. El reparto es incremental, sin
detener todo el grupo
([ADR-002](../../decisions/ADR-002-reconciliacion-incremental-de-grupos.md)).
Los latidos no se replican: solo se escribe lo que cambia el grupo. El límite
aceptado es que el log de metadatos crece con cada confirmación.

## Ante un fallo

- **Un consumidor deja de latir:** a los 10 s pierde sus particiones y otro
  miembro sigue desde el último offset confirmado.
- **Cae el controlador:** el nuevo continúa con la misma membresía y la misma
  época; los miembros no notan cambio de reparto.
- **Un miembro con época antigua confirma:** recibe `ILLEGAL_GENERATION` o
  `UNKNOWN_MEMBER`, suelta todo y vuelve a entrar con época 0.
- **El controlador queda aislado:** no puede cambiar ningún grupo, porque no
  confirma en el log; la mayoría elige otro controlador.
