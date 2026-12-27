# ADR-014: elección de líder y salida del ISR al cercar un nodo

- **Estado:** propuesta
- **Fecha:** 2026-12-21
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-05, RNF-02, I-03, I-04, AI-01, AI-02, BIT-63

## Contexto

El controlador cerca a un nodo que pasa 6 s sin enviar heartbeats (ADR-007),
pero las particiones que lideraba seguían con él como líder hasta que un
operador lo cambiaba. Además, una réplica cercada seguía en el ISR, y desde el
ADR-013 una réplica del ISR que no copia detiene todas las confirmaciones.

Un nodo no puede distinguir si otro ha caído o solo tarda en responder. Hay que
decidir quién sustituye al líder, qué impide que el anterior siga confirmando y
qué ocurre si el controlador cae a mitad del cambio.

## Decisión

1. **Regla.** Tras cada revisión de sesiones, el controlador recorre la imagen
   de metadatos y propone un comando por cada partición que dependa de un nodo
   cercado:

   | Situación | Comando |
   |---|---|
   | Líder cercado, o partición sin líder, y alguna réplica del ISR disponible | `LeaderChange` a la primera, en el orden de asignación; el ISR pasa a ser las disponibles y la época de líder sube en uno |
   | Líder disponible y una seguidora del ISR cercada | `IsrChange` sin ella; el líder y su época no cambian |
   | Ninguna réplica del ISR disponible | `LeaderChange` sin líder, con el mismo ISR |

2. **Se decide con la imagen, no con el suceso.** El controlador no recuerda a
   quién acaba de cercar: mira qué particiones están mal. Un controlador nuevo
   termina así lo que el anterior dejó a medias, y una partición sin líder lo
   recupera cuando vuelve una réplica de su ISR.
3. **Épocas en los comandos.** `LeaderChange` trae la época de líder sobre la
   que se decidió, e `IsrChange`, además, la de partición. Si ya no son las
   actuales, la máquina de estados los rechaza.
4. **`LeaderChange` nunca amplía el ISR.** Una réplica que salió de él puede no
   tener todo lo confirmado. Un cambio decidido antes de su salida la
   devolvería, o la nombraría líder. Al ISR solo se vuelve con `IsrChange`, y un
   nodo cercado no puede entrar.
5. **El nodo que vuelve no desplaza a la líder actual.** Entra como seguidora,
   fuera del ISR. Si la partición sigue sin líder, porque no quedaba disponible
   ninguna réplica de su ISR, la lidera la primera del ISR que vuelva, aunque
   sea la antigua líder: solo las del ISR tienen con seguridad todo lo
   confirmado.

## Alternativas consideradas

- **Actuar al cercar,** proponiendo los cambios de las particiones del nodo en
  ese momento: si el controlador cae después de cercar y antes de terminar,
  nadie los completa, porque el siguiente ya ve el nodo cercado.
- **Un solo comando con todos los cambios de un nodo:** es atómico, pero nada
  exige que dos particiones cambien a la vez, y un rechazo afectaría a todas.
- **Que cada partición elija a su líder** entre sus réplicas: exige un consenso
  por partición, con mayoría de réplicas, cuando el grupo de metadatos ya da
  uno.
- **Elegir a una réplica fuera del ISR** si no queda otra: recupera la
  disponibilidad y pierde registros confirmados.
- **Reducir el ISR con `LeaderChange` al mismo líder:** no necesita otro
  comando, pero sube la época y obliga a la líder a dejar sin respuesta las
  escrituras que estaban esperando.

## Consecuencias y límites

- La partición no acepta escrituras confirmadas desde que cae el líder hasta
  que caduca su sesión (6 s), se revisa (0,5 s) y se aplica el cambio. Si el
  controlador cae a la vez, se suma la elección en el grupo de metadatos y el
  periodo de gracia empieza de nuevo.
- El líder anterior, si sigue vivo, no se entera de inmediato. No puede
  confirmar con `ACKS_ALL`, porque las seguidoras copian ya del nuevo; puede
  servir lecturas de lo que ya estaba confirmado.
- Todavía nada devuelve al ISR una réplica que vuelve: el ISR solo se reduce, y
  tras varias caídas distintas `ACKS_ALL` puede quedar rechazado con
  `NOT_ENOUGH_REPLICAS`.
- Si la réplica elegida tiene menos registros sin confirmar que otra del ISR,
  esta pide desde más allá del log de la líder y no avanza. Lo resuelve el
  truncamiento por época.
- Los cambios se proponen de uno en uno.

## Verificación

- `TestRepairPartition_Cases`: la tabla anterior y sus combinaciones.
- `TestFSMApply_LeaderChangeDecidedOnAnOldISR_Rejected` y
  `TestFSMApply_ISRChangeInvalid_Rejected`.
- `TestControllerRun_LeaderStopsHeartbeats_NextInISRLeadsAndOldOneDoesNotReturn` y
  `TestControllerRun_FencedLeaderLeftByAnotherController_Repaired`.
- `TestFailoverProcesses_LeaderKilledWhileProducing_NothingConfirmedIsLost`:
  con cinco procesos y tres réplicas, se mata a la líder con escrituras
  `ACKS_ALL`. El 21/12/2026, en local, la primera escritura confirmada llegó a
  los 7,3 s; a los 8,2 s cuando la líder era también el controlador. Los 72
  lotes confirmados de cada caso seguían en su offset.
- `TestFailoverProcesses_FollowerKilled_WritesResumeWithTwoReplicas`: 7,0 s.

## Trazabilidad

- Código: `internal/controller/repair.go`, `internal/metadata/command.go`,
  `internal/metadata/fsm.go`.
- Decisiones relacionadas: ADR-007 (sesiones), ADR-008 (orden de las réplicas),
  ADR-013 (confirmación).
