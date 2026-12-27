# ADR-016: los grupos los coordina el controlador activo

- **Estado:** propuesta
- **Fecha:** 2026-12-21
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-06, RF-07; I-06, I-07; BIT-70

## Contexto

[ADR-002](ADR-002-reconciliacion-incremental-de-grupos.md) fija las reglas del
reparto de un grupo y exige que la asignación actual de cada miembro sobreviva a
un reinicio del coordinador. Falta decidir qué nodo coordina, dónde se guardan
el estado y el progreso confirmado, y cómo llega a ese nodo un cliente que solo
conoce la dirección de otro.

## Decisión

1. **Coordina el controlador activo**, y todos los grupos tienen el mismo
   coordinador.
2. **El estado se guarda en los metadatos replicados.** `GroupChange` lleva la
   membresía completa que resulta de aplicar las reglas; `CommitOffsets` y
   `ResetOffsets`, solo el progreso. Cada comando lleva la revisión del grupo
   sobre la que se decidió, y la máquina de estados lo rechaza si ya no es la
   actual: quien lo propuso vuelve a decidir con el estado nuevo.
3. **Los latidos no se replican.** Solo se escribe lo que cambia el grupo. El
   momento del último latido está en la memoria del controlador, y uno nuevo
   concede a cada miembro un plazo de sesión completo.
4. **Cualquier nodo atiende a los clientes** y reenvía la petición al
   controlador por el servicio interno `GroupCoordinator`, que solo admite el
   token de clúster. Repite los
   intentos fallidos durante 10 s como máximo, porque las cuatro operaciones se
   pueden repetir.

## Alternativas consideradas

- **Un coordinador por grupo, elegido por hash** entre los nodos, con el
  progreso en un tema interno. Reparte la carga y no hace crecer el log de
  metadatos, pero necesita un segundo mecanismo de conmutación, con su época y
  su recuperación, sobre un tema que a su vez depende de los metadatos. Es
  preferible cuando las confirmaciones por segundo saturan al controlador.
- **Replicar también los latidos.** El controlador nuevo sabría cuándo latió
  cada miembro, a cambio de una escritura en la mayoría por miembro y latido.
  Solo evita que un miembro ya caído conserve sus particiones un plazo más tras
  un cambio de controlador.
- **Que las reglas se ejecuten en la máquina de estados**, con comandos como
  «entra c1». No haría falta la revisión, pero cambiar las reglas cambiaría el
  resultado de releer las entradas antiguas del log. Con el estado resultante en
  la entrada, releerla da siempre lo mismo.
- **Responder `NOT_CONTROLLER` al cliente** con la dirección del controlador. El
  contrato no incluye ese código en las operaciones de grupo.
- **Reenviar al servicio público `Groups` del controlador**, sin un servicio
  interno. Evita cuatro mensajes, pero obliga a que el token de clúster sirva
  para la API pública, y los dos ámbitos dejarían de estar separados.

## Consecuencias y límites

- Una confirmación vuelve al cliente cuando la tiene una mayoría de los nodos, y
  no se pierde con la caída de una minoría.
- Un controlador aislado no puede cambiar ningún grupo. Puede contestar con el
  estado que tenía a un latido que no cambia nada, hasta que se retira por falta
  de contacto con la mayoría, en menos de 1 s; el controlador nuevo no expulsa a
  nadie antes de los 10 s de sesión, de modo que esa respuesta no crea un segundo
  dueño.
- Una pausa del consumidor mayor que la sesión sí puede dejarlo procesando una
  partición que ya es de otro. Sus confirmaciones se rechazan; la entrega sigue
  siendo al menos una vez.
- Cada confirmación que avanza añade una entrada al log de metadatos, que no se
  compacta: al arrancar, un nodo las relee todas. Con 100 000 confirmaciones de
  dos particiones, el archivo ocupa 20 MB y releerlo tarda 0,6 s en el equipo de
  desarrollo.
- Un miembro que cae a la vez que el controlador tarda un plazo de sesión más en
  salir.
- Si un reintento de `ResetGroupOffsets` llega después de que un miembro haya
  entrado, confirmado y salido, repite la posición pedida.

## Verificación

- `internal/group`: 200 historias al azar de entradas, salidas y latidos con
  respuestas perdidas, con el invariante comprobado tras cada paso.
- `internal/coordinator`: sesiones, plazo de reequilibrio, controlador nuevo y
  confirmación que se cruza con una salida.
- `contracttest/groups_test.go` contra cinco nodos, y `tests/faults` con un
  consumidor y un controlador que caen.

## Trazabilidad

`internal/group`, `internal/coordinator`, `internal/metadata/group.go`,
`internal/server/groups.go`; [`contract.md`](../contract.md#grupos-de-consumidores).
