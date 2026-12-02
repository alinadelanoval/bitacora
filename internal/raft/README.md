# internal/raft

Consenso del grupo de metadatos, implementado sin bibliotecas de consenso. El
paquete trata las entradas del log como comandos opacos: el grupo de metadatos
le entrega comandos y recibe los confirmados.

## Alcance actual: elección de líder


- `vote.go`: decisión de las peticiones de voto (un voto como máximo por
  término, solo para candidatos con el log al menos tan actualizado) y del
  pre-voto (antes de incrementar su término, un nodo pregunta si le votarían).
  Son funciones sin E/S.
- `state.go`: término actual y voto en un archivo JSON con versión, sustituido
  de forma atómica antes de responder o de enviar.
- `node.go`: el nodo. Una única goroutine posee su estado y atiende los
  mensajes de uno en uno; ejecuta los papeles de seguidor, candidato y líder
  con plazos de elección aleatorios y latidos.
- `transport.go`, `memtransport.go`: la interfaz de envío, sin reintentos
  propios, y una red en memoria para pruebas que retrasa, pierde y parte la
  red.

Decisiones en [ADR-004](../../docs/decisions/ADR-004-raft-propio-para-los-metadatos.md)
y [ADR-005](../../docs/decisions/ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md).

## Fuera de alcance por ahora

Replicación y persistencia del log, comprobación de quórum del líder,
instantáneas y cambios de configuración.
