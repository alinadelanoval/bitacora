# ADR-004: Raft propio para el grupo de metadatos

- **Estado:** propuesta
- **Fecha:** 2026-12-02
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** AI-06, BIT-03, BIT-40

## Contexto

El plano de control necesita un estado de metadatos (nodos, temas,
particiones, líderes y épocas) que no diverja entre nodos y que siga
disponible si cae una minoría. Esto exige consenso: elección de un líder,
replicación de un log de cambios y confirmación por mayoría.

El proyecto no puede delegar en una dependencia ninguna operación distribuida:
elección, replicación, confirmación, detección de fallos y conmutación deben
ser código propio. Se admiten bibliotecas de RPC, serialización y E/S local.

## Decisión

El grupo de metadatos usa una implementación propia de Raft en
`internal/raft`, con pre-voto. El paquete no conoce el significado de las
entradas: el grupo de metadatos le entrega comandos y aplica los confirmados.

- **Concurrencia:** una única goroutine posee el estado del algoritmo. Los
  mensajes recibidos le llegan por un canal y se atienden de uno en uno; las
  reglas de decisión son funciones sin E/S.
- **Estado persistente:** el término actual y el voto se guardan en un archivo
  JSON con versión, sustituido de forma atómica (temporal, `fsync`,
  renombrado y `fsync` del directorio) antes de responder o de enviar.
- **Pre-voto:** antes de incrementar su término, un nodo pregunta si le
  votarían. Se concede solo si el log del candidato está al menos tan
  actualizado y no se ha oído al líder durante el plazo de elección mínimo.
- **Plazos:** elección uniforme en [500 ms, 1000 ms) y latido cada 50 ms,
  configurables.
- **Transporte:** interfaz `Transport` sin reintentos propios; en las pruebas,
  una red en memoria que retrasa, pierde y particiona mensajes.

La implementación se construye en tres pasos: elección de líder (BIT-03),
replicación del log y persistencia del log.

## Alternativas consideradas

- **Biblioteca de Raft (`hashicorp/raft`, `etcd/raft`).** Implementaciones
  maduras y probadas, pero delegarían en una dependencia la elección, la
  replicación y la confirmación, que deben ser propias.
- **Servicio externo de coordinación (etcd, ZooKeeper).** Añade un sistema que
  operar y también delega el consenso.
- **Un controlador único sin consenso**, como en el prototipo. No tolera la
  caída del controlador sin intervención externa.

## Consecuencias y límites

- La seguridad del grupo de metadatos (un líder por término, logs que no
  divergen) deja de heredarse de una biblioteca: debe comprobarse con pruebas
  y experimentos propios.
- Sin comprobación de quórum, un líder aislado sigue considerándose líder de
  su término hasta que ve uno mayor. No puede confirmar nada sin mayoría, pero
  responderá como líder a quien lo alcance. Se revisará al implementar la
  replicación y las lecturas de metadatos.
- Sin cambios de configuración: el grupo es fijo y se define al arrancar.
- Si cambiara la restricción sobre dependencias, una biblioteca madura
  reduciría el riesgo.

## Verificación

- Pruebas de `internal/raft` con `-race`: reglas del voto y del pre-voto, voto
  persistido tras reinicio, cinco nodos en memoria (arranque, líder aislado y
  detenido, voto dividido, red con pérdidas, seguidor que vuelve con y sin
  pre-voto) y un observador que falla si hay dos líderes en un término.
- [EXP-004](../../evidence/phase-2-native/EXP-004-raft-election/record.md):
  tiempos de elección y efecto del pre-voto.

## Trazabilidad

BIT-03 (#20); AI-06 en [`architecture.md`](../architecture.md#propiedades-de-arquitectura);
[`internal/raft`](../../internal/raft/README.md).
