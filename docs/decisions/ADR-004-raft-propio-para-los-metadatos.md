# ADR-004: Raft propio para el grupo de metadatos

- **Estado:** aceptada
- **Fecha:** 2026-12-02
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** AI-06, BIT-03, BIT-04, BIT-40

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
- **Log:** interfaz `logStore` con seis operaciones (último índice y término,
  término de una entrada, leer un tramo, añadir y truncar un sufijo); de
  momento, una implementación en memoria.
- **Replicación:** el latido es un `AppendEntries` sin entradas. El líder
  envía en cada latido y en cuanto recibe una propuesta, hasta 64 entradas y
  1 MiB por mensaje, con un solo envío sin responder por seguidor; las entradas que
  llegan mientras tanto van en el siguiente. `nextIndex` y `matchIndex` los
  lleva la goroutine que posee el estado. Un rechazo incluye el último índice
  del seguidor, y el líder reintenta desde ahí sin esperar al siguiente
  latido.
- **Tamaño de los envíos:** gRPC rechaza un mensaje de más de 4 MiB, y un
  seguidor que rechaza un envío lo recibe igual en el siguiente. El líder
  corta cada envío en 1 MiB, y `Propose` rechaza con `ErrCommandTooLarge`,
  sin escribirlo, un comando que no cabe.
- **Confirmación:** un índice se confirma si una mayoría lo tiene y su entrada
  es del término actual. Cada líder añade una entrada vacía al empezar su
  término, de modo que las entradas heredadas se confirman sin esperar a una
  propuesta.
- **Aplicación:** una goroutine aparte, el aplicador, entrega las entradas
  confirmadas a la `FSM` una vez y en orden. La goroutine del nodo le pasa el
  trabajo por una cola protegida con un mutex y un aviso por un canal de un
  hueco, y nunca le espera: una `FSM` lenta no retrasa latidos ni votos.
- **Interfaz con el grupo de metadatos:** `Propose(ctx, cmd)` espera al
  resultado de la `FSM`. En un seguidor devuelve `NotLeaderError` con el líder
  conocido, sin tocar el log. Si el nodo deja de ser líder, se detiene o vence
  `ctx` después de añadir el comando y antes de aplicarlo, devuelve
  `ErrResultUnknown`: el comando puede acabar aplicado o descartado. Los
  cambios de liderazgo se avisan por un canal que conserva solo el último
  aviso sin leer, con su término.
- **Comprobación de quórum:** el líder anota la hora de la última respuesta
  de cada seguidor y, si pasa un plazo de elección sin respuesta de una
  mayoría, pasa a seguidor del mismo término y responde `ErrResultUnknown` a
  las propuestas pendientes.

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
- Un líder aislado deja de serlo tras un plazo de elección sin respuesta de
  una mayoría. Lo mide con su propio reloj: durante unos milisegundos puede
  coexistir con un líder nuevo de un término mayor. No confirma nada en ese
  tiempo, pero no sirve para lecturas que deban ser actuales.
- `ErrResultUnknown` traslada al grupo de metadatos la ambigüedad de un
  comando cuyo líder cae: reintentar sin más podría aplicarlo dos veces, por
  lo que los comandos necesitan un identificador para descartar duplicados.
- Mientras el log viva en memoria, un nodo reiniciado conserva su término y
  su voto pero pierde el log, lo que no es seguro. La persistencia del log
  debe llegar antes de que el grupo funcione fuera de las pruebas. La fija
  [ADR-006](ADR-006-recuperacion-del-log-de-metadatos.md).
- Sin cambios de configuración: el grupo es fijo y se define al arrancar.
- Si cambiara la restricción sobre dependencias, una biblioteca madura
  reduciría el riesgo.

## Verificación

- Pruebas de `internal/raft` con `-race`: reglas del voto y del pre-voto, voto
  persistido tras reinicio, cinco nodos en memoria (arranque, líder aislado y
  detenido, voto dividido, red con pérdidas, seguidor que vuelve con y sin
  pre-voto) y un observador que falla si hay dos líderes en un término.
- Pruebas de replicación con `-race`: reglas del receptor con seis logs
  divergentes, regla de confirmación, 100 comandos concurrentes, tres nodos
  aislados, seguidor atrasado, sufijo en conflicto, líder en la minoría,
  líder detenido con carga y máquina de estados lenta. Un segundo observador
  falla si dos nodos aplican comandos distintos en el mismo índice. La tabla
  de invariantes por escenario está en
  [`internal/raft/README.md`](../../internal/raft/README.md#invariantes-por-escenario).
- [EXP-004](../../evidence/phase-2-native/EXP-004-raft-election/record.md):
  tiempos de elección y efecto del pre-voto.

## Trazabilidad

BIT-03 (#20), BIT-04 (#40); AI-06 en [`architecture.md`](../architecture.md#propiedades-de-arquitectura);
[`internal/raft`](../../internal/raft/README.md).
