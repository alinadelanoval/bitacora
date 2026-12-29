# internal/raft

Consenso del grupo de metadatos, implementado sin bibliotecas de consenso. El
paquete trata las entradas del log como comandos opacos: el grupo de metadatos
le entrega comandos con `Propose` y una máquina de estados (`FSM`) los ejecuta
cuando están confirmados.

## Alcance actual: elección, replicación y confirmación

- `vote.go`: decisión de las peticiones de voto (un voto como máximo por
  término, solo para candidatos con el log al menos tan actualizado) y del
  pre-voto (antes de incrementar su término, un nodo pregunta si le
  votarían). Son funciones sin E/S.
- `state.go`: término actual y voto en un archivo JSON con versión, sustituido
  de forma atómica antes de responder o de enviar.
- `log.go`: la entrada del log y la interfaz `logStore` con las seis
  operaciones que usa el algoritmo; `memLogStore` la implementa en memoria.
- `filelog.go`: `FileLog`, el log en disco. Un único archivo de solo añadir
  con un byte de versión y un registro por entrada (longitud, CRC-32C,
  índice, término, tipo y comando). Cada `Append` escribe el lote de una vez
  y sincroniza antes de volver; `TruncateFrom` recorta el archivo y
  sincroniza. Al abrir, una cola incompleta o rellena de ceros se recorta, y
  cualquier otro registro inválido impide abrir el log (`ErrCorrupt`). Tras un
  error de escritura, el log rechaza todo cambio posterior.
- `grpctransport.go` y `grpcserver.go`: el transporte de red, sobre el
  servicio interno `bitacora.raft.v1.Raft` (`proto/bitacora/raft/v1`), que no
  forma parte del contrato público. `GRPCTransport` cumple `Transport` con una
  conexión por par, sin reintentos configurables, sin configuración de
  servicio del resolvedor, sin esperar a que la conexión esté lista y con cada
  dirección usada tal cual; un fallo de red es `ErrUnreachable` y un plazo
  vencido, el error de `ctx`. `GRPCServer` traduce cada petición al `Handler`
  y `Propose` al nodo, con `NOT_LEADER` y `RESULT_UNKNOWN` como estados de la
  respuesta.
- `identity.go`: `node.json` con el nodo y el grupo de cada directorio. Solo se
  crea con una inicialización explícita y nunca sobre un estado existente; sin
  él, o con otra identidad, el nodo no arranca (ADR-006).
- `replication.go`: las reglas de la replicación sin E/S de red: qué hace el
  receptor de un `AppendEntries` (comprobar la entrada anterior, borrar el
  sufijo en conflicto, añadir y subir el índice confirmado), desde dónde
  reintenta el líder tras un rechazo y qué índice confirma el líder (mayoría y
  término actual).
- `node.go`: el nodo. Una única goroutine posee su estado y atiende los
  mensajes de uno en uno; ejecuta los papeles de seguidor, candidato y líder.
  Si no puede escribir su log o su estado, se detiene: el mensaje en curso
  recibe el error, `Done` se cierra y `Err` devuelve `ErrStorage`.
- `leader.go`: el papel de líder. Añade una entrada vacía al empezar su
  término, envía `AppendEntries` a cada seguidor en cada latido y en cuanto hay
  entradas nuevas, con un solo envío sin responder por seguidor, y se retira
  si pasa un plazo de elección sin respuesta de una mayoría.
- `apply.go`: el aplicador, una goroutine aparte que entrega a la `FSM` las
  entradas confirmadas, una vez y en orden de índice. La goroutine del nodo le
  pasa el trabajo por una cola con aviso y nunca le espera.
- `propose.go`: `Propose`, que espera al resultado de la `FSM`;
  `NotLeaderError` con el líder conocido; `ErrResultUnknown` cuando el nodo
  deja de ser líder antes de aplicar; y el canal de avisos de liderazgo.
- `transport.go`, `memtransport.go`: la interfaz de envío, sin reintentos
  propios, y una red en memoria para pruebas que retrasa, pierde y parte la
  red.

Decisiones en [ADR-004](../../docs/decisions/ADR-004-raft-propio-para-los-metadatos.md)
y [ADR-005](../../docs/decisions/ADR-005-cinco-nodos-en-el-grupo-de-metadatos.md).

## Invariantes por escenario

Todas las pruebas de grupo usan cinco nodos sobre la red en memoria (retraso
de 1 a 5 ms por mensaje), plazo de elección de 100 ms y latido cada 10 ms, y
se ejecutan con `-race`. En todas, dos observadores fallan en el momento en
que ven dos líderes en un mismo término, o dos nodos que aplican comandos
distintos en el mismo índice, o un nodo que aplica un índice dos veces o
fuera de orden.

| Escenario | Prueba | Seguridad | Progreso |
|---|---|---|---|
| 100 comandos concurrentes | `TestCluster_HundredConcurrentCommands_AllNodesApplyOnceInSameOrder` | Los cinco aplican la misma secuencia, cada comando una vez | Los 100 se confirman y se aplican en todos |
| Tres nodos aislados | `TestCluster_ThreeNodesIsolated_CommitsNothingNew` | Ningún nodo sube su índice confirmado | `Propose` devuelve `ErrResultUnknown`, no se queda esperando |
| Seguidor atrasado | `TestCluster_LaggingFollower_CatchesUpWithLeaderLog` | El seguidor aplica la misma secuencia que el líder | Se pone al día en varios envíos de 8 entradas |
| Seguidor atrasado con entradas grandes, por gRPC | `TestGRPC_FollowerMissedLargeEntries_CatchesUp` | — | 64 entradas de 100 KiB, 6,4 MiB en total, llegan en envíos de 1 MiB como máximo; gRPC rechaza un mensaje de más de 4 MiB |
| Comando que no cabe en un mensaje | `TestGRPC_CommandTooLarge_RejectedAndLeaderKept` | El comando no llega a ningún log | `Propose` devuelve `ErrCommandTooLarge`; el líder y su término no cambian |
| Sufijo sin confirmar en conflicto | `TestCluster_OldLeaderWithUncommittedSuffix_ReplacedByNewLeaderLog` | Las entradas del líder aislado no se aplican en ningún nodo; su log pasa a ser el del líder nuevo | Las propuestas al líder aislado devuelven `ErrResultUnknown` |
| Líder en la minoría de una partición | `TestCluster_LeaderInMinority_StepsDownAfterElectionTimeout`, `TestCluster_PartitionHealed_MajorityCommitsKept` | La minoría no confirma nada; tras reparar, todos aplican lo confirmado por la mayoría | El líder de la minoría se retira en un plazo de elección (unos 105 ms medidos) y la mayoría elige otro |
| Entradas de un término anterior | `TestCommitIndexFor_MajorityAndTermRule`, `TestCluster_NewLeader_CommitsNoopOnAllNodes` | Una entrada de un término anterior en mayoría no se confirma por recuento | La entrada vacía del nuevo líder se confirma sin propuestas |
| Líder detenido con carga | `TestCluster_LeaderStoppedUnderLoad_NoCommittedCommandLost` | Todo comando confirmado está en lo aplicado tras el cambio de líder | Las propuestas en vuelo devuelven su resultado o `ErrResultUnknown`, nunca un rechazo |
| Máquina de estados lenta | `TestCluster_SlowStateMachine_LeaderKeepsTerm` | — | Con cada `Apply` más lento que el plazo de elección, el líder y su término no cambian |
| Logs divergentes | `TestAcceptEntries_DivergentFollowers_EndWithLeaderLog` | Seis seguidores con entradas de menos, de más o en conflicto acaban con el log del líder | Un seguidor atrasado se repara en dos envíos |

## Fuera de alcance por ahora

Instantáneas y cambios de configuración. El proceso que une log en disco,
identidad y transporte gRPC es `cmd/bitacorad`, y sus pruebas con procesos
reales están en `tests/faults/`. `NewNode` usa un
log en memoria salvo con `WithLog`; un nodo con log en memoria no debe
reiniciarse con su estado de voto y sin su log.
