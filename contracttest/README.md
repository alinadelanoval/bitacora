# Pruebas de conformidad del contrato

Suite única que comprueba el contrato observable
([`docs/contract.md`](../docs/contract.md)) contra un endpoint gRPC. Se ejecuta
sin cambiar sus expectativas contra el gateway Ray y contra el servidor Go.

- El endpoint se configura con `BITACORA_ENDPOINTS` o el mecanismo acordado.
  Las pruebas se conectan al primero. `Produce`, `Fetch` y `ListOffsets` van
  al líder de la partición si `GetMetadata` anuncia nodos, y al mismo endpoint
  si no los anuncia (ADR-010).
- Cada caso corresponde a una regla aceptada del contrato; no se convierten
  preguntas abiertas en aserciones hasta decidir su semántica.
- Una diferencia entre implementaciones se corrige o se registra con su alcance
  y justificación. No se relaja una prueba para ocultarla.
- Los casos de operaciones de usuario sobre un endpoint viven aquí, no en
  `tests/`.

## Ejecución

```sh
make contract                                        # contra el gateway del prototipo Ray
make contract-native                                 # contra cinco procesos bitacorad
make contract-native-auth                            # los mismos, con autenticación y el perfil completo
BITACORA_ENDPOINTS=127.0.0.1:9091 BITACORA_PROFILE=basic go test -count=1 ./contracttest/
```

`make contract-native` compila `bitacorad`, arranca cinco nodos en puertos
libres con carpetas temporales y sin autenticación, espera a que los cinco se
registren, ejecuta la suite contra el primero y los detiene. Todas las pruebas
deben pasar, salvo las del perfil completo, que salen como «no aplica».

Después de crear un tema, cada prueba espera a que todas sus particiones
respondan en su líder: en la versión nativa el líder abre la réplica un momento
después de que `CreateTopic` responda (contrato, «Operaciones»). La espera solo
decide cuándo empieza la prueba.

`make contract-native-auth` genera un token por rol de cliente y un token de
clúster, arranca los nodos con `--tokens` y `--cluster-token-file` y ejecuta
la suite con `BITACORA_PROFILE=complete`. Al terminar busca cada token y su
hash SHA-256 en los logs de los nodos y en la salida de la suite, y falla si
encuentra alguno o si los nodos no anotaron ningún rechazo.

`BITACORA_PROFILE` declara el perfil de la implementación: `basic` (por
defecto) o `complete`. Si la implementación autentica,
`BITACORA_TOKEN_PRODUCER`, `BITACORA_TOKEN_CONSUMER` y `BITACORA_TOKEN_ADMIN`
llevan un token de cada rol, y la suite envía en cada llamada el del rol que el
contrato asigna a la operación: `Produce` e `InitProducerId`, el de productor;
el resto de `Log` y el servicio `Groups`, el de consumidor; el resto de
`Admin`, el de administración. Las tres van juntas, y el perfil completo las
exige. Sin `BITACORA_ENDPOINTS` las pruebas se saltan, de modo
que `make verify` no necesita un servidor. Cada prueba crea temas y grupos con
nombres aleatorios: la suite puede repetirse contra el mismo endpoint.

## Casos

Numeración de la tabla «Conformidad» de [`docs/contract.md`](../docs/contract.md).

| # | Prueba | Perfil |
|---|---|---|
| 1 | `TestProduceFetch_SeveralBatches_ContiguousOffsetsInOrder` | Básico |
| 2 | `TestFetch_ExplicitOffsetEndAndOutOfRange_FollowRangeRules`, `TestFetch_AtEndWhileProducing_ReturnsNewRecords` | Básico |
| 3 | `TestListOffsets_EarliestLatestAndTimestamp_ReturnDeclaredPositions`, `TestResetGroupOffsets_OnlyWhenEmpty_MovesPositionBack` | Básico |
| 4 | `TestGroup_RestartedMember_ResumesFromCommittedOffset` | Básico |
| 5 | `TestGroup_MembersJoin_ExclusiveAssignmentAndFencedCommits`, `TestHeartbeat_UnknownOrStaleMembers_AreRejectedAndLeaveIsIdempotent` | Básico |
| 6 | `TestProduce_CorruptOrIncompleteRequests_RejectedWithoutWriting` | Básico |
| — | `TestCreateTopic_RetryAndConflict_FollowRequestID`, `TestGetMetadata_CreatedTopic_ReportsLeaderReplicasAndISR`, `TestProduce_AcksNone_ReturnsMinusOne` | Básico |
| — | `TestInitProducerID_BasicProfile_IsUnimplemented` | Básico |
| — | `TestInitProducerID_CompleteProfile_UniquePerRequestAndRepeatable` | Completo |
| 7 | `TestProduce_RetriedBatchWithProducerID_WrittenOnce` | Completo |
| 8–9 | Fuera de esta suite: hay que parar nodos o cambiar de líder, y un cliente no puede hacerlo. Están en `internal/replica/isr_test.go`, `tests/faults/isr_test.go`, `epoch_test.go` y `failover_test.go` | Completo |
| 10 | `TestAuth_LogOperationsWithoutTheirRole_DeniedWithoutWritingOrReading`, `TestAuth_AdminOperationsWithoutTheirRole_DeniedWithoutCreating`, `TestAuth_GroupOperationsWithoutTheirRole_DeniedWithoutChangingTheGroup`; sin credenciales en los logs: `make contract-native-auth` | Completo |

En la comprobación 10, cada operación pública se llama sin token, con otro
esquema que `Bearer`, con `Bearer` vacío, con un token desconocido y con cada
rol de cliente que no le corresponde. Se espera `PERMISSION_DENIED` en la
respuesta, que ni ella ni el estado gRPC repitan un token y que la operación no
tenga efecto: la partición conserva sus registros, `Fetch`, `GetMetadata` y
`FetchCommittedOffsets` no entregan datos, el tema no aparece, el productor no
recibe identidad y el grupo conserva su época y su progreso. Lo que no se ve
desde el endpoint, los logs del servidor, lo comprueba el script.

La comprobación 3 incluye el reprocesamiento desde la CLI; hasta que exista la
CLI (BIT-81), se comprueba con `ResetGroupOffsets`, la operación que usará.
