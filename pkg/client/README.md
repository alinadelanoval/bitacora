# pkg/client

La librería cliente de Bitácora. Habla el contrato `bitacora.v1` con cualquier
implementación, el gateway del prototipo Ray o `bitacorad`, sin saber cuál hay
detrás: el mismo código publica contra las dos.

- `client.go`: `Client`, una conexión con un endpoint y una operación por
  método. `WithToken` envía el token si el clúster exige autenticación.
- `producer.go`: `Producer`, el productor.
- `consumer.go`: `Consumer`, el consumidor con particiones asignadas a mano.
- `metadata.go`: la caché de metadatos y las conexiones que comparten el
  productor y el consumidor, una por nodo.
- `partitioner.go`: `murmur2` y el reparto sticky.

## Productor

```go
p, err := client.NewProducer(client.ProducerConfig{Seeds: []string{"127.0.0.1:9101"}})
defer p.Close()
r := p.Produce(ctx, client.Message{Topic: "pedidos", Key: []byte("cliente-42"), Value: evento})
// r.Partition, r.Offset o r.Err
d := p.Send(ctx, msg) // sin esperar; d.Wait(ctx) da el DeliveryResult
```

- **Descubrimiento.** Pregunta `GetMetadata` a las semillas y a los nodos que
  ya conoce, y guarda en caché la dirección y la época del líder de cada
  partición (contrato 1.1, ADR-010). Cada `Produce` y cada `Fetch` llevan esa
  época, y la líder rechaza las de otra (contrato 1.2, ADR-017). Si la
  implementación no anuncia nodos, como el prototipo, todo va al endpoint que
  respondió, con época 0. La caché se invalida ante `NOT_LEADER`,
  `FENCED_LEADER_EPOCH` o `UNKNOWN_TOPIC_OR_PARTITION` y caduca a los
  `MetadataMaxAge` (5 min).
- **Particionado.** Con `Partition`, esa partición. Con clave,
  `murmur2(clave) mod N`, el mismo hash que Kafka. Sin clave, reparto sticky:
  todos los mensajes del tema van a una partición hasta que su lote se cierra,
  y entonces se elige otra al azar, de modo que los lotes salen llenos.
- **Lotes.** Un lote por partición, que se envía al llegar a `BatchSize`
  (16 KiB) o al pasar `Linger` (5 ms) desde su primer mensaje. `Flush` y
  `Close` envían los abiertos sin esperar.
- **Orden.** Como mucho un lote en vuelo por partición: si un lote se
  reintenta, el siguiente de esa partición espera. Los mensajes de una
  partición se escriben en el orden de `Send` aunque haya reintentos, sin
  identidad de productor. Las particiones distintas van en paralelo.
- **Idempotencia** (`Idempotent: true`, perfil completo; ADR-019). El
  productor pide una identidad con `InitProducerId` antes de su primer lote y
  numera los de cada partición por registros desde 0. Un lote cuyo resultado
  se desconoce se reenvía con la misma secuencia, y la líder, si ya lo tiene,
  responde `DUPLICATE_SEQUENCE` con el offset original, que el productor da
  como resultado. Si un lote falla sin escribirse, el siguiente reutiliza su
  secuencia; si termina sin saberse si se escribió, o la líder responde
  `OUT_OF_ORDER_SEQUENCE`, esa partición pasa a una identidad nueva y vuelve a
  0. Contra una implementación del perfil básico, la entrega falla con el
  estado `UNIMPLEMENTED` de `InitProducerId`.

### Reintentos

| Respuesta | Qué hace |
|---|---|
| `NOT_LEADER`, `FENCED_LEADER_EPOCH`, `UNKNOWN_TOPIC_OR_PARTITION`, `NOT_ENOUGH_REPLICAS` | El lote no se escribió: refresca los metadatos y lo reintenta |
| `REQUEST_TIMED_OUT`, o el canal falla tras enviar el lote | Resultado indeterminado (`ErrIndeterminate`): el lote pudo escribirse. Sin `Idempotent` no se reintenta, porque un reintento podría duplicarlo. Con `Idempotent` se reintenta con la misma secuencia; si no llega a saberse, el error final incluye `ErrIndeterminate` |
| `DUPLICATE_SEQUENCE` (con `Idempotent`) | Un intento anterior lo escribió: éxito con el offset original |
| Estado `RESOURCE_EXHAUSTED` | El nodo está sobrecargado y no lo escribió (`ErrOverloaded`): lo reintenta tras el retroceso, sin refrescar los metadatos, porque la líder no ha cambiado |
| Otro código | Error definitivo, con su `ErrorCode` (`client.Code(err)`) |

Cada reintento espera `RetryBackoff` (100 ms) duplicado a cada intento, sin
pasar de `MaxRetryBackoff` (1 s), con jitter entre la mitad y el total.
Además, un presupuesto limita los reintentos a `RetryBudget` (10 %) de los
lotes nuevos, con 10 de partida (F17): si un fallo se repite, los intentos
reales no se disparan; el lote falla con `ErrRetryBudgetExhausted`. Un lote
que no se escribe en `DeliveryTimeout` (30 s) falla con `ErrDeliveryTimeout`.
`Attempts()` cuenta las llamadas a `Produce`, para comparar intentos reales y
mensajes entregados.

Justo después de crear un tema, su líder puede no tenerlo abierto todavía
(ADR-011): el productor lo reintenta como cualquier otro
`UNKNOWN_TOPIC_OR_PARTITION`.

## Consumidor

```go
c, err := client.NewConsumer(client.ConsumerConfig{Seeds: []string{"127.0.0.1:9101"}})
defer c.Close()
c.Assign(client.TopicPartition{Topic: "pedidos", Partition: 0}, client.TopicPartition{Topic: "pedidos", Partition: 1})
c.Seek(client.TopicPartition{Topic: "pedidos", Partition: 1}, 42)
for rec, err := range c.Records(ctx) {
	// rec.Partition, rec.Offset, rec.Key, rec.Value
}
```

- **Posiciones.** `Assign` fija las particiones; una nueva empieza en el
  offset 0, el principio del log. `Seek` mueve la de una partición y
  `Position` la consulta. La posición vive en el consumidor, en memoria:
  avanza con lo que devuelve `Poll` y no se guarda en ningún sitio hasta que
  un grupo la confirme.
- **Lectura.** `Poll` lanza un `Fetch` con espera (`MaxWait`, 500 ms) para
  cada partición asignada que no tiene uno en vuelo, agrupadas por su líder
  sobre una conexión por nodo, y vuelve en cuanto alguna trae registros; si
  ninguna, vuelve vacío a los `MaxWait`. Lo que llega después queda para el
  siguiente `Poll`. Dentro de cada partición, los registros salen en orden de
  offset. `Records` recorre `Poll` como un `iter.Seq2`.
- **Seek con una lectura en vuelo.** Su resultado se descarta al llegar: no
  corresponde ya a la posición.
- **Errores.** Ante `NOT_LEADER`, `FENCED_LEADER_EPOCH`, una partición aún sin abrir o un fallo del
  canal, refresca los metadatos y vuelve a leer tras `RetryBackoff`, sin
  devolver error. `OFFSET_OUT_OF_RANGE` se devuelve como `*PartitionError` y
  detiene esa partición hasta un `Seek`: la posición no se sustituye por otra,
  como dice el contrato. Los demás errores se devuelven como
  `*PartitionError`, unidos con `errors.Join`, junto con los registros que sí
  llegaron.

## Consumidor en grupo

```go
g, err := client.NewGroupConsumer(client.GroupConsumerConfig{
	ConsumerConfig: client.ConsumerConfig{Seeds: []string{"127.0.0.1:9101"}},
	Group: "facturacion", Topics: []string{"pedidos"}, OffsetReset: client.ResetEarliest})
defer g.Close() // confirma lo leído y sale del grupo
for {
	recs, err := g.Poll(ctx) // aplica el reparto, confirma si toca y lee
	// procesar recs; lo confirmado es lo que devolvió el Poll anterior
}
```

`GroupConsumer` participa en un grupo (contrato, «Grupos de consumidores»)
sobre un `Consumer`:

- **Latidos.** Una goroutine entra en el grupo con época 0 y un `MemberID`
  fijo, y late con el intervalo que da el coordinador, informando de las
  particiones que tiene. Guarda la asignación que recibe. Mientras le toca una
  partición que otro aún no ha dejado, late cada 200 ms para tomarla en cuanto
  quede libre; un latido que no cambia nada no escribe en los metadatos.
- **Nodo que no contesta.** Las llamadas de grupo, como `InitProducerId`, las
  atiende cualquier nodo. Mientras quedan otros por probar, cada uno tiene como
  mucho la mitad del plazo que queda, y la llamada siguiente empieza por el
  último que respondió.
- **Reparto en `Poll`.** Antes de leer, en la goroutine de quien consume,
  `Poll` confirma la posición de las particiones que debe dejar y deja de
  leerlas, empieza las nuevas en su offset confirmado o, si no hay, en el
  principio o el final del log (`OffsetReset`, con `ListOffsets`), y late en
  el acto para que el coordinador lo sepa.
- **Confirmación.** Por defecto, `Poll` confirma cada `AutoCommitInterval`
  (5 s) las posiciones de lo que devolvió hasta el `Poll` anterior, y `Close`
  confirma lo último. Con `ManualCommit`, solo `Commit` (las posiciones) o
  `CommitOffsets` (offsets explícitos), además de lo que se deja en un
  reparto. Lo que se lee y no se confirma se vuelve a leer si el consumidor
  cae: al menos una vez.
- **Cercado.** Si un latido o un commit recibe `ILLEGAL_GENERATION` o
  `UNKNOWN_MEMBER`, deja todas sus particiones en el acto, sin confirmar, y
  vuelve a entrar con época 0 y el mismo `MemberID`; el `Poll` siguiente
  devuelve `ErrFenced`.
- **Posición que ya no existe.** `OFFSET_OUT_OF_RANGE` no detiene la
  partición, como en `Consumer`: vuelve a empezar según `OffsetReset`.
- **Límite.** Si la aplicación no llama a `Poll`, no deja las particiones que
  se le piden; el coordinador la saca del grupo al pasar el plazo de
  reequilibrio (15 s), y vuelve a entrar en el latido siguiente.

## Pruebas

- `producer_test.go`: contra varios nodos falsos en proceso, que permiten
  mover líderes, provocar errores, contar intentos y medir lotes en vuelo.
- `consumer_test.go`: el consumidor contra los mismos nodos falsos, que
  atienden `Fetch` con espera.
- `group_test.go`: el consumidor en grupo contra un coordinador falso
  guionizado, que permite fijar la asignación, las particiones pendientes y
  los errores de latido y de commit.
- `producer_e2e_test.go`, `consumer_e2e_test.go` y `group_e2e_test.go`:
  contra una implementación
  real, con el mismo código para el prototipo y para `bitacorad`; se saltan
  sin `BITACORA_ENDPOINTS`.

  ```sh
  BITACORA_ENDPOINTS=127.0.0.1:9101 go test -run E2E ./pkg/client/
  ```
- `tests/faults/producer_test.go`: contra cinco procesos `bitacorad`, con un
  cambio de líder.
- `tests/faults/group_consumer_test.go`: el consumidor en grupo contra cinco
  procesos: reinicio limpio, caída (sin red) con otro que sigue desde lo
  confirmado, y la entrada de un segundo miembro.
