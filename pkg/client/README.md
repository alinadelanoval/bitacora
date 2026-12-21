# pkg/client

La librería cliente de Bitácora. Habla el contrato `bitacora.v1` con cualquier
implementación, el gateway del prototipo Ray o `bitacorad`, sin saber cuál hay
detrás: el mismo código publica contra las dos.

- `client.go`: `Client`, una conexión con un endpoint y una operación por
  método. `WithToken` envía el token si el clúster exige autenticación.
- `producer.go`: `Producer`, el productor.
- `metadata.go`: la caché de metadatos y las conexiones que comparte el
  productor, una por nodo.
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
  ya conoce, y guarda en caché la dirección del líder de cada partición
  (contrato 1.1, ADR-010). Si la implementación no anuncia nodos, como el
  prototipo, todo va al endpoint que respondió. La caché se invalida ante
  `NOT_LEADER` o `UNKNOWN_TOPIC_OR_PARTITION` y caduca a los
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

### Reintentos

| Respuesta | Qué hace |
|---|---|
| `NOT_LEADER`, `UNKNOWN_TOPIC_OR_PARTITION`, `NOT_ENOUGH_REPLICAS` | El lote no se escribió: refresca los metadatos y lo reintenta |
| `REQUEST_TIMED_OUT`, o el canal falla tras enviar el lote | Resultado indeterminado (`ErrIndeterminate`): el lote pudo escribirse. No se reintenta, porque sin identidad de productor un reintento podría duplicarlo |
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

## Pruebas

- `producer_test.go`: contra varios nodos falsos en proceso, que permiten
  mover líderes, provocar errores, contar intentos y medir lotes en vuelo.
- `producer_e2e_test.go`: contra una implementación real; se salta sin
  `BITACORA_ENDPOINTS`.

  ```sh
  BITACORA_ENDPOINTS=127.0.0.1:9101 go test -run TestProducerE2E ./pkg/client/
  ```
- `tests/faults/producer_test.go`: contra cinco procesos `bitacorad`, con un
  cambio de líder.
