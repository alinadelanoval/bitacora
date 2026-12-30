# internal/producer

Sin código. La identidad y la idempotencia del productor quedaron repartidas entre
los componentes que tienen el estado:

- la identidad la asigna el controlador (`internal/controller/producer.go`) y se
  guarda en los metadatos (`internal/metadata/producer.go`);
- la secuencia se comprueba en el log de cada réplica
  (`internal/storage/producers.go`);
- el cliente numera los lotes y decide qué reintenta (`pkg/client/idempotence.go`).

Cómo funciona en conjunto:
[ficha del productor](../../docs/informe/componentes/productor.md) y
[ADR-019](../../docs/decisions/ADR-019-productor-idempotente.md).
