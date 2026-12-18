# ADR-009: nodos y direcciones en GetMetadata

- **Estado:** propuesta
- **Fecha:** 2026-12-18
- **Responsables:** equipo de Bitácora
- **Requisitos / historias relacionados:** RF-01, RF-05, BIT-30, BIT-31, BIT-41, BIT-50

## Contexto

En la versión nativa, `Produce`, `Fetch` y `ListOffsets` los atiende el líder
de cada partición, y un nodo que no lo es responde `ERROR_CODE_NOT_LEADER`.
El cliente arranca con una lista de semillas y descubre los líderes con
`GetMetadata`. La creación de temas (ADR-008) reparte los líderes entre los
cinco nodos, así que, en general, el líder de una partición no es el nodo al
que el cliente está conectado.

En el contrato 1.0, `GetMetadataResponse` solo trae `error` y `topics`, y cada
partición identifica a su líder por `leader_id`. Ningún mensaje asocia ese
identificador a una dirección. El cliente sabe quién es el líder, pero no cómo
llegar a él, y la suite `contracttest/`, que se conecta al primer endpoint de
`BITACORA_ENDPOINTS`, recibiría `NOT_LEADER` en las particiones que ese nodo no
lidera.

## Decisión

1. `GetMetadataResponse` gana el campo `repeated NodeMetadata nodes = 3`. Cada
   `NodeMetadata` lleva `node_id` y `address` (`host:puerto` donde el nodo
   atiende a los clientes). Es la versión 1.1 del contrato.
2. Solo se anuncian los nodos registrados, sin cercar y con dirección para
   clientes, ordenados por identificador. Un nodo cercado no debe recibir
   peticiones nuevas.
3. Una implementación en la que un único endpoint atiende todas las
   particiones (el prototipo Ray) deja `nodes` vacío. El cliente usa entonces
   la conexión que ya tiene.
4. `contracttest/` envía `Produce`, `Fetch` y `ListOffsets` al líder que indican
   los metadatos del endpoint principal, o al propio endpoint si no hay nodos.
   Cambia adónde va cada petición, no qué se comprueba.

## Alternativas consideradas

- **Lista de semillas con identificador** (`n1=host:puerto,…`): no toca el
  `.proto`, pero obliga al cliente a conocer de antemano todos los nodos, no
  solo unas semillas, y a reconfigurarlo cuando el clúster cambia.
- **Reenviar `Produce` y `Fetch` al líder desde cualquier nodo:** el cliente no
  cambia, pero cada escritura y cada lectura pasan por dos nodos, y el
  contrato ya define `NOT_LEADER` para que sea el cliente quien vaya al líder.
  Para la creación de temas sí se reenvía (ADR-008), porque es una operación
  rara y de administración.
- **Un campo de dirección en `PartitionMetadata`:** repite la dirección en
  cada partición y no permite conocer los nodos que no lideran ninguna.

## Consecuencias y límites

- Añadir un campo es compatible en los dos sentidos con Protocol Buffers: un
  cliente 1.0 lo ignora y un cliente 1.1 que habla con un servidor 1.0 lo ve
  vacío. El prototipo no cambia.
- Los metadatos de cada nodo pueden ir por detrás de los del controlador: un
  cliente puede recibir una dirección desactualizada y obtener `NOT_LEADER` o
  un error de canal. La respuesta es la misma que ante un cambio de líder:
  refrescar los metadatos y reintentar.
- Hasta que exista el cambio de líder al cercar un nodo, una partición cuyo
  líder está cercado no tiene a quién dirigirse: su líder no se anuncia.
- La dirección es la que el nodo declaró al registrarse; no se comprueba que
  sea alcanzable desde el cliente.

## Verificación

- `TestAdminGetMetadata_FencedAndUnfenced_ListsOnlyAvailableNodes`: solo se
  anuncian los nodos sin cercar, con su dirección y en orden.
- La suite `contracttest/` contra el prototipo (sin nodos) y contra cinco
  procesos `bitacorad` (con nodos).

## Trazabilidad

- Contrato: `docs/contract.md`, «Versión» y fila de `GetMetadata`;
  `proto/bitacora/v1/bitacora.proto`, `GetMetadataResponse` y `NodeMetadata`.
- Código: `internal/server/admin.go` (`availableNodes`),
  `contracttest/env_test.go` (`on`).
- Decisiones relacionadas: ADR-007 (dirección del controlador) y ADR-008
  (reparto de líderes).
