# cmd/bitacora

Herramienta de operación del clúster.

```sh
bitacora cluster status --addr 127.0.0.1:7101
```

`cluster status` pregunta al nodo de `--addr`, en su puerto interno
(`--raft-addr` de `bitacorad`), por los nodos registrados, el controlador y el
término de Raft. Contesta con su propia copia de los metadatos, que puede ir
algo atrasada: la última línea dice qué nodo respondió y hasta qué índice del
log llega su copia.

```sh
bitacora topics create pedidos --partitions 6 --replication-factor 4 --addr 127.0.0.1:9101
bitacora topics list --addr 127.0.0.1:9101
bitacora topics describe pedidos --addr 127.0.0.1:9101
```

Las órdenes `topics` hablan con el servicio público `Admin` en la dirección
para clientes (`--addr` de `bitacorad`) de cualquier nodo; el nodo lleva
`CreateTopic` al controlador.

- `create` crea el tema con `--partitions` (1 por defecto) y
  `--replication-factor` (4 por defecto: con cinco nodos, quedan dos copias
  tras dos caídas cualesquiera). Envía un `request_id` aleatorio, o el de
  `--request-id`. Si la respuesta no llega, la orden muestra el identificador
  y repetirla con el mismo `--request-id` no crea un segundo tema.
- `list` muestra cada tema con su número de particiones y de réplicas.
- `describe` muestra, por partición, el líder, la época del líder, las
  réplicas y el ISR.

`list` y `describe` responden con la imagen del nodo al que se pregunta, que
puede ir algo atrasada.

Código de salida: 0 si fue bien, 1 si el nodo no respondió o rechazó la orden
(el error del contrato se muestra, como `ERROR_CODE_TOPIC_ALREADY_EXISTS`) y 2
si la orden no es válida.

Las demás órdenes se añaden con sus historias; no se introducen operaciones no
documentadas.
